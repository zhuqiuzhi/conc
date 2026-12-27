// SPDX-License-Identifier: Apache-2.0

package workqueue

import (
	"sync"
	"time"
)

// EventState is the readiness of a poll event after Poll returns.
type EventState int

const (
	// StateNotReady means the event was not satisfied.
	StateNotReady EventState = iota
	// StateReady means the watched object became ready.
	StateReady
)

// Event is one condition passed to Poll or PollWork.
type Event struct {
	Obj   Pollable
	State EventState
	Tag   any
}

// DefaultPoller is the Poller used by Poll.
type DefaultPoller struct{}

// Poll waits until at least one event is ready or timeout expires. A timeout
// of NoWait checks current readiness and returns immediately. A negative
// timeout waits until an event is ready.
//
// Poll reports readiness only; it does not consume the underlying object.
// The caller inspects Event.State for every event, because more than one
// event may be ready.
func (DefaultPoller) Poll(events []Event, timeout time.Duration) error {
	return pollUntil(events, timeout, nil)
}

// Poll waits until at least one event is ready or timeout expires. A timeout
// of NoWait checks current readiness and returns immediately. A negative
// timeout waits until an event is ready.
//
// Poll reports readiness only; it does not consume the underlying object.
// The caller inspects Event.State for every event, because more than one
// event may be ready.
func Poll(events []Event, timeout time.Duration) error {
	return DefaultPoller{}.Poll(events, timeout)
}

func pollUntil(events []Event, timeout time.Duration, cancel <-chan struct{}) error {
	if len(events) == 0 {
		if timeout == NoWait {
			return ErrTimeout
		}
		if timeout < 0 {
			if cancel == nil {
				select {}
			}
			select {
			case <-cancel:
				return ErrInvalid
			}
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			return ErrTimeout
		case <-cancel:
			return ErrInvalid
		}
	}

	for i := range events {
		events[i].State = StateNotReady
		if events[i].Obj == nil {
			return ErrInvalid
		}
	}

	waiter := newPollWaiter()
	for i := range events {
		events[i].Obj.AddWaiter(waiter)
	}
	defer func() {
		for i := range events {
			events[i].Obj.RemoveWaiter(waiter)
		}
	}()

	if markReady(events) {
		return nil
	}
	if timeout == NoWait {
		return ErrTimeout
	}

	var timer *time.Timer
	var timeoutC <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		defer timer.Stop()
		timeoutC = timer.C
	}

	for {
		select {
		case <-waiter.ch:
			if markReady(events) {
				return nil
			}
		case <-timeoutC:
			if markReady(events) {
				return nil
			}
			return ErrTimeout
		case <-cancel:
			return ErrInvalid
		}
	}
}

func markReady(events []Event) bool {
	ready := false
	for i := range events {
		if events[i].Obj.Ready() {
			events[i].State = StateReady
			ready = true
		}
	}
	return ready
}

type pollWaiter struct {
	ch chan struct{}
}

func newPollWaiter() *pollWaiter {
	return &pollWaiter{ch: make(chan struct{}, 1)}
}

func (p *pollWaiter) Wake(Pollable) {
	select {
	case p.ch <- struct{}{}:
	default:
	}
}

// Signal is a user-raisable poll event, similar to a lightweight binary
// semaphore that any number of pollers may wait on.
type Signal struct {
	mu       sync.Mutex
	signaled bool
	result   int
	waiters  map[Waiter]struct{}
}

// NewSignal returns a reset signal.
func NewSignal() *Signal {
	return &Signal{waiters: make(map[Waiter]struct{})}
}

// Raise marks the signal as ready and wakes pollers. result is stored for Check.
func (s *Signal) Raise(result int) {
	if s == nil {
		return
	}

	s.mu.Lock()
	s.signaled = true
	s.result = result
	waiters := snapshotWaiters(s.waiters)
	s.mu.Unlock()

	for _, w := range waiters {
		w.Wake(s)
	}
}

// Reset clears the signaled state. Call Reset before polling the same signal
// again.
func (s *Signal) Reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.signaled = false
	s.result = 0
	s.mu.Unlock()
}

// Check reports whether the signal is raised and the stored result.
func (s *Signal) Check() (bool, int) {
	if s == nil {
		return false, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.signaled, s.result
}

// Ready implements Pollable.
func (s *Signal) Ready() bool {
	signaled, _ := s.Check()
	return signaled
}

// AddWaiter implements Pollable.
func (s *Signal) AddWaiter(w Waiter) {
	if s == nil || w == nil {
		return
	}
	s.mu.Lock()
	if s.waiters == nil {
		s.waiters = make(map[Waiter]struct{})
	}
	s.waiters[w] = struct{}{}
	s.mu.Unlock()
}

// RemoveWaiter implements Pollable.
func (s *Signal) RemoveWaiter(w Waiter) {
	if s == nil || w == nil {
		return
	}
	s.mu.Lock()
	delete(s.waiters, w)
	s.mu.Unlock()
}

// MsgQ is a buffered message queue that becomes ready when it holds data.
type MsgQ[T any] struct {
	mu      sync.Mutex
	cond    *sync.Cond
	buf     []T
	cap     int
	waiters map[Waiter]struct{}
}

// NewMsgQ returns a message queue with the given capacity. Capacity must be
// at least 1.
func NewMsgQ[T any](capacity int) *MsgQ[T] {
	if capacity < 1 {
		capacity = 1
	}
	q := &MsgQ[T]{
		buf:     make([]T, 0, capacity),
		cap:     capacity,
		waiters: make(map[Waiter]struct{}),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Put appends item, blocking while the queue is full.
func (q *MsgQ[T]) Put(item T) {
	q.mu.Lock()
	for len(q.buf) >= q.cap {
		q.cond.Wait()
	}
	wasEmpty := len(q.buf) == 0
	q.buf = append(q.buf, item)
	waiters := snapshotWaiters(q.waiters)
	q.mu.Unlock()

	if wasEmpty {
		for _, w := range waiters {
			w.Wake(q)
		}
	}
}

// TryPut appends item if the queue is not full.
func (q *MsgQ[T]) TryPut(item T) error {
	q.mu.Lock()
	if len(q.buf) >= q.cap {
		q.mu.Unlock()
		return ErrFull
	}
	wasEmpty := len(q.buf) == 0
	q.buf = append(q.buf, item)
	waiters := snapshotWaiters(q.waiters)
	q.mu.Unlock()

	if wasEmpty {
		for _, w := range waiters {
			w.Wake(q)
		}
	}
	return nil
}

// Get removes and returns the oldest item. ok is false if the queue is empty.
func (q *MsgQ[T]) Get() (item T, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.buf) == 0 {
		return item, false
	}
	item = q.buf[0]
	q.buf = q.buf[1:]
	q.cond.Signal()
	return item, true
}

// Len returns the number of queued items.
func (q *MsgQ[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.buf)
}

// Ready implements Pollable. The queue is ready when it holds at least one item.
func (q *MsgQ[T]) Ready() bool {
	return q.Len() > 0
}

// AddWaiter implements Pollable.
func (q *MsgQ[T]) AddWaiter(w Waiter) {
	if q == nil || w == nil {
		return
	}
	q.mu.Lock()
	if q.waiters == nil {
		q.waiters = make(map[Waiter]struct{})
	}
	q.waiters[w] = struct{}{}
	q.mu.Unlock()
}

// RemoveWaiter implements Pollable.
func (q *MsgQ[T]) RemoveWaiter(w Waiter) {
	if q == nil || w == nil {
		return
	}
	q.mu.Lock()
	delete(q.waiters, w)
	q.mu.Unlock()
}

func snapshotWaiters(waiters map[Waiter]struct{}) []Waiter {
	if len(waiters) == 0 {
		return nil
	}
	out := make([]Waiter, 0, len(waiters))
	for w := range waiters {
		out = append(out, w)
	}
	return out
}
