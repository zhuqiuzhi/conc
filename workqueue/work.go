// SPDX-License-Identifier: Apache-2.0

package workqueue

import "sync"

// Busy flags reported by Work.Busy. A zero value means the item is idle.
const (
	BusyQueued uint32 = 1 << iota
	BusyRunning
	BusyCanceling
	BusyDelayed
	BusyPolling
)

// Handler is invoked by a queue goroutine when a work item is processed.
type Handler func(w *Work)

// Work is a workqueue item. The zero value is not usable until Init.
type Work struct {
	mu      sync.Mutex
	cond    *sync.Cond
	handler Handler
	queue   *Queue
	flags   uint32
	delay   *Delayable
	poll    *PollWork
}

// Init sets the handler for w. Init must not be called while w is pending.
func (w *Work) Init(handler Handler) error {
	if w == nil || handler == nil {
		return ErrInvalid
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.flags != 0 {
		return ErrBusy
	}
	if w.cond == nil {
		w.cond = sync.NewCond(&w.mu)
	}
	w.handler = handler
	return nil
}

// Init sets the handler for w. Init must not be called while w is pending.
func Init(w *Work, handler Handler) error {
	if w == nil {
		return ErrInvalid
	}
	return w.Init(handler)
}

// Busy returns a snapshot of w's busy flags.
func (w *Work) Busy() uint32 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flags
}

// Pending reports whether w is delayed, polling, queued, running, or canceling.
func (w *Work) Pending() bool {
	return w.Busy() != 0
}

func (w *Work) idleLocked() bool {
	return w.flags == 0
}

// Submit queues w on the system workqueue.
func (w *Work) Submit() error {
	return w.SubmitTo(System())
}

// SubmitTo queues w on q. If w is already queued, SubmitTo is a no-op. If w
// is running, it is queued to run again after the current handler returns.
func (w *Work) SubmitTo(q WorkQueue) error {
	queue, err := asQueue(q)
	if err != nil {
		return err
	}
	if w == nil {
		return ErrInvalid
	}

	queue.mu.Lock()
	defer queue.mu.Unlock()
	return submitToLocked(queue, w)
}

// Submit queues w on the system workqueue.
func Submit(w *Work) error {
	if w == nil {
		return ErrInvalid
	}
	return w.Submit()
}

// SubmitTo queues w on q. If w is already queued, SubmitTo is a no-op. If w
// is running, it is queued to run again after the current handler returns.
func SubmitTo(q *Queue, w *Work) error {
	if w == nil {
		return ErrInvalid
	}
	return w.SubmitTo(q)
}

func submitToLocked(q *Queue, w *Work) error {
	if !q.started {
		if q.stopped {
			return ErrStopped
		}
		return ErrNotStarted
	}
	if q.stopped {
		return ErrStopped
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.handler == nil {
		return ErrNoHandler
	}
	if w.flags&BusyCanceling != 0 {
		return ErrBusy
	}
	if w.queue != nil && w.queue != q && w.flags&(BusyQueued|BusyRunning) != 0 {
		return ErrBusy
	}
	if w.flags&BusyQueued != 0 {
		return nil
	}

	w.queue = q
	w.flags |= BusyQueued
	q.enqueueLocked(w)
	return nil
}

// Flush waits until w is idle. Resubmissions that happen while waiting,
// including submissions from the handler, are included.
func (w *Work) Flush() error {
	if w == nil {
		return ErrInvalid
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.cond == nil {
		w.cond = sync.NewCond(&w.mu)
	}
	for !w.idleLocked() {
		w.cond.Wait()
	}
	return nil
}

// Flush waits until w is idle. Resubmissions that happen while waiting,
// including submissions from the handler, are included.
func Flush(w *Work) error {
	if w == nil {
		return ErrInvalid
	}
	return w.Flush()
}

// Cancel attempts to prevent w from running. A delayed or polling item is
// disarmed. A queued item is removed from its queue. A running item is left
// to finish, but further submissions are rejected until the handler returns.
func (w *Work) Cancel() error {
	if w == nil {
		return ErrInvalid
	}

	w.mu.Lock()
	delay := w.delay
	poll := w.poll
	w.mu.Unlock()

	if delay != nil {
		delay.cancelTimer()
	}
	if poll != nil {
		_ = poll.cancelWait()
	}

	w.mu.Lock()
	q := w.queue
	w.mu.Unlock()

	if q != nil {
		q.mu.Lock()
		defer q.mu.Unlock()
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.flags&BusyQueued != 0 && q != nil {
		q.removeLocked(w)
		w.flags &^= BusyQueued
	}
	if w.flags&BusyRunning != 0 {
		w.flags |= BusyCanceling
		return nil
	}

	w.flags &^= BusyCanceling
	if w.idleLocked() && w.cond != nil {
		w.cond.Broadcast()
	}
	return nil
}

// Cancel attempts to prevent w from running. A delayed or polling item is
// disarmed. A queued item is removed from its queue. A running item is left
// to finish, but further submissions are rejected until the handler returns.
func Cancel(w *Work) error {
	if w == nil {
		return ErrInvalid
	}
	return w.Cancel()
}

// CancelSync cancels w and waits until it is idle.
func (w *Work) CancelSync() error {
	if err := w.Cancel(); err != nil {
		return err
	}
	return w.Flush()
}

// CancelSync cancels w and waits until it is idle.
func CancelSync(w *Work) error {
	if w == nil {
		return ErrInvalid
	}
	return w.CancelSync()
}

func notifyIdle(w *Work) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.idleLocked() && w.cond != nil {
		w.cond.Broadcast()
	}
}
