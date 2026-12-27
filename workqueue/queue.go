// SPDX-License-Identifier: Apache-2.0

package workqueue

import (
	"runtime"
	"sync"
	"time"
)

const (
	// NoWait means a poll or delay operation does not wait.
	NoWait = time.Duration(0)

	// Forever means a poll operation waits until an event is ready.
	Forever = time.Duration(-1)
)

// Queue is a workqueue animated by a dedicated goroutine. Work items are
// processed in FIFO order.
type Queue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	name    string
	pending []*Work
	running *Work
	started bool
	stopped bool
	stopCh  chan struct{}
	doneCh  chan struct{}
}

// NewQueue returns an idle queue. Call Start before submitting work.
func NewQueue(name string) *Queue {
	q := &Queue{
		name:   name,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Name returns the queue name given to NewQueue.
func (q *Queue) Name() string {
	if q == nil {
		return ""
	}
	return q.name
}

// Start launches the queue goroutine. Start is a no-op if the queue is
// already running. A stopped queue cannot be started again.
func (q *Queue) Start() error {
	if q == nil {
		return ErrInvalid
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.stopped {
		return ErrStopped
	}
	if q.started {
		return nil
	}

	q.started = true
	go q.loop()
	return nil
}

// Drain waits until the queue has no queued or running work. Submissions
// from other goroutines are still accepted while Drain waits.
func (q *Queue) Drain() error {
	if q == nil {
		return ErrInvalid
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if !q.started {
		return ErrNotStarted
	}

	for len(q.pending) > 0 || q.running != nil {
		if q.stopped && len(q.pending) == 0 && q.running == nil {
			break
		}
		q.cond.Wait()
	}
	return nil
}

// Submit queues w on this queue.
func (q *Queue) Submit(w *Work) error {
	if w == nil {
		return ErrInvalid
	}
	return w.SubmitTo(q)
}

// Schedule submits d to this queue after delay.
func (q *Queue) Schedule(d *Delayable, delay time.Duration) error {
	if d == nil {
		return ErrInvalid
	}
	return d.ScheduleForQueue(q, delay)
}

// Reschedule submits d to this queue after delay, replacing any incomplete delay.
func (q *Queue) Reschedule(d *Delayable, delay time.Duration) error {
	if d == nil {
		return ErrInvalid
	}
	return d.RescheduleForQueue(q, delay)
}

// SubmitPoll watches events and submits p to this queue when one becomes
// ready or timeout expires.
func (q *Queue) SubmitPoll(p *PollWork, events []Event, timeout time.Duration) error {
	if p == nil {
		return ErrInvalid
	}
	return p.SubmitTo(q, events, timeout)
}

// Stop rejects further submissions, waits for queued and running work to
// finish, and stops the queue goroutine. Stop is a no-op if the queue was
// never started. A stopped queue cannot be started again.
func (q *Queue) Stop() error {
	if q == nil {
		return ErrInvalid
	}

	q.mu.Lock()
	if !q.started {
		q.stopped = true
		q.mu.Unlock()
		return nil
	}
	if q.stopped {
		done := q.doneCh
		q.mu.Unlock()
		<-done
		return nil
	}

	q.stopped = true
	close(q.stopCh)
	q.cond.Broadcast()
	done := q.doneCh
	q.mu.Unlock()

	<-done
	return nil
}

func (q *Queue) loop() {
	defer close(q.doneCh)

	for {
		q.mu.Lock()
		for len(q.pending) == 0 && !q.stopped {
			q.cond.Wait()
		}
		if len(q.pending) == 0 && q.stopped {
			q.started = false
			q.cond.Broadcast()
			q.mu.Unlock()
			return
		}

		w := q.pending[0]
		q.pending = q.pending[1:]
		q.running = w
		q.mu.Unlock()

		w.mu.Lock()
		w.flags &^= BusyQueued
		w.flags |= BusyRunning
		handler := w.handler
		w.mu.Unlock()

		if handler != nil {
			handler(w)
		}

		w.mu.Lock()
		w.flags &^= BusyRunning
		if w.flags&BusyCanceling != 0 {
			w.flags &^= BusyCanceling
		}
		idle := w.idleLocked()
		w.mu.Unlock()

		q.mu.Lock()
		q.running = nil
		q.cond.Broadcast()
		q.mu.Unlock()

		if idle {
			w.mu.Lock()
			w.cond.Broadcast()
			w.mu.Unlock()
		}

		runtime.Gosched()
	}
}

func (q *Queue) enqueueLocked(w *Work) {
	q.pending = append(q.pending, w)
	q.cond.Signal()
}

func (q *Queue) removeLocked(w *Work) bool {
	for i, item := range q.pending {
		if item == w {
			q.pending = append(q.pending[:i], q.pending[i+1:]...)
			return true
		}
	}
	return false
}

var (
	systemOnce sync.Once
	systemQ    *Queue
)

func asQueue(q WorkQueue) (*Queue, error) {
	if q == nil {
		return nil, ErrInvalid
	}
	queue, ok := q.(*Queue)
	if !ok || queue == nil {
		return nil, ErrInvalid
	}
	return queue, nil
}

// System returns the process-wide system workqueue, starting it on first use.
func System() *Queue {
	systemOnce.Do(func() {
		systemQ = NewQueue("system")
		_ = systemQ.Start()
	})
	return systemQ
}
