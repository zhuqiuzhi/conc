// SPDX-License-Identifier: Apache-2.0

package workqueue

import (
	"sync"
	"time"
)

// PollWork is a work item that is submitted only after a poll event becomes
// ready or a timeout expires.
type PollWork struct {
	work    Work
	handler Handler

	mu      sync.Mutex
	queue   *Queue
	events  []Event
	timeout time.Duration
	cancel  chan struct{}
	done    chan struct{}
	polling bool
	result  error
}

// Work returns the underlying work item. Handlers receive this pointer.
func (p *PollWork) Work() *Work {
	if p == nil {
		return nil
	}
	return &p.work
}

// Init sets the handler for p.
func (p *PollWork) Init(handler Handler) error {
	if p == nil || handler == nil {
		return ErrInvalid
	}

	p.handler = handler
	if err := p.work.Init(p.runHandler); err != nil {
		return err
	}
	p.work.mu.Lock()
	p.work.poll = p
	p.work.mu.Unlock()
	return nil
}

// InitPoll sets the handler for p.
func InitPoll(p *PollWork, handler Handler) error {
	if p == nil {
		return ErrInvalid
	}
	return p.Init(handler)
}

// PollFromWork returns the PollWork that owns w, or nil.
func PollFromWork(w *Work) *PollWork {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.poll
}

// Events returns the event slice last passed to SubmitPoll. The slice is
// valid until the handler returns or the item is canceled.
func (p *PollWork) Events() []Event {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.events
}

// Result is nil if an event triggered the work, or ErrTimeout if the wait
// expired first.
func (p *PollWork) Result() error {
	if p == nil {
		return ErrInvalid
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.result
}

// Busy returns a snapshot of p's busy flags.
func (p *PollWork) Busy() uint32 {
	if p == nil {
		return 0
	}
	return p.work.Busy()
}

// Pending reports whether p is polling, queued, running, or canceling.
func (p *PollWork) Pending() bool {
	return p.Busy() != 0
}

func (p *PollWork) runHandler(w *Work) {
	if p.handler != nil {
		p.handler(w)
	}
}

// Submit watches events and submits p to the system queue when one
// becomes ready or timeout expires.
func (p *PollWork) Submit(events []Event, timeout time.Duration) error {
	return p.SubmitTo(System(), events, timeout)
}

// SubmitTo is Submit for a specific queue.
func (p *PollWork) SubmitTo(q WorkQueue, events []Event, timeout time.Duration) error {
	queue, err := asQueue(q)
	if err != nil {
		return err
	}
	if p == nil {
		return ErrInvalid
	}
	if p.handler == nil || p.work.handler == nil {
		return ErrNoHandler
	}

	queue.mu.Lock()
	started := queue.started
	stopped := queue.stopped
	queue.mu.Unlock()
	if stopped {
		return ErrStopped
	}
	if !started {
		return ErrNotStarted
	}

	p.mu.Lock()
	if p.polling {
		p.mu.Unlock()
		if err := p.cancelWait(); err != nil {
			return err
		}
		p.mu.Lock()
	}
	// Re-arming from the handler is allowed: the previous poll has already
	// completed, and the work item is still marked running until the handler
	// returns. A queued item cannot start a new poll until that run finishes.
	if p.work.Busy()&(BusyQueued|BusyCanceling) != 0 {
		p.mu.Unlock()
		return ErrBusy
	}

	for i := range events {
		events[i].State = StateNotReady
		if events[i].Obj == nil {
			p.mu.Unlock()
			return ErrInvalid
		}
	}

	p.queue = queue
	p.events = events
	p.timeout = timeout
	p.cancel = make(chan struct{})
	p.done = make(chan struct{})
	p.polling = true
	p.result = nil
	cancel := p.cancel
	done := p.done
	p.mu.Unlock()

	p.work.mu.Lock()
	p.work.queue = queue
	p.work.flags |= BusyPolling
	p.work.mu.Unlock()

	go p.waitAndSubmit(queue, events, timeout, cancel, done)
	return nil
}

func (p *PollWork) waitAndSubmit(q *Queue, events []Event, timeout time.Duration, cancel <-chan struct{}, done chan struct{}) {
	defer close(done)

	err := pollUntil(events, timeout, cancel)

	p.mu.Lock()
	canceled := false
	select {
	case <-cancel:
		canceled = true
	default:
	}
	if canceled {
		p.polling = false
		p.mu.Unlock()
		p.work.mu.Lock()
		p.work.flags &^= BusyPolling
		p.work.mu.Unlock()
		notifyIdle(&p.work)
		return
	}
	p.events = events
	p.result = err
	p.polling = false
	p.mu.Unlock()

	p.work.mu.Lock()
	p.work.flags &^= BusyPolling
	p.work.mu.Unlock()

	if submitErr := p.work.SubmitTo(q); submitErr != nil {
		notifyIdle(&p.work)
	}
}

func (p *PollWork) cancelWait() error {
	p.mu.Lock()
	if !p.polling {
		p.mu.Unlock()
		return ErrInvalid
	}
	cancel := p.cancel
	done := p.done
	p.mu.Unlock()

	if cancel != nil {
		select {
		case <-cancel:
		default:
			close(cancel)
		}
	}
	if done != nil {
		<-done
	}
	return nil
}

// SubmitPoll watches events and submits p to the system queue when one
// becomes ready or timeout expires.
func SubmitPoll(p *PollWork, events []Event, timeout time.Duration) error {
	if p == nil {
		return ErrInvalid
	}
	return p.Submit(events, timeout)
}

// SubmitPollTo is SubmitPoll for a specific queue.
func SubmitPollTo(q *Queue, p *PollWork, events []Event, timeout time.Duration) error {
	if p == nil {
		return ErrInvalid
	}
	return p.SubmitTo(q, events, timeout)
}

// Cancel cancels p if it is still waiting for an event. If the work has
// already been submitted, Cancel returns ErrInvalid.
func (p *PollWork) Cancel() error {
	if p == nil {
		return ErrInvalid
	}
	return p.cancelWait()
}

// Flush waits until p is idle.
func (p *PollWork) Flush() error {
	if p == nil {
		return ErrInvalid
	}
	return p.work.Flush()
}

// CancelPoll cancels p if it is still waiting for an event. If the work has
// already been submitted, CancelPoll returns ErrInvalid.
func CancelPoll(p *PollWork) error {
	if p == nil {
		return ErrInvalid
	}
	return p.Cancel()
}

// FlushPoll waits until p is idle.
func FlushPoll(p *PollWork) error {
	if p == nil {
		return ErrInvalid
	}
	return p.Flush()
}
