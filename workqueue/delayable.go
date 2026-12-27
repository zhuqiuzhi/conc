// SPDX-License-Identifier: Apache-2.0

package workqueue

import "time"

// Delayable is a work item that can be submitted after a delay.
type Delayable struct {
	work  Work
	timer *time.Timer
	seq   uint64
	queue *Queue
}

// Work returns the underlying work item. Handlers receive this pointer.
func (d *Delayable) Work() *Work {
	if d == nil {
		return nil
	}
	return &d.work
}

// Init sets the handler for d.
func (d *Delayable) Init(handler Handler) error {
	if d == nil {
		return ErrInvalid
	}
	if err := d.work.Init(handler); err != nil {
		return err
	}
	d.work.mu.Lock()
	d.work.delay = d
	d.work.mu.Unlock()
	return nil
}

// InitDelayable sets the handler for d.
func InitDelayable(d *Delayable, handler Handler) error {
	if d == nil {
		return ErrInvalid
	}
	return d.Init(handler)
}

// DelayableFromWork returns the Delayable that owns w, or nil.
func DelayableFromWork(w *Work) *Delayable {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.delay
}

// Busy returns a snapshot of d's busy flags.
func (d *Delayable) Busy() uint32 {
	if d == nil {
		return 0
	}
	return d.work.Busy()
}

// Pending reports whether d is delayed, queued, running, or canceling.
func (d *Delayable) Pending() bool {
	return d.Busy() != 0
}

// Schedule submits d to the system queue after delay. If d is already
// delayed, queued, or running, Schedule leaves the existing deadline unchanged.
func (d *Delayable) Schedule(delay time.Duration) error {
	return d.ScheduleForQueue(System(), delay)
}

// ScheduleForQueue is Schedule for a specific queue.
func (d *Delayable) ScheduleForQueue(q WorkQueue, delay time.Duration) error {
	queue, err := asQueue(q)
	if err != nil {
		return err
	}
	if d == nil {
		return ErrInvalid
	}

	d.work.mu.Lock()
	if d.work.handler == nil {
		d.work.mu.Unlock()
		return ErrNoHandler
	}
	if d.work.flags&(BusyDelayed|BusyQueued|BusyRunning|BusyPolling|BusyCanceling) != 0 {
		d.work.mu.Unlock()
		return nil
	}
	d.work.mu.Unlock()

	if delay <= 0 {
		return d.work.SubmitTo(queue)
	}
	return d.arm(queue, delay)
}

// Reschedule submits d to the system queue after delay, replacing any
// incomplete delay.
func (d *Delayable) Reschedule(delay time.Duration) error {
	return d.RescheduleForQueue(System(), delay)
}

// RescheduleForQueue is Reschedule for a specific queue.
func (d *Delayable) RescheduleForQueue(q WorkQueue, delay time.Duration) error {
	queue, err := asQueue(q)
	if err != nil {
		return err
	}
	if d == nil {
		return ErrInvalid
	}

	d.work.mu.Lock()
	if d.work.handler == nil {
		d.work.mu.Unlock()
		return ErrNoHandler
	}
	if d.work.flags&BusyCanceling != 0 {
		d.work.mu.Unlock()
		return ErrBusy
	}
	d.stopTimerLocked()
	d.work.mu.Unlock()
	notifyIdle(&d.work)

	if delay <= 0 {
		return d.work.SubmitTo(queue)
	}
	return d.arm(queue, delay)
}

// Schedule submits d to the system queue after delay. If d is already
// delayed, queued, or running, Schedule leaves the existing deadline unchanged.
func Schedule(d *Delayable, delay time.Duration) error {
	if d == nil {
		return ErrInvalid
	}
	return d.Schedule(delay)
}

// ScheduleForQueue is Schedule for a specific queue.
func ScheduleForQueue(q *Queue, d *Delayable, delay time.Duration) error {
	if d == nil {
		return ErrInvalid
	}
	return d.ScheduleForQueue(q, delay)
}

// Reschedule submits d to the system queue after delay, replacing any
// incomplete delay.
func Reschedule(d *Delayable, delay time.Duration) error {
	if d == nil {
		return ErrInvalid
	}
	return d.Reschedule(delay)
}

// RescheduleForQueue is Reschedule for a specific queue.
func RescheduleForQueue(q *Queue, d *Delayable, delay time.Duration) error {
	if d == nil {
		return ErrInvalid
	}
	return d.RescheduleForQueue(q, delay)
}

func (d *Delayable) arm(q *Queue, delay time.Duration) error {
	q.mu.Lock()
	started := q.started
	stopped := q.stopped
	q.mu.Unlock()
	if stopped {
		return ErrStopped
	}
	if !started {
		return ErrNotStarted
	}

	d.work.mu.Lock()
	defer d.work.mu.Unlock()

	if d.work.flags&BusyCanceling != 0 {
		return ErrBusy
	}

	d.queue = q
	d.work.queue = q
	d.seq++
	seq := d.seq
	d.work.flags |= BusyDelayed
	d.timer = time.AfterFunc(delay, func() {
		d.fire(seq)
	})
	return nil
}

func (d *Delayable) fire(seq uint64) {
	d.work.mu.Lock()
	if d.seq != seq || d.work.flags&BusyDelayed == 0 {
		d.work.mu.Unlock()
		return
	}
	d.work.flags &^= BusyDelayed
	d.timer = nil
	q := d.queue
	d.work.mu.Unlock()

	if q == nil {
		notifyIdle(&d.work)
		return
	}
	if err := d.work.SubmitTo(q); err != nil {
		notifyIdle(&d.work)
	}
}

func (d *Delayable) cancelTimer() {
	d.work.mu.Lock()
	d.stopTimerLocked()
	d.work.mu.Unlock()
}

func (d *Delayable) stopTimerLocked() {
	d.seq++
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	d.work.flags &^= BusyDelayed
}

// Flush waits until d is idle.
func (d *Delayable) Flush() error {
	if d == nil {
		return ErrInvalid
	}
	return d.work.Flush()
}

// Cancel cancels a delayed or queued item.
func (d *Delayable) Cancel() error {
	if d == nil {
		return ErrInvalid
	}
	return d.work.Cancel()
}

// CancelSync cancels d and waits until it is idle.
func (d *Delayable) CancelSync() error {
	if d == nil {
		return ErrInvalid
	}
	return d.work.CancelSync()
}

// FlushDelayable waits until d is idle.
func FlushDelayable(d *Delayable) error {
	if d == nil {
		return ErrInvalid
	}
	return d.Flush()
}

// CancelDelayable cancels a delayed or queued item.
func CancelDelayable(d *Delayable) error {
	if d == nil {
		return ErrInvalid
	}
	return d.Cancel()
}

// CancelDelayableSync cancels d and waits until it is idle.
func CancelDelayableSync(d *Delayable) error {
	if d == nil {
		return ErrInvalid
	}
	return d.CancelSync()
}
