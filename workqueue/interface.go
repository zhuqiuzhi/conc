// SPDX-License-Identifier: Apache-2.0

package workqueue

import "time"

// Waiter is notified when a Pollable object may have become ready.
// Poll and PollWork register a Waiter on each watched object.
type Waiter interface {
	// Wake reports that src may have become ready. Implementations must
	// not block. Wake may be called from the goroutine that changed src,
	// so it must not call back into src in a way that deadlocks.
	Wake(src Pollable)
}

// Pollable is an object that Poll and PollWork can wait on. Applications
// implement this interface to expose user-defined events.
//
// All methods must be safe to call concurrently. Ready must be safe to call
// concurrently with AddWaiter and RemoveWaiter. Implementations must not
// call Wake while holding a lock that Wake might acquire.
type Pollable interface {
	// Ready reports whether the object currently satisfies the wait
	// condition. Poll uses Ready both before sleeping and after a Wake.
	// Ready must not consume the object: a ready message queue stays
	// ready until the caller takes the data.
	Ready() bool

	// AddWaiter registers w to be notified when the object may become
	// ready. The same Waiter may be registered on more than one object.
	// AddWaiter must tolerate a Waiter that is already registered.
	AddWaiter(w Waiter)

	// RemoveWaiter unregisters w. After RemoveWaiter returns, the object
	// must not call w.Wake. RemoveWaiter must tolerate a Waiter that is
	// not registered.
	RemoveWaiter(w Waiter)
}

// WorkQueue is the workqueue API corresponding to Zephyr k_work_q.
// A queue runs submitted work items in FIFO order on a dedicated goroutine.
type WorkQueue interface {
	// Name returns the queue name given at construction.
	Name() string

	// Start launches the queue goroutine. Start is a no-op if the queue
	// is already running. A stopped queue cannot be started again.
	Start() error

	// Drain waits until the queue has no queued or running work.
	// Submissions from other goroutines are still accepted while Drain
	// waits.
	Drain() error

	// Stop rejects further submissions, waits for queued and running
	// work to finish, and stops the queue goroutine.
	Stop() error

	// Submit queues w on this queue. If w is already queued, Submit is a
	// no-op. If w is running, it is queued to run again after the current
	// handler returns.
	Submit(w *Work) error

	// Schedule submits d to this queue after delay. If d is already
	// delayed, queued, or running, Schedule leaves the existing deadline
	// unchanged.
	Schedule(d *Delayable, delay time.Duration) error

	// Reschedule submits d to this queue after delay, replacing any
	// incomplete delay.
	Reschedule(d *Delayable, delay time.Duration) error

	// SubmitPoll watches events and submits p to this queue when one
	// becomes ready or timeout expires.
	SubmitPoll(p *PollWork, events []Event, timeout time.Duration) error
}

// WorkItem is the work API corresponding to Zephyr k_work.
type WorkItem interface {
	// Init sets the handler. Init must not be called while the item is
	// pending.
	Init(handler Handler) error

	// Busy returns a snapshot of busy flags. A zero value means idle.
	Busy() uint32

	// Pending reports whether the item is delayed, polling, queued,
	// running, or canceling.
	Pending() bool

	// Submit queues the item on the system workqueue.
	Submit() error

	// SubmitTo queues the item on q.
	SubmitTo(q WorkQueue) error

	// Flush waits until the item is idle. Resubmissions that happen
	// while waiting, including submissions from the handler, are
	// included.
	Flush() error

	// Cancel attempts to prevent the item from running. A queued item
	// is removed from its queue. A running item is left to finish, but
	// further submissions are rejected until the handler returns.
	Cancel() error

	// CancelSync cancels the item and waits until it is idle.
	CancelSync() error
}

// DelayableItem is the delayable work API corresponding to Zephyr
// k_work_delayable.
type DelayableItem interface {
	// Work returns the underlying work item. Handlers receive this
	// pointer.
	Work() *Work

	// Init sets the handler.
	Init(handler Handler) error

	// Busy returns a snapshot of busy flags.
	Busy() uint32

	// Pending reports whether the item is delayed, queued, running, or
	// canceling.
	Pending() bool

	// Schedule submits the item to the system queue after delay. If the
	// item is already delayed, queued, or running, Schedule leaves the
	// existing deadline unchanged.
	Schedule(delay time.Duration) error

	// ScheduleForQueue is Schedule for a specific queue.
	ScheduleForQueue(q WorkQueue, delay time.Duration) error

	// Reschedule submits the item to the system queue after delay,
	// replacing any incomplete delay.
	Reschedule(delay time.Duration) error

	// RescheduleForQueue is Reschedule for a specific queue.
	RescheduleForQueue(q WorkQueue, delay time.Duration) error

	// Flush waits until the item is idle.
	Flush() error

	// Cancel cancels a delayed or queued item.
	Cancel() error

	// CancelSync cancels the item and waits until it is idle.
	CancelSync() error
}

// TriggeredItem is the triggered work API corresponding to Zephyr
// k_work_poll. The item is submitted only after a poll event becomes ready
// or a timeout expires.
type TriggeredItem interface {
	// Work returns the underlying work item. Handlers receive this
	// pointer.
	Work() *Work

	// Init sets the handler.
	Init(handler Handler) error

	// Events returns the event slice last passed to Submit. The slice is
	// valid until the handler returns or the item is canceled.
	Events() []Event

	// Result is nil if an event triggered the work, or ErrTimeout if the
	// wait expired first.
	Result() error

	// Busy returns a snapshot of busy flags.
	Busy() uint32

	// Pending reports whether the item is polling, queued, running, or
	// canceling.
	Pending() bool

	// Submit watches events and submits the item to the system queue
	// when one becomes ready or timeout expires.
	Submit(events []Event, timeout time.Duration) error

	// SubmitTo is Submit for a specific queue.
	SubmitTo(q WorkQueue, events []Event, timeout time.Duration) error

	// Cancel cancels the item if it is still waiting for an event. If
	// the work has already been submitted, Cancel returns ErrInvalid.
	Cancel() error

	// Flush waits until the item is idle.
	Flush() error
}

// Poller is the polling API corresponding to Zephyr k_poll.
type Poller interface {
	// Poll waits until at least one event is ready or timeout expires.
	// A timeout of NoWait checks current readiness and returns
	// immediately. A negative timeout waits until an event is ready.
	//
	// Poll reports readiness only; it does not consume the underlying
	// object. The caller inspects Event.State for every event, because
	// more than one event may be ready.
	Poll(events []Event, timeout time.Duration) error
}

// PollSignal is the poll signal API corresponding to Zephyr k_poll_signal.
type PollSignal interface {
	Pollable

	// Raise marks the signal as ready and wakes pollers. result is
	// stored for Check.
	Raise(result int)

	// Reset clears the signaled state. Call Reset before polling the
	// same signal again.
	Reset()

	// Check reports whether the signal is raised and the stored result.
	Check() (signaled bool, result int)
}

// MessageQueue is a pollable message queue corresponding to a Zephyr msgq
// used with k_poll.
type MessageQueue[T any] interface {
	Pollable

	// Put appends item, blocking while the queue is full.
	Put(item T)

	// TryPut appends item if the queue is not full.
	TryPut(item T) error

	// Get removes and returns the oldest item. ok is false if the queue
	// is empty.
	Get() (item T, ok bool)

	// Len returns the number of queued items.
	Len() int
}

var (
	_ WorkQueue         = (*Queue)(nil)
	_ WorkItem          = (*Work)(nil)
	_ DelayableItem     = (*Delayable)(nil)
	_ TriggeredItem     = (*PollWork)(nil)
	_ Poller            = DefaultPoller{}
	_ PollSignal        = (*Signal)(nil)
	_ MessageQueue[int] = (*MsgQ[int])(nil)
	_ Pollable          = (*Signal)(nil)
	_ Pollable          = (*MsgQ[int])(nil)
)
