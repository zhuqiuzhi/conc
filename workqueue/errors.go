// SPDX-License-Identifier: Apache-2.0

package workqueue

import "errors"

var (
	// ErrBusy is returned when a work item is canceling, or a queue is
	// draining or plugged and cannot accept the submission.
	ErrBusy = errors.New("workqueue: busy")

	// ErrNotStarted is returned when a queue has not been started.
	ErrNotStarted = errors.New("workqueue: queue not started")

	// ErrStopped is returned when a queue has been stopped.
	ErrStopped = errors.New("workqueue: queue stopped")

	// ErrInvalid is returned for a nil work item, missing handler, or a
	// submission that cannot use the requested queue.
	ErrInvalid = errors.New("workqueue: invalid argument")

	// ErrTimeout is returned by Poll when the timeout expires before any
	// event becomes ready. PollWork still runs its handler after a timeout.
	ErrTimeout = errors.New("workqueue: timeout")

	// ErrNoHandler is returned when work is submitted before Init.
	ErrNoHandler = errors.New("workqueue: work has no handler")

	// ErrFull is returned by MsgQ.TryPut when the queue is full.
	ErrFull = errors.New("workqueue: message queue full")
)
