// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of Cilium

package eventqueue_test

import (
	"fmt"
	"log/slog"

	"github.com/zhuqiuzhi/conc/eventqueue"
)

// setEvent records that Handle ran. Events on one EventQueue run one at a time,
// in the order they were enqueued.
type setEvent struct {
	value string
	done  bool
}

func (e *setEvent) Handle(results chan any) {
	e.done = true
	results <- e.value
}

// gateEvent blocks inside Handle so a test can stop the queue while an event
// is still in progress and another is only queued.
type gateEvent struct {
	started chan struct{}
	release chan struct{}
	done    bool
}

func (e *gateEvent) Handle(results chan any) {
	close(e.started)
	<-e.release
	e.done = true
	results <- "done"
}

func ExampleEventQueue() {
	q := eventqueue.NewEventQueueBuffered(slog.New(slog.DiscardHandler), "demo", 2)
	q.Run()

	first, err := q.Enqueue(eventqueue.NewEvent(&setEvent{value: "first"}))
	if err != nil {
		fmt.Println("enqueue:", err)
		return
	}
	second, err := q.Enqueue(eventqueue.NewEvent(&setEvent{value: "second"}))
	if err != nil {
		fmt.Println("enqueue:", err)
		return
	}

	// Results arrive in enqueue order. Each channel receives one value, then
	// the queue closes it.
	fmt.Println(<-first)
	fmt.Println(<-second)

	q.Stop()
	q.WaitToBeDrained()

	// Output:
	// first
	// second
}

func ExampleEventQueue_Stop() {
	q := eventqueue.NewEventQueue(slog.New(slog.DiscardHandler))
	q.Run()

	// Hold the in-flight event inside Handle. The queue's only goroutine stays
	// there, so the next event remains buffered and has not started.
	release := make(chan struct{})
	inFlight := &gateEvent{
		started: make(chan struct{}),
		release: release,
	}
	if _, err := q.Enqueue(eventqueue.NewEvent(inFlight)); err != nil {
		fmt.Println("enqueue:", err)
		return
	}
	<-inFlight.started

	queued := &setEvent{value: "queued"}
	queuedEv := eventqueue.NewEvent(queued)
	queuedResults, err := q.Enqueue(queuedEv)
	if err != nil {
		fmt.Println("enqueue:", err)
		return
	}

	// Stop cancels events that have not started. Handle for the event already
	// running is left to finish.
	q.Stop()
	close(release)
	q.WaitToBeDrained()

	_, queuedOpen := <-queuedResults
	fmt.Printf("in progress: done=%t\n", inFlight.done)
	fmt.Printf("queued: cancelled=%t done=%t open=%t\n", queuedEv.WasCancelled(), queued.done, queuedOpen)

	// Enqueue after Stop does not run the event. The results channel is already
	// closed, and the error is nil.
	late := &setEvent{value: "late"}
	lateEv := eventqueue.NewEvent(late)
	lateResults, err := q.Enqueue(lateEv)
	_, lateOpen := <-lateResults
	fmt.Printf("after stop: err=%v cancelled=%t done=%t open=%t\n", err, lateEv.WasCancelled(), late.done, lateOpen)

	// Output:
	// in progress: done=true
	// queued: cancelled=true done=false open=false
	// after stop: err=<nil> cancelled=true done=false open=false
}
