// SPDX-License-Identifier: Apache-2.0

package workqueue_test

import (
	"fmt"
	"sync"
	"time"

	"github.com/zhuqiuzhi/conc/workqueue"
)

func ExampleSubmit() {
	q := workqueue.NewQueue("example")
	_ = q.Start()

	var w workqueue.Work
	_ = workqueue.Init(&w, func(*workqueue.Work) {
		fmt.Println("handled")
	})
	_ = workqueue.SubmitTo(q, &w)
	_ = workqueue.Flush(&w)
	_ = q.Stop()

	// Output:
	// handled
}

func ExamplePoll() {
	sig := workqueue.NewSignal()
	events := []workqueue.Event{{Obj: sig}}

	go func() {
		time.Sleep(10 * time.Millisecond)
		sig.Raise(1)
	}()

	_ = workqueue.Poll(events, workqueue.Forever)
	fmt.Println(events[0].State == workqueue.StateReady)

	// Output:
	// true
}

func ExamplePollWork() {
	q := workqueue.NewQueue("poll")
	_ = q.Start()

	msgq := workqueue.NewMsgQ[string](1)
	events := []workqueue.Event{{Obj: msgq}}

	var p workqueue.PollWork
	_ = workqueue.InitPoll(&p, func(w *workqueue.Work) {
		item, _ := msgq.Get()
		fmt.Println(item)
	})
	_ = workqueue.SubmitPollTo(q, &p, events, workqueue.Forever)

	msgq.Put("ready")
	_ = workqueue.FlushPoll(&p)
	_ = q.Stop()

	// Output:
	// ready
}

type deviceReady struct {
	mu      sync.Mutex
	ready   bool
	waiters map[workqueue.Waiter]struct{}
}

func (d *deviceReady) Ready() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ready
}

func (d *deviceReady) AddWaiter(w workqueue.Waiter) {
	d.mu.Lock()
	if d.waiters == nil {
		d.waiters = make(map[workqueue.Waiter]struct{})
	}
	d.waiters[w] = struct{}{}
	d.mu.Unlock()
}

func (d *deviceReady) RemoveWaiter(w workqueue.Waiter) {
	d.mu.Lock()
	delete(d.waiters, w)
	d.mu.Unlock()
}

func (d *deviceReady) Set() {
	d.mu.Lock()
	d.ready = true
	waiters := make([]workqueue.Waiter, 0, len(d.waiters))
	for w := range d.waiters {
		waiters = append(waiters, w)
	}
	d.mu.Unlock()
	for _, w := range waiters {
		w.Wake(d)
	}
}

func ExamplePoll_customEvent() {
	dev := &deviceReady{}
	events := []workqueue.Event{{Obj: dev}}

	go func() {
		time.Sleep(10 * time.Millisecond)
		dev.Set()
	}()

	_ = workqueue.Poll(events, workqueue.Forever)
	fmt.Println("device ready")

	// Output:
	// device ready
}
