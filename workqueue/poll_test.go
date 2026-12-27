// SPDX-License-Identifier: Apache-2.0

package workqueue

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type flagEvent struct {
	mu      sync.Mutex
	ready   bool
	waiters map[Waiter]struct{}
}

func newFlagEvent() *flagEvent {
	return &flagEvent{waiters: make(map[Waiter]struct{})}
}

func (f *flagEvent) Ready() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ready
}

func (f *flagEvent) AddWaiter(w Waiter) {
	f.mu.Lock()
	f.waiters[w] = struct{}{}
	f.mu.Unlock()
}

func (f *flagEvent) RemoveWaiter(w Waiter) {
	f.mu.Lock()
	delete(f.waiters, w)
	f.mu.Unlock()
}

func (f *flagEvent) Set() {
	f.mu.Lock()
	f.ready = true
	waiters := snapshotWaiters(f.waiters)
	f.mu.Unlock()
	for _, w := range waiters {
		w.Wake(f)
	}
}

func TestPollSignal(t *testing.T) {
	sig := NewSignal()
	events := []Event{{Obj: sig}}

	go func() {
		time.Sleep(20 * time.Millisecond)
		sig.Raise(7)
	}()

	require.NoError(t, Poll(events, time.Second))
	require.Equal(t, StateReady, events[0].State)
	signaled, result := sig.Check()
	require.True(t, signaled)
	require.Equal(t, 7, result)
}

func TestPollAlreadyReady(t *testing.T) {
	sig := NewSignal()
	sig.Raise(1)
	events := []Event{{Obj: sig}}
	require.NoError(t, Poll(events, Forever))
	require.Equal(t, StateReady, events[0].State)
}

func TestPollTimeout(t *testing.T) {
	sig := NewSignal()
	events := []Event{{Obj: sig}}
	require.ErrorIs(t, Poll(events, 20*time.Millisecond), ErrTimeout)
	require.Equal(t, StateNotReady, events[0].State)
}

func TestPollNoWait(t *testing.T) {
	sig := NewSignal()
	events := []Event{{Obj: sig}}
	require.ErrorIs(t, Poll(events, NoWait), ErrTimeout)

	sig.Raise(0)
	require.NoError(t, Poll(events, NoWait))
	require.Equal(t, StateReady, events[0].State)
}

func TestPollCustomEvent(t *testing.T) {
	flag := newFlagEvent()
	events := []Event{{Obj: flag}}

	go func() {
		time.Sleep(20 * time.Millisecond)
		flag.Set()
	}()

	require.NoError(t, Poll(events, time.Second))
	require.Equal(t, StateReady, events[0].State)
}

func TestPollMsgQ(t *testing.T) {
	q := NewMsgQ[string](2)
	events := []Event{{Obj: q}}

	go func() {
		time.Sleep(20 * time.Millisecond)
		q.Put("hello")
	}()

	require.NoError(t, Poll(events, time.Second))
	require.Equal(t, StateReady, events[0].State)
	item, ok := q.Get()
	require.True(t, ok)
	require.Equal(t, "hello", item)
}

func TestPollWorkSignal(t *testing.T) {
	q := startQueue(t)
	sig := NewSignal()
	events := []Event{{Obj: sig}}

	done := make(chan error, 1)
	var p PollWork
	require.NoError(t, InitPoll(&p, func(w *Work) {
		pw := PollFromWork(w)
		done <- pw.Result()
	}))
	require.NoError(t, SubmitPollTo(q, &p, events, Forever))

	time.Sleep(10 * time.Millisecond)
	sig.Raise(1)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("poll work did not run")
	}
	require.NoError(t, FlushPoll(&p))
	require.Equal(t, StateReady, events[0].State)
}

func TestPollWorkAlreadySignaled(t *testing.T) {
	q := startQueue(t)
	sig := NewSignal()
	sig.Raise(1)
	events := []Event{{Obj: sig}}

	var ran atomic.Bool
	var p PollWork
	require.NoError(t, InitPoll(&p, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, SubmitPollTo(q, &p, events, Forever))
	require.NoError(t, FlushPoll(&p))
	require.True(t, ran.Load())
}

func TestPollWorkTimeout(t *testing.T) {
	q := startQueue(t)
	sig := NewSignal()
	events := []Event{{Obj: sig}}

	done := make(chan error, 1)
	var p PollWork
	require.NoError(t, InitPoll(&p, func(w *Work) {
		done <- PollFromWork(w).Result()
	}))
	require.NoError(t, SubmitPollTo(q, &p, events, 30*time.Millisecond))

	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrTimeout)
	case <-time.After(time.Second):
		t.Fatal("timed poll work did not run")
	}
}

func TestPollWorkCancel(t *testing.T) {
	q := startQueue(t)
	sig := NewSignal()
	events := []Event{{Obj: sig}}

	var ran atomic.Bool
	var p PollWork
	require.NoError(t, InitPoll(&p, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, SubmitPollTo(q, &p, events, Forever))
	require.NoError(t, CancelPoll(&p))
	require.False(t, p.Pending())

	sig.Raise(1)
	time.Sleep(30 * time.Millisecond)
	require.False(t, ran.Load())
}

func TestPollWorkCustomEvent(t *testing.T) {
	q := startQueue(t)
	flag := newFlagEvent()
	events := []Event{{Obj: flag}}

	var ran atomic.Bool
	var p PollWork
	require.NoError(t, InitPoll(&p, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, SubmitPollTo(q, &p, events, Forever))
	flag.Set()
	require.NoError(t, FlushPoll(&p))
	require.True(t, ran.Load())
}

func TestPollWorkMsgQRearm(t *testing.T) {
	q := startQueue(t)
	msgq := NewMsgQ[int](4)
	events := []Event{{Obj: msgq}}

	var got []int
	var mu sync.Mutex
	var p PollWork
	require.NoError(t, InitPoll(&p, func(w *Work) {
		pw := PollFromWork(w)
		for {
			item, ok := msgq.Get()
			if !ok {
				break
			}
			mu.Lock()
			got = append(got, item)
			mu.Unlock()
		}
		require.NoError(t, SubmitPollTo(q, pw, pw.Events(), Forever))
	}))
	require.NoError(t, SubmitPollTo(q, &p, events, Forever))

	msgq.Put(1)
	msgq.Put(2)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 2
	}, time.Second, 10*time.Millisecond)

	require.NoError(t, CancelPoll(&p))
	mu.Lock()
	require.Equal(t, []int{1, 2}, got)
	mu.Unlock()
}
