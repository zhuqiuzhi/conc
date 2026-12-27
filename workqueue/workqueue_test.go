// SPDX-License-Identifier: Apache-2.0

package workqueue

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func startQueue(t *testing.T) *Queue {
	t.Helper()
	q := NewQueue(t.Name())
	require.NoError(t, q.Start())
	t.Cleanup(func() {
		require.NoError(t, q.Stop())
	})
	return q
}

func TestSubmitRunsHandler(t *testing.T) {
	q := startQueue(t)

	var ran atomic.Bool
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, SubmitTo(q, &w))
	require.NoError(t, Flush(&w))
	require.True(t, ran.Load())
	require.False(t, w.Pending())
}

func TestSubmitWhileQueuedRunsOnce(t *testing.T) {
	q := startQueue(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var first Work
	require.NoError(t, Init(&first, func(*Work) {
		close(started)
		<-release
	}))
	require.NoError(t, SubmitTo(q, &first))
	<-started

	var count atomic.Int32
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		count.Add(1)
	}))
	require.NoError(t, SubmitTo(q, &w))
	require.NoError(t, SubmitTo(q, &w))
	require.NoError(t, SubmitTo(q, &w))

	close(release)
	require.NoError(t, Flush(&first))
	require.NoError(t, Flush(&w))
	require.Equal(t, int32(1), count.Load())
}

func TestSubmitWhileRunningRunsAgain(t *testing.T) {
	q := startQueue(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var count atomic.Int32
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		n := count.Add(1)
		if n == 1 {
			close(started)
			<-release
		}
	}))
	require.NoError(t, SubmitTo(q, &w))
	<-started
	require.NoError(t, SubmitTo(q, &w))
	close(release)
	require.NoError(t, Flush(&w))
	require.Equal(t, int32(2), count.Load())
}

func TestCancelQueuedWork(t *testing.T) {
	q := startQueue(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var blocker Work
	require.NoError(t, Init(&blocker, func(*Work) {
		close(started)
		<-release
	}))
	require.NoError(t, SubmitTo(q, &blocker))
	<-started

	var ran atomic.Bool
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, SubmitTo(q, &w))
	require.NoError(t, Cancel(&w))
	require.False(t, w.Pending())

	close(release)
	require.NoError(t, Flush(&blocker))
	require.False(t, ran.Load())
}

func TestCancelSyncWaitsForRunningHandler(t *testing.T) {
	q := startQueue(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		close(started)
		<-release
	}))
	require.NoError(t, SubmitTo(q, &w))
	<-started

	done := make(chan struct{})
	go func() {
		require.NoError(t, CancelSync(&w))
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("CancelSync returned while handler was still running")
	case <-time.After(20 * time.Millisecond):
	}

	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("CancelSync did not return after handler finished")
	}
	require.False(t, w.Pending())
}

func TestDrainAndStopRejectSubmit(t *testing.T) {
	q := NewQueue("drain")
	require.NoError(t, q.Start())

	var ran atomic.Bool
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, SubmitTo(q, &w))
	require.NoError(t, q.Drain())
	require.True(t, ran.Load())

	require.NoError(t, q.Stop())

	var late Work
	require.NoError(t, Init(&late, func(*Work) {}))
	require.ErrorIs(t, SubmitTo(q, &late), ErrStopped)
}

func TestSubmitBeforeStart(t *testing.T) {
	q := NewQueue("idle")
	var w Work
	require.NoError(t, Init(&w, func(*Work) {}))
	require.ErrorIs(t, SubmitTo(q, &w), ErrNotStarted)
}

func TestScheduleKeepsFirstDeadline(t *testing.T) {
	q := startQueue(t)

	var ran atomic.Int32
	var d Delayable
	require.NoError(t, InitDelayable(&d, func(*Work) {
		ran.Add(1)
	}))

	require.NoError(t, ScheduleForQueue(q, &d, 40*time.Millisecond))
	require.NoError(t, ScheduleForQueue(q, &d, 200*time.Millisecond))

	time.Sleep(80 * time.Millisecond)
	require.NoError(t, FlushDelayable(&d))
	require.Equal(t, int32(1), ran.Load())
}

func TestRescheduleReplacesDeadline(t *testing.T) {
	q := startQueue(t)

	var ran atomic.Int32
	var d Delayable
	require.NoError(t, InitDelayable(&d, func(*Work) {
		ran.Add(1)
	}))

	require.NoError(t, ScheduleForQueue(q, &d, 30*time.Millisecond))
	require.NoError(t, RescheduleForQueue(q, &d, 80*time.Millisecond))

	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(0), ran.Load())
	require.NoError(t, FlushDelayable(&d))
	require.Equal(t, int32(1), ran.Load())
}

func TestCancelDelayable(t *testing.T) {
	q := startQueue(t)

	var ran atomic.Bool
	var d Delayable
	require.NoError(t, InitDelayable(&d, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, ScheduleForQueue(q, &d, 50*time.Millisecond))
	require.NoError(t, CancelDelayable(&d))
	require.NoError(t, FlushDelayable(&d))
	time.Sleep(70 * time.Millisecond)
	require.False(t, ran.Load())
}

func TestSystemQueueSubmit(t *testing.T) {
	var ran atomic.Bool
	var w Work
	require.NoError(t, Init(&w, func(*Work) {
		ran.Store(true)
	}))
	require.NoError(t, Submit(&w))
	require.NoError(t, Flush(&w))
	require.True(t, ran.Load())
}

func TestFIFOOrder(t *testing.T) {
	q := startQueue(t)

	var mu sync.Mutex
	var order []int
	makeWork := func(n int) *Work {
		w := &Work{}
		require.NoError(t, Init(w, func(*Work) {
			mu.Lock()
			order = append(order, n)
			mu.Unlock()
		}))
		return w
	}

	items := []*Work{makeWork(1), makeWork(2), makeWork(3)}
	for _, w := range items {
		require.NoError(t, SubmitTo(q, w))
	}
	for _, w := range items {
		require.NoError(t, Flush(w))
	}
	require.Equal(t, []int{1, 2, 3}, order)
}
