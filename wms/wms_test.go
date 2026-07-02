package wms

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// noopHandler returns immediately without doing any work.
var noopHandler HandlerFunc = func(ctx context.Context, idx, total int) error { return nil }

// sleepyHandler sleeps for d on every call, respecting ctx cancellation.
func sleepyHandler(d time.Duration) HandlerFunc {
	return func(ctx context.Context, idx, total int) error {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
}

// newClient builds a client with a single named pool.
func newClient(poolName string, pollers, subWorkers, queueSize int) *WmsClient {
	c := NewWmsClient() // no logger → silent in tests
	c.AddPool(PoolConfig{
		Name:           poolName,
		PollerCount:    pollers,
		SubWorkerCount: subWorkers,
		QueueSize:      queueSize,
	})
	return c
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestSubmitSucceeds verifies a valid task is accepted and tracked as pending.
func TestSubmitSucceeds(t *testing.T) {
	c := newClient("p", 1, 2, 4)
	task := &Task{ID: 1, Pool: "p", Handler: noopHandler}
	if !c.Submit(task) {
		t.Fatal("expected Submit to return true")
	}
	c.mu.Lock()
	_, exists := c.pending[1]
	c.mu.Unlock()
	if !exists {
		t.Fatal("expected task to be in pending map")
	}
}

// TestSubmitUnknownPool returns false for tasks targeting an unregistered pool.
func TestSubmitUnknownPool(t *testing.T) {
	c := NewWmsClient()
	task := &Task{ID: 1, Pool: "missing", Handler: noopHandler}
	if c.Submit(task) {
		t.Fatal("expected Submit to fail for unknown pool")
	}
}

// TestSubmitNilHandlerRejected ensures tasks with a nil Handler are rejected.
func TestSubmitNilHandlerRejected(t *testing.T) {
	c := newClient("p", 1, 2, 4)
	if c.Submit(&Task{ID: 1, Pool: "p", Handler: nil}) {
		t.Fatal("expected nil-handler task to be rejected")
	}
}

// TestDuplicateIDRejected ensures the same task ID cannot be submitted twice.
func TestDuplicateIDRejected(t *testing.T) {
	c := newClient("p", 1, 2, 4)
	task := &Task{ID: 42, Pool: "p", Handler: noopHandler}
	if !c.Submit(task) {
		t.Fatal("first submit should succeed")
	}
	if c.Submit(&Task{ID: 42, Pool: "p", Handler: noopHandler}) {
		t.Fatal("duplicate ID should be rejected")
	}
}

// TestQueueFull verifies Submit returns false when the pool queue is full.
func TestQueueFull(t *testing.T) {
	// QueueSize=1, no pollers running → fills immediately.
	c := newClient("p", 0, 1, 1)
	if !c.Submit(&Task{ID: 1, Pool: "p", Handler: noopHandler}) {
		t.Fatal("first submit should succeed")
	}
	if c.Submit(&Task{ID: 2, Pool: "p", Handler: noopHandler}) {
		t.Fatal("second submit should fail (queue full)")
	}
}

// TestCancelNonExistentTask returns false for unknown IDs.
func TestCancelNonExistentTask(t *testing.T) {
	c := NewWmsClient()
	if c.CancelTask(999) {
		t.Fatal("expected false for unknown task ID")
	}
}

// TestTaskCompletesNormally verifies that a task runs to completion and is
// removed from pending.
func TestTaskCompletesNormally(t *testing.T) {
	var ran atomic.Int32
	c := newClient("p", 1, 3, 4)
	c.Start()

	handler := func(ctx context.Context, idx, total int) error {
		ran.Add(1)
		return nil
	}
	task := &Task{ID: 1, Pool: "p", Handler: handler}
	if !c.Submit(task) {
		t.Fatal("expected submit to succeed")
	}

	time.Sleep(100 * time.Millisecond)
	c.Stop()

	// Each of the 3 sub-workers called handler once.
	if ran.Load() != 3 {
		t.Fatalf("expected handler to be called 3 times, got %d", ran.Load())
	}
	c.mu.Lock()
	_, exists := c.pending[1]
	c.mu.Unlock()
	if exists {
		t.Fatal("completed task should have been removed from pending")
	}
}

// TestCancelQueuedTask verifies a task cancelled while still in the queue is
// skipped by the poller (handler never runs).
func TestCancelQueuedTask(t *testing.T) {
	var ran atomic.Int32
	c := newClient("p", 1, 2, 8)
	c.Start()

	// Blocker keeps the poller busy long enough that the second task stays queued.
	blocker := &Task{ID: 99, Pool: "p", Handler: sleepyHandler(200 * time.Millisecond)}
	target := &Task{ID: 100, Pool: "p", Handler: func(ctx context.Context, idx, total int) error {
		ran.Add(1)
		return nil
	}}

	c.Submit(blocker)
	c.Submit(target)

	// Cancel target while it's still queued behind blocker.
	c.CancelTask(target.ID)

	time.Sleep(400 * time.Millisecond)
	c.Stop()

	if ran.Load() != 0 {
		t.Fatalf("handler of cancelled queued task should not have run, ran %d time(s)", ran.Load())
	}
}

// TestCancelRunningTask verifies that cancelling a running task stops sub-workers.
func TestCancelRunningTask(t *testing.T) {
	// Each sub-worker sleeps 2s – we cancel at 50ms.
	c := newClient("p", 1, 5, 4)
	c.Start()

	task := &Task{ID: 7, Pool: "p", Handler: sleepyHandler(2 * time.Second)}
	if !c.Submit(task) {
		t.Fatal("expected submit to succeed")
	}

	// Give the poller time to dequeue and start sub-workers.
	time.Sleep(30 * time.Millisecond)

	if !c.CancelTask(task.ID) {
		t.Fatal("expected CancelTask to return true for a running task")
	}

	// Sub-workers should stop within one sleep tick.
	time.Sleep(100 * time.Millisecond)
	c.Stop()

	c.mu.Lock()
	_, exists := c.pending[task.ID]
	c.mu.Unlock()
	if exists {
		t.Fatal("cancelled task still in pending")
	}
}

// TestMultiplePools verifies that tasks are routed to the correct pool and
// that both pools run concurrently.
func TestMultiplePools(t *testing.T) {
	var aRan, bRan atomic.Int32

	c := NewWmsClient()
	c.AddPool(PoolConfig{Name: "a", PollerCount: 1, SubWorkerCount: 2, QueueSize: 4})
	c.AddPool(PoolConfig{Name: "b", PollerCount: 1, SubWorkerCount: 3, QueueSize: 4})
	c.Start()

	c.Submit(&Task{ID: 1, Pool: "a", Handler: func(ctx context.Context, idx, total int) error {
		aRan.Add(1)
		return nil
	}})
	c.Submit(&Task{ID: 2, Pool: "b", Handler: func(ctx context.Context, idx, total int) error {
		bRan.Add(1)
		return nil
	}})

	time.Sleep(100 * time.Millisecond)
	c.Stop()

	// Pool "a" has 2 sub-workers, pool "b" has 3.
	if aRan.Load() != 2 {
		t.Fatalf("pool a: expected 2 sub-worker calls, got %d", aRan.Load())
	}
	if bRan.Load() != 3 {
		t.Fatalf("pool b: expected 3 sub-worker calls, got %d", bRan.Load())
	}
}

// TestSubWorkerIndexRange verifies that HandlerFunc receives correct idx values.
func TestSubWorkerIndexRange(t *testing.T) {
	const workers = 4
	seen := make([]atomic.Int32, workers)

	c := newClient("p", 1, workers, 4)
	c.Start()

	handler := func(ctx context.Context, idx, total int) error {
		if idx < 0 || idx >= total {
			t.Errorf("idx %d out of range [0, %d)", idx, total)
		}
		seen[idx].Add(1)
		return nil
	}
	c.Submit(&Task{ID: 1, Pool: "p", Handler: handler})

	time.Sleep(50 * time.Millisecond)
	c.Stop()

	for i, s := range seen {
		if s.Load() != 1 {
			t.Errorf("sub-worker index %d: expected 1 call, got %d", i, s.Load())
		}
	}
}

// TestDuplicatePoolPanics verifies AddPool panics on duplicate names.
func TestDuplicatePoolPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on duplicate pool name")
		}
	}()
	c := NewWmsClient()
	c.AddPool(PoolConfig{Name: "x", PollerCount: 1, SubWorkerCount: 1, QueueSize: 1})
	c.AddPool(PoolConfig{Name: "x", PollerCount: 1, SubWorkerCount: 1, QueueSize: 1})
}
