// Package wms is a generic, configurable worker-management library.
//
// # Architecture
//
//	NewWmsClient()
//	  └── AddPool(PoolConfig{Name:"A", PollerCount:2, SubWorkerCount:5, QueueSize:20})
//	  └── AddPool(PoolConfig{Name:"B", PollerCount:1, SubWorkerCount:3, QueueSize:10})
//	  └── Start()
//
//	Submit(&Task{ID:1, Pool:"A", Handler: myFn})
//	  └── routes to pool "A"'s queue
//	        └── one of pool "A"'s 2 pollers picks it up
//	              └── spawns 5 sub-workers, all sharing the same context
//	                    └── each calls myFn(ctx, subWorkerIdx, totalSubWorkers)
//
//	CancelTask(1)
//	  └── if queued  → poller sees missing pending entry and skips the task
//	  └── if running → context is cancelled; sub-workers return on ctx.Done()
package wms

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// ---------------------------------------------------------------------------
// Handler & Logger
// ---------------------------------------------------------------------------

// HandlerFunc is the user-supplied work function.
// It is called once per sub-worker in the fan-out group.
//
//   - ctx            – cancelled if CancelTask is called while the task is running.
//   - subWorkerIdx   – this sub-worker's 0-based index (0 … totalSubWorkers-1).
//   - totalSubWorkers – total number of sub-workers for this task.
//
// Use subWorkerIdx / totalSubWorkers to partition work across goroutines,
// or ignore them and let each sub-worker do identical independent work.
type HandlerFunc func(ctx context.Context, subWorkerIdx, totalSubWorkers int) error

// Logger is an optional interface for library-level log output.
// Pass a Logger to WmsClient via WithLogger to enable debug logging.
// If nil, the library produces no output.
type Logger interface {
	Printf(format string, args ...any)
}

// defaultLogger uses fmt.Printf so the library works out of the box when
// constructed via NewWmsClient(WithLogger(DefaultLogger)).
type defaultLogger struct{}

func (defaultLogger) Printf(format string, args ...any) { fmt.Printf(format+"\n", args...) }

// DefaultLogger is a ready-made Logger backed by fmt.Printf.
var DefaultLogger Logger = defaultLogger{}

// ---------------------------------------------------------------------------
// PoolConfig
// ---------------------------------------------------------------------------

// PoolConfig defines a named worker pool.
//
//	Name           – unique identifier; used in Submit and in log output.
//	PollerCount    – number of top-level goroutines draining this pool's queue.
//	                 Each poller handles one task at a time (sequential within a poller).
//	SubWorkerCount – goroutines spawned per task (fan-out).
//	                 The poller waits for all of them before picking the next task.
//	QueueSize      – capacity of the task channel; Submit drops tasks when full.
type PoolConfig struct {
	Name           string
	PollerCount    int
	SubWorkerCount int
	QueueSize      int
}

func (c PoolConfig) withDefaults() PoolConfig {
	if c.PollerCount <= 0 {
		c.PollerCount = 1
	}
	if c.SubWorkerCount <= 0 {
		c.SubWorkerCount = 1
	}
	if c.QueueSize <= 0 {
		c.QueueSize = 10
	}
	return c
}

// ---------------------------------------------------------------------------
// Task
// ---------------------------------------------------------------------------

// Task is the unit of work submitted to WmsClient.
type Task struct {
	// ID uniquely identifies this task within the client.
	// Must be unique across all pools while the task is pending.
	ID int

	// Pool is the name of the pool this task should be routed to.
	// Must match a pool registered via AddPool before calling Submit.
	Pool string

	// Handler is the function executed by each sub-worker.
	// Must not be nil.
	Handler HandlerFunc
}

// ---------------------------------------------------------------------------
// internal types
// ---------------------------------------------------------------------------

// taskEntry tracks a live (queued or running) task.
type taskEntry struct {
	task      *Task
	ctx       context.Context
	cancel    context.CancelFunc
	cancelled atomic.Bool // set by CancelTask so we can emit the right log line
}

// pool is the internal runtime state of one registered pool.
type pool struct {
	cfg   PoolConfig
	queue chan *Task
	wg    sync.WaitGroup // tracks this pool's poller goroutines
}

// ---------------------------------------------------------------------------
// Option / WmsClient
// ---------------------------------------------------------------------------

// Option is a functional option for WmsClient.
type Option func(*WmsClient)

// WithLogger attaches a Logger to the client.
// Pass wms.DefaultLogger for fmt.Printf-based output.
func WithLogger(l Logger) Option {
	return func(c *WmsClient) { c.logger = l }
}

// WmsClient is a generic, pool-based worker manager.
//
// Typical usage:
//
//	client := wms.NewWmsClient(wms.WithLogger(wms.DefaultLogger))
//	client.AddPool(wms.PoolConfig{Name: "fast", PollerCount: 2, SubWorkerCount: 4, QueueSize: 50})
//	client.AddPool(wms.PoolConfig{Name: "slow", PollerCount: 1, SubWorkerCount: 2, QueueSize: 10})
//	client.Start()
//
//	client.Submit(&wms.Task{ID: 1, Pool: "fast", Handler: myWork})
//	client.CancelTask(1)
//	client.Stop()
type WmsClient struct {
	logger Logger

	mu      sync.Mutex
	pools   map[string]*pool
	pending map[int]*taskEntry // task-id → live entry (across all pools)
}

// NewWmsClient creates a new, empty WmsClient.
// Register pools with AddPool, then call Start.
func NewWmsClient(opts ...Option) *WmsClient {
	c := &WmsClient{
		pools:   make(map[string]*pool),
		pending: make(map[int]*taskEntry),
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// AddPool registers a named pool.
// Must be called before Start. Panics on duplicate pool names.
func (c *WmsClient) AddPool(cfg PoolConfig) {
	cfg = cfg.withDefaults()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.pools[cfg.Name]; exists {
		panic(fmt.Sprintf("wms: pool %q already registered", cfg.Name))
	}
	c.pools[cfg.Name] = &pool{
		cfg:   cfg,
		queue: make(chan *Task, cfg.QueueSize),
	}
}

// Start launches all registered pools.
// Each pool starts PollerCount goroutines.
func (c *WmsClient) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.pools {
		for i := 0; i < p.cfg.PollerCount; i++ {
			name := fmt.Sprintf("%s/poller-%d", p.cfg.Name, i)
			p.wg.Add(1)
			go c.poller(name, p)
		}
	}
	c.logf("started %d pool(s)", len(c.pools))
}

// Stop closes all pool queues and blocks until every poller and all their
// in-flight sub-workers have exited.
func (c *WmsClient) Stop() {
	c.mu.Lock()
	pools := make([]*pool, 0, len(c.pools))
	for _, p := range c.pools {
		close(p.queue)
		pools = append(pools, p)
	}
	c.mu.Unlock()

	for _, p := range pools {
		p.wg.Wait()
	}
	c.logf("all pools stopped")
}

// Submit enqueues task into the pool named task.Pool.
//
// Returns false and does NOT enqueue if:
//   - task is nil or Handler is nil
//   - the named pool does not exist
//   - task.ID is already pending (duplicate)
//   - the pool's queue is full (non-blocking; task is dropped)
func (c *WmsClient) Submit(task *Task) bool {
	if task == nil || task.Handler == nil {
		return false
	}

	c.mu.Lock()
	p, poolExists := c.pools[task.Pool]
	if !poolExists {
		c.mu.Unlock()
		return false
	}
	if _, alreadyPending := c.pending[task.ID]; alreadyPending {
		c.mu.Unlock()
		return false
	}
	ctx, cancel := context.WithCancel(context.Background())
	entry := &taskEntry{task: task, ctx: ctx, cancel: cancel}
	c.pending[task.ID] = entry
	c.mu.Unlock()

	select {
	case p.queue <- task:
		c.logf("[submit] task %d → pool %q queued", task.ID, task.Pool)
		return true
	default:
		// Queue full – roll back registration.
		c.mu.Lock()
		cancel()
		delete(c.pending, task.ID)
		c.mu.Unlock()
		c.logf("[submit] task %d → pool %q dropped (queue full)", task.ID, task.Pool)
		return false
	}
}

// CancelTask cancels the task with the given ID.
//
//   - Queued task: the poller sees the missing pending entry and skips it.
//   - Running task: the shared context is cancelled; sub-workers return on ctx.Done().
//
// Returns false if the ID is not found (task completed or never submitted).
func (c *WmsClient) CancelTask(id int) bool {
	c.mu.Lock()
	entry, exists := c.pending[id]
	if !exists {
		c.mu.Unlock()
		return false
	}
	entry.cancelled.Store(true)
	cancel := entry.cancel
	delete(c.pending, id) // remove so the poller skips it if still queued
	c.mu.Unlock()

	cancel()
	c.logf("[cancel] task %d cancelled", id)
	return true
}

// ---------------------------------------------------------------------------
// Internal machinery
// ---------------------------------------------------------------------------

// poller drains p.queue sequentially.
// For each task it fans out to p.cfg.SubWorkerCount goroutines and waits for
// all of them before picking the next task.
func (c *WmsClient) poller(name string, p *pool) {
	defer p.wg.Done()

	for task := range p.queue {
		c.mu.Lock()
		entry, exists := c.pending[task.ID]
		c.mu.Unlock()

		if !exists {
			// CancelTask removed it while it was queued.
			c.logf("[%s] task %d was cancelled before execution, skipping", name, task.ID)
			continue
		}

		n := p.cfg.SubWorkerCount
		c.logf("[%s] task %d picked up → spawning %d sub-worker(s)", name, task.ID, n)
		c.runTask(name, n, task, entry)
	}

	c.logf("[%s] shut down", name)
}

// runTask fans task.Handler out to subWorkerCount goroutines.
// All goroutines share entry.ctx so that CancelTask can abort the whole group.
// The function blocks until every goroutine has returned.
func (c *WmsClient) runTask(pollerName string, subWorkerCount int, task *Task, entry *taskEntry) {
	var wg sync.WaitGroup
	ctx := entry.ctx

	for i := 0; i < subWorkerCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if err := task.Handler(ctx, idx, subWorkerCount); err != nil {
				c.logf("[%s][task %d][sub-worker %d] error: %v", pollerName, task.ID, idx, err)
			}
		}(i)
	}

	wg.Wait()

	// Release context resources (idempotent if CancelTask already called it).
	entry.cancel()

	// Remove from pending only if CancelTask hasn't already done so.
	c.mu.Lock()
	delete(c.pending, task.ID)
	c.mu.Unlock()

	if entry.cancelled.Load() {
		c.logf("[%s] task %d aborted", pollerName, task.ID)
	} else {
		c.logf("[%s] task %d completed", pollerName, task.ID)
	}
}

// logf writes to the attached logger; does nothing if no logger is set.
func (c *WmsClient) logf(format string, args ...any) {
	if c.logger != nil {
		c.logger.Printf(format, args...)
	}
}
