package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

type Handler func(context.Context, workflow.TaskInstance) ([]byte, error)
type PermanentError struct{ Err error }

func (e PermanentError) Error() string { return e.Err.Error() }
func (e PermanentError) Unwrap() error { return e.Err }
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return PermanentError{Err: err}
}

type Metrics struct {
	Claims            atomic.Int64
	Successes         atomic.Int64
	Failures          atomic.Int64
	Recoveries        atomic.Int64
	StaleCompletions  atomic.Int64
	PersistenceErrors atomic.Int64
}
type Engine struct {
	Store    store.Store
	handlers map[string]Handler
	mu       sync.RWMutex
	Metrics  Metrics
	Logger   *slog.Logger
}

func New(s store.Store) *Engine {
	return &Engine{Store: s, handlers: map[string]Handler{}, Logger: slog.Default()}
}
func (e *Engine) Register(name string, handler Handler) error {
	if name == "" || handler == nil {
		return errors.New("handler name and function are required")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.handlers[name]; ok {
		return fmt.Errorf("handler %q already registered", name)
	}
	e.handlers[name] = handler
	return nil
}
func (e *Engine) handler(name string) (Handler, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	h, ok := e.handlers[name]
	return h, ok
}
func (e *Engine) RegisterDefinition(ctx context.Context, d workflow.WorkflowDefinition) error {
	return e.Store.RegisterDefinition(ctx, d)
}
func (e *Engine) Submit(ctx context.Context, id string, d workflow.WorkflowDefinition, key string, now time.Time) (*workflow.Execution, error) {
	return e.Store.Submit(ctx, id, d, key, now)
}

type WorkerConfig struct {
	ID            string
	Capabilities  []string
	Concurrency   int
	LeaseDuration time.Duration
	PollInterval  time.Duration
}

func (c WorkerConfig) normalized() WorkerConfig {
	if c.Concurrency < 1 {
		c.Concurrency = 1
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = 15 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 50 * time.Millisecond
	}
	return c
}

func (e *Engine) RunWorker(ctx context.Context, cfg WorkerConfig) error {
	cfg = cfg.normalized()
	if err := e.Store.RegisterWorker(ctx, workflow.Worker{ID: cfg.ID, Capabilities: cfg.Capabilities, Concurrency: cfg.Concurrency, LastHeartbeat: time.Now()}); err != nil {
		return err
	}
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup
	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := e.Store.Heartbeat(ctx, cfg.ID, time.Now()); err != nil {
				return err
			}
			available := cfg.Concurrency - len(sem)
			if available <= 0 {
				continue
			}
			claims, err := e.Store.ClaimReady(ctx, cfg.ID, cfg.Capabilities, available, cfg.LeaseDuration, time.Now())
			if err != nil {
				return err
			}
			e.Metrics.Claims.Add(int64(len(claims)))
			for _, claim := range claims {
				sem <- struct{}{}
				wg.Add(1)
				go func(c workflow.Claim) { defer wg.Done(); defer func() { <-sem }(); e.execute(ctx, c, cfg) }(claim)
			}
		}
	}
}

func (e *Engine) RunScheduler(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			n, err := e.Store.RecoverExpired(ctx, now)
			if err != nil {
				return err
			}
			e.Metrics.Recoveries.Add(int64(n))
		}
	}
}
func (e *Engine) execute(parent context.Context, c workflow.Claim, cfg WorkerConfig) {
	h, ok := e.handler(c.Task.Handler)
	if !ok {
		if err := e.Store.Fail(parent, c, `handler is not registered`, false, time.Now()); err != nil {
			e.recordPersistenceError(err, c)
		}
		e.Metrics.Failures.Add(1)
		return
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	if c.Task.Timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, c.Task.Timeout)
		defer cancel()
	}
	stop := make(chan struct{})
	defer close(stop)
	go e.renewLoop(ctx, c, cfg, stop)
	out, err := h(ctx, c.Task)
	now := time.Now()
	if parent.Err() != nil {
		return
	}
	if err == nil {
		if err = e.Store.Complete(parent, c, out, now); err == nil {
			e.Metrics.Successes.Add(1)
		} else {
			e.recordPersistenceError(err, c)
		}
	} else {
		if parent.Err() != nil {
			return
		}
		retryable := !isPermanent(err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			retryable = true
		}
		if ferr := e.Store.Fail(parent, c, err.Error(), retryable, now); ferr == nil {
			e.Metrics.Failures.Add(1)
		} else {
			e.recordPersistenceError(ferr, c)
		}
	}
}

func (e *Engine) recordPersistenceError(err error, c workflow.Claim) {
	e.Metrics.PersistenceErrors.Add(1)
	e.Logger.Error("task state mutation failed", "workflow_id", c.ExecutionID, "task_id", c.Task.ID, "attempt_id", c.Attempt.ID, "error", err)
	if errors.Is(err, workflow.ErrStaleLease) {
		e.Metrics.StaleCompletions.Add(1)
	}
}
func (e *Engine) renewLoop(ctx context.Context, c workflow.Claim, cfg WorkerConfig, stop <-chan struct{}) {
	interval := cfg.LeaseDuration / 3
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if err := e.Store.RenewLease(ctx, c, now, cfg.LeaseDuration); err != nil {
				return
			}
		}
	}
}
func isPermanent(err error) bool { var p PermanentError; return errors.As(err, &p) }
