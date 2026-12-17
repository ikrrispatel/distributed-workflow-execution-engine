package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/client"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func main() {
	base := flag.String("server", "http://127.0.0.1:8080", "workflowd URL")
	id := flag.String("id", "worker-1", "worker identity")
	caps := flag.String("capabilities", "", "comma-separated capabilities")
	concurrency := flag.Int("concurrency", 1, "claim batch size")
	lease := flag.Duration("lease", 10*time.Second, "lease duration")
	crashAfterClaims := flag.Bool("crash-after-claims", false, "exit after the first non-empty claim batch (fault injection only)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c := client.NewWithToken(*base, os.Getenv("WORKFLOW_API_TOKEN"))
	worker := workflow.Worker{ID: *id, Concurrency: *concurrency, Capabilities: split(*caps)}
	if err := registerWithRetry(ctx, c, worker); err != nil {
		log.Fatal(err)
	}
	sem := make(chan struct{}, worker.Concurrency)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		available := cap(sem) - len(sem)
		if available == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		claims, err := c.Claim(ctx, *id, worker.Capabilities, available, *lease)
		if err != nil {
			log.Fatal(err)
		}
		if len(claims) == 0 {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if *crashAfterClaims {
			log.Printf("fault injection: exiting after claiming %d task(s)", len(claims))
			os.Exit(137)
		}
		for _, claim := range claims {
			sem <- struct{}{}
			go func() { defer func() { <-sem }(); execute(ctx, c, claim, *lease) }()
		}
	}
}

func registerWithRetry(ctx context.Context, c *client.Client, worker workflow.Worker) error {
	var last error
	for attempt := 0; ; attempt++ {
		if err := c.RegisterWorker(ctx, worker); err == nil {
			return nil
		} else {
			last = err
		}
		backoff := 50 * time.Millisecond
		for i := 0; i < attempt && backoff < time.Second; i++ {
			backoff *= 2
		}
		if backoff > time.Second {
			backoff = time.Second
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("worker registration: %w (last error: %v)", ctx.Err(), last)
		case <-timer.C:
		}
	}
}
func execute(ctx context.Context, c *client.Client, claim workflow.Claim, lease time.Duration) {
	leaseCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopRenew := make(chan struct{})
	defer close(stopRenew)
	go func() {
		interval := lease / 3
		if interval < 10*time.Millisecond {
			interval = 10 * time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-leaseCtx.Done():
				return
			case <-ticker.C:
				if err := c.Renew(leaseCtx, claim, lease); err != nil {
					log.Printf("lease renewal for %s/%s stopped: %v", claim.ExecutionID, claim.Task.ID, err)
					return
				}
			}
		}
	}()
	handler, ok := map[string]func(context.Context, workflow.TaskInstance) ([]byte, error){"echo": func(_ context.Context, t workflow.TaskInstance) ([]byte, error) { return t.Input, nil }, "sleep": func(ctx context.Context, task workflow.TaskInstance) ([]byte, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(sleepDuration(task)):
			return []byte(`{"slept":true}`), nil
		}
	}, "flaky": func(_ context.Context, _ workflow.TaskInstance) ([]byte, error) {
		return nil, errors.New("controlled flaky failure")
	}}[claim.Task.Handler]
	if !ok {
		_ = c.Fail(ctx, claim, fmt.Sprintf("handler %q not registered", claim.Task.Handler), false)
		return
	}
	out, err := handler(ctx, claim.Task)
	if err == nil {
		if e := c.Complete(ctx, claim, out); e != nil {
			log.Printf("stale completion rejected: %v", e)
		}
	} else {
		_ = c.Fail(ctx, claim, err.Error(), true)
	}
}
func sleepDuration(task workflow.TaskInstance) time.Duration {
	var input struct {
		Duration time.Duration `json:"duration_ns"`
	}
	if len(task.Input) > 0 && json.Unmarshal(task.Input, &input) == nil && input.Duration > 0 {
		return input.Duration
	}
	return 250 * time.Millisecond
}
func split(v string) []string {
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
