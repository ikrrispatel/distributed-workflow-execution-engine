package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func TestPostgresRoundTripAndFencing(t *testing.T) {
	dsn := os.Getenv("PROJECT006_DATABASE_URL")
	if dsn == "" {
		t.Skip("PROJECT006_DATABASE_URL is not configured; PostgreSQL integration is environment-dependent")
	}
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	s, err := NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `TRUNCATE execution_events,execution_attempts,task_instances,workflow_instances,workflow_definitions,worker_registrations CASCADE`); err != nil {
		t.Fatal(err)
	}
	definition := workflow.WorkflowDefinition{Name: "integration-" + now.Format("150405.000000"), Version: "1", Tasks: []workflow.TaskSpec{{ID: "a", Handler: "echo", Retry: workflow.RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond}}}}
	if err := s.RegisterWorker(ctx, workflow.Worker{ID: "pg-worker-a", Concurrency: 1, LastHeartbeat: now}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterWorker(ctx, workflow.Worker{ID: "pg-worker-b", Concurrency: 1, LastHeartbeat: now}); err != nil {
		t.Fatal(err)
	}
	run, err := s.Submit(ctx, "pg-run-"+now.Format("150405.000000"), definition, "", now)
	if err != nil {
		t.Fatal(err)
	}
	old, err := s.ClaimReady(ctx, "pg-worker-a", nil, 1, time.Second, now)
	if err != nil || len(old) != 1 {
		t.Fatalf("claim=%v err=%v", old, err)
	}
	if _, err := s.RecoverExpired(ctx, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	newClaims, err := s.ClaimReady(ctx, "pg-worker-b", nil, 1, time.Second, now.Add(3*time.Second))
	if err != nil || len(newClaims) != 1 {
		t.Fatalf("reclaim=%v err=%v", newClaims, err)
	}
	if err := s.Complete(ctx, old[0], nil, now.Add(3*time.Second)); !errors.Is(err, workflow.ErrStaleLease) {
		t.Fatalf("stale completion=%v", err)
	}
	if err := s.Complete(ctx, newClaims[0], []byte(`{"ok":true}`), now.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	run, err = s.GetExecution(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != workflow.WorkflowSucceeded {
		t.Fatalf("state=%s", run.State)
	}
	events, err := s.Events(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) < 4 {
		t.Fatalf("events=%d", len(events))
	}
}

func TestPostgresConcurrentIdempotencyAndDefinitionImmutability(t *testing.T) {
	dsn := os.Getenv("PROJECT006_DATABASE_URL")
	if dsn == "" {
		t.Skip("PROJECT006_DATABASE_URL is not configured; PostgreSQL integration is environment-dependent")
	}
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	s, err := NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `TRUNCATE execution_events,execution_attempts,task_instances,workflow_instances,workflow_definitions,worker_registrations CASCADE`); err != nil {
		t.Fatal(err)
	}
	def := workflow.WorkflowDefinition{Name: "idempotency-" + now.Format("150405.000000"), Version: "1", Tasks: []workflow.TaskSpec{{ID: "a", Handler: "echo"}}}
	changed := workflow.WorkflowDefinition{Name: def.Name, Version: def.Version, Tasks: []workflow.TaskSpec{{ID: "a", Handler: "different"}}}
	if err := s.RegisterDefinition(ctx, def); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterDefinition(ctx, changed); !errors.Is(err, workflow.ErrConflict) {
		t.Fatalf("changed definition err=%v", err)
	}
	const workers = 8
	results := make(chan *workflow.Execution, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			e, err := s.Submit(ctx, fmt.Sprintf("idempotent-%d", i), def, "same-key", now)
			if err != nil {
				errs <- err
				return
			}
			results <- e
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent submit err=%v", err)
	}
	var id string
	for e := range results {
		if id == "" {
			id = e.ID
		} else if e.ID != id {
			t.Fatalf("idempotent ids=%s,%s", id, e.ID)
		}
	}
	if id == "" {
		t.Fatal("no idempotent result")
	}
}
