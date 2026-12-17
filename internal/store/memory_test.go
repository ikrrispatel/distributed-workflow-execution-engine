package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func definition() workflow.WorkflowDefinition {
	return workflow.WorkflowDefinition{Name: "pipeline", Version: "1", Tasks: []workflow.TaskSpec{{ID: "extract", Handler: "extract", Retry: workflow.RetryPolicy{MaxAttempts: 2}}, {ID: "load", Handler: "load", DependsOn: []string{"extract"}}}}
}

func TestMemoryStoreClaimCompletionAndFanIn(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(10, 0)
	s := NewMemory()
	if err := s.RegisterWorker(ctx, workflow.Worker{ID: "w1", Capabilities: []string{"cpu"}, Concurrency: 2}); err != nil {
		t.Fatal(err)
	}
	def := definition()
	e, err := s.Submit(ctx, "run-1", def, "request-1", now)
	if err != nil {
		t.Fatal(err)
	}
	if e.Tasks["extract"].State != workflow.TaskReady {
		t.Fatalf("root=%s", e.Tasks["extract"].State)
	}
	claims, err := s.ClaimReady(ctx, "w1", []string{"cpu"}, 1, time.Second, now)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims=%v err=%v", claims, err)
	}
	if err := s.Complete(ctx, claims[0], []byte(`{"ok":true}`), now); err != nil {
		t.Fatal(err)
	}
	e, _ = s.GetExecution(ctx, "run-1")
	if e.Tasks["load"].State != workflow.TaskReady {
		t.Fatalf("dependent=%s", e.Tasks["load"].State)
	}
	if err := s.Complete(ctx, claims[0], nil, now); err != nil {
		t.Fatal(err)
	}
}

func TestExpiredLeaseRejectsStaleCompletionAndRecovers(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(10, 0)
	s := NewMemory()
	_ = s.RegisterWorker(ctx, workflow.Worker{ID: "w1", Concurrency: 1})
	_ = s.RegisterWorker(ctx, workflow.Worker{ID: "w2", Concurrency: 1})
	_, _ = s.Submit(ctx, "run-1", definition(), "", now)
	claims, _ := s.ClaimReady(ctx, "w1", nil, 1, time.Second, now)
	if len(claims) != 1 {
		t.Fatal("missing claim")
	}
	if count, _ := s.RecoverExpired(ctx, now.Add(2*time.Second)); count != 1 {
		t.Fatalf("recovered=%d", count)
	}
	if err := s.Complete(ctx, claims[0], nil, now.Add(2*time.Second)); !errors.Is(err, workflow.ErrStaleLease) {
		t.Fatalf("stale completion err=%v", err)
	}
	claims2, _ := s.ClaimReady(ctx, "w2", nil, 1, time.Second, now.Add(3*time.Second))
	if len(claims2) != 1 || claims2[0].Attempt.FencingToken <= claims[0].Attempt.FencingToken {
		t.Fatalf("reassigned=%v", claims2)
	}
}

func TestIdempotentSubmit(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	now := time.Unix(0, 0)
	a, err := s.Submit(ctx, "a", definition(), "same", now)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Submit(ctx, "b", definition(), "same", now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if a.ID != b.ID {
		t.Fatalf("ids %s/%s", a.ID, b.ID)
	}
}

func TestConcurrentClaimHasSingleOwner(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(0, 0)
	s := NewMemory()
	_ = s.RegisterWorker(ctx, workflow.Worker{ID: "a", Concurrency: 1})
	_ = s.RegisterWorker(ctx, workflow.Worker{ID: "b", Concurrency: 1})
	def := workflow.WorkflowDefinition{Name: "one", Version: "1", Tasks: []workflow.TaskSpec{{ID: "only", Handler: "echo"}}}
	_, _ = s.Submit(ctx, "run", def, "", now)
	var wg sync.WaitGroup
	results := make(chan []workflow.Claim, 2)
	for _, id := range []string{"a", "b"} {
		wg.Add(1)
		go func(worker string) {
			defer wg.Done()
			claims, _ := s.ClaimReady(ctx, worker, nil, 1, time.Second, now)
			results <- claims
		}(id)
	}
	wg.Wait()
	close(results)
	total := 0
	for claims := range results {
		total += len(claims)
	}
	if total != 1 {
		t.Fatalf("claimed by %d workers", total)
	}
}

func TestDefinitionVersionIsImmutable(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	def := definition()
	if err := s.RegisterDefinition(ctx, def); err != nil {
		t.Fatal(err)
	}
	changed := workflow.WorkflowDefinition{Name: def.Name, Version: def.Version, Tasks: append([]workflow.TaskSpec(nil), def.Tasks...)}
	changed.Tasks[0].Handler = "different"
	if err := s.RegisterDefinition(ctx, changed); !errors.Is(err, workflow.ErrConflict) {
		t.Fatalf("changed definition err=%v", err)
	}
	if _, err := s.Submit(ctx, "immutable", changed, "", time.Unix(0, 0)); !errors.Is(err, workflow.ErrConflict) {
		t.Fatalf("changed submit err=%v", err)
	}
}

func TestWorkerMetadataAndConcurrencyAreAuthoritative(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(0, 0)
	s := NewMemory()
	if err := s.RegisterWorker(ctx, workflow.Worker{ID: "worker", Capabilities: []string{"cpu"}, Concurrency: 1}); err != nil {
		t.Fatal(err)
	}
	def := workflow.WorkflowDefinition{Name: "capacity", Version: "1", Tasks: []workflow.TaskSpec{{ID: "a", Handler: "echo"}, {ID: "b", Handler: "echo"}}}
	if _, err := s.Submit(ctx, "capacity-run", def, "", now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimReady(ctx, "worker", []string{"gpu"}, 1, time.Second, now); !errors.Is(err, workflow.ErrWorkerMismatch) {
		t.Fatalf("wrong capabilities err=%v", err)
	}
	claims, err := s.ClaimReady(ctx, "worker", []string{"cpu"}, 10, time.Second, now)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims=%d err=%v", len(claims), err)
	}
	if more, err := s.ClaimReady(ctx, "worker", []string{"cpu"}, 10, time.Second, now); err != nil || len(more) != 0 {
		t.Fatalf("over-capacity claims=%d err=%v", len(more), err)
	}
	if err := s.Complete(ctx, claims[0], nil, now); err != nil {
		t.Fatal(err)
	}
	if more, err := s.ClaimReady(ctx, "worker", []string{"cpu"}, 10, time.Second, now); err != nil || len(more) != 1 {
		t.Fatalf("post-completion claims=%d err=%v", len(more), err)
	}
}

func TestExpiredLeaseExhaustionDeadLettersTask(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(0, 0)
	s := NewMemory()
	if err := s.RegisterWorker(ctx, workflow.Worker{ID: "worker", Concurrency: 1}); err != nil {
		t.Fatal(err)
	}
	def := workflow.WorkflowDefinition{Name: "exhausted", Version: "1", Tasks: []workflow.TaskSpec{{ID: "a", Handler: "echo", Retry: workflow.RetryPolicy{MaxAttempts: 1}}}}
	if _, err := s.Submit(ctx, "exhausted-run", def, "", now); err != nil {
		t.Fatal(err)
	}
	claims, err := s.ClaimReady(ctx, "worker", nil, 1, time.Second, now)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims=%d err=%v", len(claims), err)
	}
	if recovered, err := s.RecoverExpired(ctx, now.Add(2*time.Second)); recovered != 1 || err != nil {
		t.Fatalf("recovered=%d err=%v", recovered, err)
	}
	e, err := s.GetExecution(ctx, "exhausted-run")
	if err != nil {
		t.Fatal(err)
	}
	if e.Tasks["a"].State != workflow.TaskDeadLettered || e.State != workflow.WorkflowDeadLettered {
		t.Fatalf("task=%s workflow=%s", e.Tasks["a"].State, e.State)
	}
}
