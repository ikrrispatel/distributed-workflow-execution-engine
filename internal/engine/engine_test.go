package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func TestWorkerExecutesRegisteredHandlers(t *testing.T) {
	s := store.NewMemory()
	e := New(s)
	var count atomic.Int64
	if err := e.Register("ok", func(_ context.Context, t workflow.TaskInstance) ([]byte, error) {
		count.Add(1)
		return []byte(`ok`), nil
	}); err != nil {
		t.Fatal(err)
	}
	def := workflow.WorkflowDefinition{Name: "one", Version: "1", Tasks: []workflow.TaskSpec{{ID: "task", Handler: "ok"}}}
	if _, err := e.Submit(context.Background(), "run", def, "", time.Now()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() { _ = e.RunWorker(ctx, WorkerConfig{ID: "w", Concurrency: 1, PollInterval: time.Millisecond}) }()
	for ctx.Err() == nil {
		run, _ := s.GetExecution(ctx, "run")
		if run != nil && run.State == workflow.WorkflowSucceeded {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if count.Load() != 1 {
		t.Fatalf("count=%d", count.Load())
	}
}
