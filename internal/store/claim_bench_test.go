package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func BenchmarkMemoryClaimReady(b *testing.B) {
	ctx := context.Background()
	now := time.Unix(0, 0)
	s := NewMemory()
	_ = s.RegisterWorker(ctx, workflow.Worker{ID: "worker", Concurrency: 64})
	tasks := make([]workflow.TaskSpec, 1000)
	for i := range tasks {
		tasks[i] = workflow.TaskSpec{ID: fmt.Sprintf("t-%04d", i), Handler: "noop"}
	}
	_, err := s.Submit(ctx, "run", workflow.WorkflowDefinition{Name: "bench", Version: "1", Tasks: tasks}, "", now)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := s.ClaimReady(ctx, "worker", nil, 1, time.Minute, now)
		if err != nil {
			b.Fatal(err)
		}
	}
}
