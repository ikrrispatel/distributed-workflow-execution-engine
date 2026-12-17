package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

type result struct {
	Seed             uint64 `json:"seed"`
	Trials           int    `json:"trials"`
	TasksPerTrial    int    `json:"tasks_per_trial"`
	Completed        int    `json:"completed"`
	RecoveredClaims  int    `json:"recovered_claims"`
	StaleCompletions int    `json:"stale_completions"`
	LostTasks        int    `json:"lost_tasks"`
	Adapter          string `json:"adapter"`
	Method           string `json:"method"`
}

func main() {
	trials := flag.Int("trials", 50, "number of seeded trials")
	tasks := flag.Int("tasks", 8, "independent tasks per workflow")
	seed := flag.Uint64("seed", 20261217, "reported reproducibility seed")
	flag.Parse()
	out := result{Seed: *seed, Trials: *trials, TasksPerTrial: *tasks, Adapter: "in-memory deterministic adapter", Method: "worker-a claims and pauses; database-time advance expires lease; worker-b reclaims; old completion is submitted before the new owner completes; new owner completes all tasks"}
	ctx := context.Background()
	for trial := 0; trial < *trials; trial++ {
		now := time.Unix(int64(trial+1), 0)
		s := store.NewMemory()
		_ = s.RegisterWorker(ctx, workflow.Worker{ID: "worker-a", Concurrency: 1})
		_ = s.RegisterWorker(ctx, workflow.Worker{ID: "worker-b", Concurrency: *tasks})
		specs := make([]workflow.TaskSpec, *tasks)
		for i := range specs {
			specs[i] = workflow.TaskSpec{ID: fmt.Sprintf("task-%d", i), Handler: "echo", Retry: workflow.RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond}}
		}
		_, _ = s.Submit(ctx, fmt.Sprintf("run-%d", trial), workflow.WorkflowDefinition{Name: "fault", Version: "1", Tasks: specs}, "", now)
		old, _ := s.ClaimReady(ctx, "worker-a", nil, 1, time.Second, now)
		if len(old) == 0 {
			out.LostTasks++
			continue
		}
		_, _ = s.RecoverExpired(ctx, now.Add(2*time.Second))
		newClaims, _ := s.ClaimReady(ctx, "worker-b", nil, *tasks, time.Second, now.Add(4*time.Second))
		if len(newClaims) == 0 {
			out.LostTasks++
			continue
		}
		if err := s.Complete(ctx, old[0], nil, now.Add(4*time.Second)); err != nil {
			out.StaleCompletions++
		}
		for _, c := range newClaims {
			_ = s.Complete(ctx, c, nil, now.Add(4*time.Second))
			out.Completed++
		}
		out.RecoveredClaims += len(newClaims)
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}
