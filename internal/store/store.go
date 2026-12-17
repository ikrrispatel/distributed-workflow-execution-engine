package store

import (
	"context"
	"sync"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

type Store interface {
	Close() error
	RegisterDefinition(context.Context, workflow.WorkflowDefinition) error
	Submit(context.Context, string, workflow.WorkflowDefinition, string, time.Time) (*workflow.Execution, error)
	GetExecution(context.Context, string) (*workflow.Execution, error)
	Events(context.Context, string) ([]workflow.Event, error)
	RegisterWorker(context.Context, workflow.Worker) error
	Heartbeat(context.Context, string, time.Time) error
	ClaimReady(context.Context, string, []string, int, time.Duration, time.Time) ([]workflow.Claim, error)
	RenewLease(context.Context, workflow.Claim, time.Time, time.Duration) error
	Complete(context.Context, workflow.Claim, []byte, time.Time) error
	Fail(context.Context, workflow.Claim, string, bool, time.Time) error
	Cancel(context.Context, string, time.Time) error
	RecoverExpired(context.Context, time.Time) (int, error)
}

type MemoryStore struct {
	mu          sync.RWMutex
	definitions map[string]workflow.WorkflowDefinition
	executions  map[string]*workflow.Execution
	events      map[string][]workflow.Event
	workers     map[string]workflow.Worker
	idempotency map[string]string
	sequence    int64
}
