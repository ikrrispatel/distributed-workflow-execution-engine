package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

type State string

const (
	WorkflowPending      State = "pending"
	WorkflowRunning      State = "running"
	WorkflowSucceeded    State = "succeeded"
	WorkflowFailed       State = "failed"
	WorkflowCancelled    State = "cancelled"
	WorkflowDeadLettered State = "dead_lettered"

	TaskPending        State = "pending"
	TaskReady          State = "ready"
	TaskClaimed        State = "claimed"
	TaskRunning        State = "running"
	TaskSucceeded      State = "succeeded"
	TaskFailed         State = "failed"
	TaskRetryScheduled State = "retry_scheduled"
	TaskCancelled      State = "cancelled"
	TaskTimedOut       State = "timed_out"
	TaskDeadLettered   State = "dead_lettered"
)

func (s State) Terminal() bool {
	return s == WorkflowSucceeded || s == WorkflowFailed || s == WorkflowCancelled || s == WorkflowDeadLettered ||
		s == TaskSucceeded || s == TaskFailed || s == TaskCancelled || s == TaskTimedOut || s == TaskDeadLettered
}

type RetryPolicy struct {
	MaxAttempts    int           `json:"max_attempts"`
	InitialBackoff time.Duration `json:"initial_backoff"`
	MaxBackoff     time.Duration `json:"max_backoff"`
	JitterFraction float64       `json:"jitter_fraction"`
}

func (p RetryPolicy) Normalized() RetryPolicy {
	if p.MaxAttempts < 1 {
		p.MaxAttempts = 1
	}
	if p.InitialBackoff <= 0 {
		p.InitialBackoff = 100 * time.Millisecond
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = 30 * time.Second
	}
	if p.JitterFraction < 0 {
		p.JitterFraction = 0
	}
	if p.JitterFraction > 1 {
		p.JitterFraction = 1
	}
	return p
}

func (p RetryPolicy) Delay(attempt int) time.Duration {
	p = p.Normalized()
	if attempt < 1 {
		attempt = 1
	}
	d := p.InitialBackoff
	for i := 1; i < attempt && d < p.MaxBackoff; i++ {
		if d > p.MaxBackoff/2 {
			d = p.MaxBackoff
		} else {
			d *= 2
		}
	}
	if d > p.MaxBackoff {
		d = p.MaxBackoff
	}
	// A deterministic per-attempt jitter keeps tests reproducible. Production callers
	// can supply a randomized scheduling clock at the boundary if desired.
	if p.JitterFraction > 0 {
		factor := 1 + p.JitterFraction*(float64((attempt*1103515245+12345)%1000)/1000-0.5)
		d = time.Duration(float64(d) * factor)
	}
	return d
}

type TaskSpec struct {
	ID           string          `json:"id"`
	Handler      string          `json:"handler"`
	DependsOn    []string        `json:"depends_on,omitempty"`
	Capabilities []string        `json:"capabilities,omitempty"`
	Priority     int             `json:"priority,omitempty"`
	Deadline     *time.Time      `json:"deadline,omitempty"`
	Timeout      time.Duration   `json:"timeout,omitempty"`
	Retry        RetryPolicy     `json:"retry,omitempty"`
	Input        json.RawMessage `json:"input,omitempty"`
}

type WorkflowDefinition struct {
	Name    string     `json:"name"`
	Version string     `json:"version"`
	Tasks   []TaskSpec `json:"tasks"`
}

func (d WorkflowDefinition) Validate() error { _, err := TopologicalOrder(d.Tasks); return err }

type TaskInstance struct {
	WorkflowID   string          `json:"workflow_id"`
	ID           string          `json:"id"`
	Handler      string          `json:"handler"`
	DependsOn    []string        `json:"depends_on,omitempty"`
	Capabilities []string        `json:"capabilities,omitempty"`
	Priority     int             `json:"priority,omitempty"`
	Deadline     *time.Time      `json:"deadline,omitempty"`
	Timeout      time.Duration   `json:"timeout,omitempty"`
	Retry        RetryPolicy     `json:"retry"`
	Input        json.RawMessage `json:"input,omitempty"`
	Output       json.RawMessage `json:"output,omitempty"`
	State        State           `json:"state"`
	StateVersion int64           `json:"state_version"`
	Attempt      int             `json:"attempt"`
	NextRunAt    time.Time       `json:"next_run_at"`
	LastError    string          `json:"last_error,omitempty"`
	Lease        *Lease          `json:"lease,omitempty"`
	FencingToken uint64          `json:"fencing_token"`
}

type Lease struct {
	WorkerID     string    `json:"worker_id"`
	AttemptID    string    `json:"attempt_id"`
	FencingToken uint64    `json:"fencing_token"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type Attempt struct {
	ID           string     `json:"id"`
	TaskID       string     `json:"task_id"`
	WorkflowID   string     `json:"workflow_id"`
	WorkerID     string     `json:"worker_id"`
	FencingToken uint64     `json:"fencing_token"`
	Number       int        `json:"number"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	State        State      `json:"state"`
	Error        string     `json:"error,omitempty"`
}

type Execution struct {
	ID             string                   `json:"id"`
	Definition     WorkflowDefinition       `json:"definition"`
	State          State                    `json:"state"`
	Version        int64                    `json:"version"`
	IdempotencyKey string                   `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time                `json:"created_at"`
	UpdatedAt      time.Time                `json:"updated_at"`
	Tasks          map[string]*TaskInstance `json:"tasks"`
}

type Event struct {
	Sequence   int64           `json:"sequence"`
	WorkflowID string          `json:"workflow_id"`
	TaskID     string          `json:"task_id,omitempty"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	At         time.Time       `json:"at"`
}

type Claim struct {
	ExecutionID string
	Task        TaskInstance
	Attempt     Attempt
}

type Worker struct {
	ID            string    `json:"id"`
	Capabilities  []string  `json:"capabilities,omitempty"`
	Concurrency   int       `json:"concurrency"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	Active        int       `json:"active"`
}

var (
	ErrNotFound          = errors.New("workflow: not found")
	ErrConflict          = errors.New("workflow: concurrent state conflict")
	ErrStaleLease        = errors.New("workflow: stale or invalid lease")
	ErrDuplicate         = errors.New("workflow: duplicate idempotency key")
	ErrInvalidTransition = errors.New("workflow: invalid state transition")
	ErrRetryExhausted    = errors.New("workflow: retry budget exhausted")
	ErrWorkerMismatch    = errors.New("workflow: worker metadata mismatch")
)

func NewTaskInstance(workflowID string, spec TaskSpec, now time.Time) *TaskInstance {
	return &TaskInstance{WorkflowID: workflowID, ID: spec.ID, Handler: spec.Handler, DependsOn: append([]string(nil), spec.DependsOn...), Capabilities: append([]string(nil), spec.Capabilities...), Priority: spec.Priority, Deadline: spec.Deadline, Timeout: spec.Timeout, Retry: spec.Retry.Normalized(), Input: append(json.RawMessage(nil), spec.Input...), State: TaskPending, StateVersion: 1, NextRunAt: now}
}

func (e *Execution) SortedTaskIDs() []string {
	ids := make([]string, 0, len(e.Tasks))
	for id := range e.Tasks {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func ValidateTransition(from, to State) bool {
	allowed := map[State]map[State]bool{
		TaskPending:        {TaskReady: true, TaskCancelled: true},
		TaskReady:          {TaskClaimed: true, TaskCancelled: true},
		TaskClaimed:        {TaskRunning: true, TaskSucceeded: true, TaskReady: true, TaskRetryScheduled: true, TaskFailed: true, TaskCancelled: true, TaskTimedOut: true, TaskDeadLettered: true},
		TaskRunning:        {TaskSucceeded: true, TaskReady: true, TaskRetryScheduled: true, TaskFailed: true, TaskCancelled: true, TaskTimedOut: true, TaskDeadLettered: true},
		TaskRetryScheduled: {TaskReady: true, TaskCancelled: true, TaskDeadLettered: true},
		TaskFailed:         {TaskReady: true, TaskCancelled: true},
	}
	return allowed[from][to]
}

func transition(t *TaskInstance, to State) error {
	if t.State == to {
		return nil
	}
	if !ValidateTransition(t.State, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, t.State, to)
	}
	t.State = to
	t.StateVersion++
	return nil
}

func Transition(t *TaskInstance, to State) error { return transition(t, to) }
