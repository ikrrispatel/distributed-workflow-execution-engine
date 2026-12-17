package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func NewMemory() *MemoryStore {
	return &MemoryStore{definitions: map[string]workflow.WorkflowDefinition{}, executions: map[string]*workflow.Execution{}, events: map[string][]workflow.Event{}, workers: map[string]workflow.Worker{}, idempotency: map[string]string{}}
}

func (s *MemoryStore) Close() error             { return nil }
func definitionKey(name, version string) string { return name + "@" + version }

func (s *MemoryStore) RegisterDefinition(_ context.Context, definition workflow.WorkflowDefinition) error {
	if err := definition.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ensureDefinitionLocked(definition)
}

func (s *MemoryStore) Submit(_ context.Context, id string, definition workflow.WorkflowDefinition, idempotencyKey string, now time.Time) (*workflow.Execution, error) {
	if err := definition.Validate(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureDefinitionLocked(definition); err != nil {
		return nil, err
	}
	definition = s.definitions[definitionKey(definition.Name, definition.Version)]
	if idempotencyKey != "" {
		if existing := s.idempotency[idempotencyKey]; existing != "" {
			return cloneExecution(s.executions[existing]), nil
		}
	}
	if id == "" {
		id = newID()
	}
	if _, exists := s.executions[id]; exists {
		return nil, workflow.ErrConflict
	}
	e := &workflow.Execution{ID: id, Definition: definition, State: workflow.WorkflowRunning, Version: 1, IdempotencyKey: idempotencyKey, CreatedAt: now, UpdatedAt: now, Tasks: map[string]*workflow.TaskInstance{}}
	for _, spec := range definition.Tasks {
		e.Tasks[spec.ID] = workflow.NewTaskInstance(id, spec, now)
	}
	s.executions[id] = e
	s.events[id] = nil
	if idempotencyKey != "" {
		s.idempotency[idempotencyKey] = id
	}
	s.appendEventLocked(id, "workflow.created", "", workflow.EventPayload(map[string]any{"definition": definition.Name, "version": definition.Version}), now)
	for _, task := range e.Tasks {
		if len(task.DependsOn) == 0 {
			_ = workflow.Transition(task, workflow.TaskReady)
			s.appendEventLocked(id, workflow.EventTaskReady, task.ID, nil, now)
		}
	}
	return cloneExecution(e), nil
}

func (s *MemoryStore) GetExecution(_ context.Context, id string) (*workflow.Execution, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.executions[id]
	if e == nil {
		return nil, workflow.ErrNotFound
	}
	return cloneExecution(e), nil
}
func (s *MemoryStore) Events(_ context.Context, id string) ([]workflow.Event, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.executions[id] == nil {
		return nil, workflow.ErrNotFound
	}
	return append([]workflow.Event(nil), s.events[id]...), nil
}

func (s *MemoryStore) RegisterWorker(_ context.Context, worker workflow.Worker) error {
	if worker.ID == "" {
		return errors.New("worker id is required")
	}
	if worker.Concurrency < 1 {
		worker.Concurrency = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workers[worker.ID] = worker
	return nil
}

func (s *MemoryStore) ensureDefinitionLocked(definition workflow.WorkflowDefinition) error {
	key := definitionKey(definition.Name, definition.Version)
	if existing, ok := s.definitions[key]; ok {
		oldBytes, _ := json.Marshal(existing)
		newBytes, _ := json.Marshal(definition)
		if !bytes.Equal(oldBytes, newBytes) {
			return workflow.ErrConflict
		}
		return nil
	}
	s.definitions[key] = definition
	return nil
}
func (s *MemoryStore) Heartbeat(_ context.Context, id string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.workers[id]
	if !ok {
		return workflow.ErrNotFound
	}
	w.LastHeartbeat = now
	s.workers[id] = w
	return nil
}

type candidate struct {
	executionID, taskID string
	score               int64
}

func supports(have []string, needed []string) bool {
	set := map[string]bool{}
	for _, v := range have {
		set[v] = true
	}
	for _, v := range needed {
		if !set[v] {
			return false
		}
	}
	return true
}
func dependenciesSucceeded(e *workflow.Execution, t *workflow.TaskInstance) bool {
	for _, dep := range t.DependsOn {
		if e.Tasks[dep] == nil || e.Tasks[dep].State != workflow.TaskSucceeded {
			return false
		}
	}
	return true
}

func (s *MemoryStore) ClaimReady(_ context.Context, workerID string, capabilities []string, limit int, leaseDuration time.Duration, now time.Time) ([]workflow.Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit < 1 {
		return nil, nil
	}
	worker, ok := s.workers[workerID]
	if !ok {
		return nil, workflow.ErrNotFound
	}
	if !sameCapabilities(capabilities, worker.Capabilities) {
		return nil, workflow.ErrWorkerMismatch
	}
	active := 0
	for _, e := range s.executions {
		for _, t := range e.Tasks {
			if t.Lease != nil && t.Lease.WorkerID == workerID && !t.State.Terminal() {
				active++
			}
		}
	}
	if available := worker.Concurrency - active; limit > available {
		limit = available
	}
	if limit < 1 {
		return nil, nil
	}
	candidates := []candidate{}
	for id, e := range s.executions {
		if e.State.Terminal() {
			continue
		}
		e.UpdatedAt = now
		for taskID, t := range e.Tasks {
			if (t.State != workflow.TaskReady && t.State != workflow.TaskRetryScheduled) || t.NextRunAt.After(now) || !dependenciesSucceeded(e, t) || !supports(capabilities, t.Capabilities) {
				continue
			}
			candidates = append(candidates, candidate{id, taskID, workflow.EffectiveScore(t, now)})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		if candidates[i].executionID != candidates[j].executionID {
			return candidates[i].executionID < candidates[j].executionID
		}
		return candidates[i].taskID < candidates[j].taskID
	})
	claims := make([]workflow.Claim, 0, limit)
	for _, c := range candidates {
		if len(claims) == limit {
			break
		}
		e := s.executions[c.executionID]
		t := e.Tasks[c.taskID]
		if t.Lease != nil {
			continue
		}
		if t.State == workflow.TaskRetryScheduled {
			if err := workflow.Transition(t, workflow.TaskReady); err != nil {
				continue
			}
		}
		if err := workflow.Transition(t, workflow.TaskClaimed); err != nil {
			continue
		}
		t.Attempt++
		if t.Attempt < 1 {
			t.Attempt = 1
		}
		t.FencingToken++
		token := t.FencingToken
		attemptID := newID()
		t.Lease = &workflow.Lease{WorkerID: workerID, AttemptID: attemptID, FencingToken: token, ExpiresAt: now.Add(leaseDuration)}
		worker.Active++
		e.Version++
		e.UpdatedAt = now
		s.appendEventLocked(e.ID, workflow.EventTaskClaimed, t.ID, workflow.EventPayload(t.Lease), now)
		claims = append(claims, workflow.Claim{ExecutionID: e.ID, Task: *cloneTask(t), Attempt: workflow.Attempt{ID: attemptID, TaskID: t.ID, WorkflowID: e.ID, WorkerID: workerID, FencingToken: token, Number: t.Attempt, StartedAt: now, State: workflow.TaskRunning}})
	}
	s.workers[workerID] = worker
	return claims, nil
}

func validLease(t *workflow.TaskInstance, c workflow.Claim) bool {
	return t.Lease != nil && t.Lease.WorkerID == c.Attempt.WorkerID && t.Lease.AttemptID == c.Attempt.ID && t.Lease.FencingToken == c.Attempt.FencingToken
}
func (s *MemoryStore) RenewLease(_ context.Context, c workflow.Claim, now time.Time, duration time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.executions[c.ExecutionID]
	if e == nil {
		return workflow.ErrNotFound
	}
	t := e.Tasks[c.Task.ID]
	if t == nil {
		return workflow.ErrNotFound
	}
	if !validLease(t, c) {
		return workflow.ErrStaleLease
	}
	_ = workflow.MarkRunning(t)
	t.Lease.ExpiresAt = now.Add(duration)
	e.Version++
	e.UpdatedAt = now
	s.appendEventLocked(e.ID, workflow.EventLeaseRenewed, t.ID, workflow.EventPayload(t.Lease), now)
	return nil
}

func (s *MemoryStore) Complete(_ context.Context, c workflow.Claim, output []byte, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.executions[c.ExecutionID]
	if e == nil {
		return workflow.ErrNotFound
	}
	t := e.Tasks[c.Task.ID]
	if t == nil {
		return workflow.ErrNotFound
	}
	if t.State == workflow.TaskSucceeded {
		return nil
	}
	if !validLease(t, c) {
		return workflow.ErrStaleLease
	}
	if err := workflow.Transition(t, workflow.TaskSucceeded); err != nil {
		return err
	}
	t.Output = append([]byte(nil), output...)
	t.Lease = nil
	s.decrementWorkerActiveLocked(c.Attempt.WorkerID)
	t.LastError = ""
	e.Version++
	e.UpdatedAt = now
	s.appendEventLocked(e.ID, workflow.EventTaskSucceeded, t.ID, workflow.EventPayload(map[string]any{"attempt": c.Attempt.ID}), now)
	s.markReadyLocked(e, now)
	s.updateWorkflowStateLocked(e, now)
	return nil
}

func (s *MemoryStore) Fail(_ context.Context, c workflow.Claim, reason string, retryable bool, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.executions[c.ExecutionID]
	if e == nil {
		return workflow.ErrNotFound
	}
	t := e.Tasks[c.Task.ID]
	if t == nil {
		return workflow.ErrNotFound
	}
	if !validLease(t, c) {
		return workflow.ErrStaleLease
	}
	t.Lease = nil
	s.decrementWorkerActiveLocked(c.Attempt.WorkerID)
	t.LastError = reason
	e.Version++
	e.UpdatedAt = now
	if retryable && t.Attempt < t.Retry.Normalized().MaxAttempts {
		if err := workflow.Transition(t, workflow.TaskRetryScheduled); err != nil {
			return err
		}
		t.NextRunAt = now.Add(t.Retry.Delay(t.Attempt))
		s.appendEventLocked(e.ID, workflow.EventRetryScheduled, t.ID, workflow.EventPayload(map[string]any{"attempt": t.Attempt, "next_run_at": t.NextRunAt, "error": reason}), now)
		return nil
	}
	if err := workflow.Transition(t, workflow.TaskDeadLettered); err != nil {
		return err
	}
	s.appendEventLocked(e.ID, workflow.EventTaskFailed, t.ID, workflow.EventPayload(map[string]any{"attempt": t.Attempt, "error": reason}), now)
	s.updateWorkflowStateLocked(e, now)
	return nil
}

func (s *MemoryStore) Cancel(_ context.Context, id string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.executions[id]
	if e == nil {
		return workflow.ErrNotFound
	}
	if e.State.Terminal() {
		return nil
	}
	for _, t := range e.Tasks {
		if !t.State.Terminal() {
			if t.Lease != nil {
				s.decrementWorkerActiveLocked(t.Lease.WorkerID)
			}
			_ = workflow.Transition(t, workflow.TaskCancelled)
			t.Lease = nil
		}
	}
	e.State = workflow.WorkflowCancelled
	e.Version++
	e.UpdatedAt = now
	s.appendEventLocked(id, workflow.EventWorkflowCancelled, "", nil, now)
	return nil
}

func (s *MemoryStore) RecoverExpired(_ context.Context, now time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	recovered := 0
	for _, e := range s.executions {
		for _, t := range e.Tasks {
			if t.Lease == nil || t.Lease.ExpiresAt.After(now) || t.State.Terminal() {
				continue
			}
			workerID := t.Lease.WorkerID
			t.Lease = nil
			if t.Attempt >= t.Retry.Normalized().MaxAttempts {
				if err := workflow.Transition(t, workflow.TaskDeadLettered); err != nil {
					return recovered, err
				}
				s.appendEventLocked(e.ID, workflow.EventTaskFailed, t.ID, workflow.EventPayload(map[string]any{"error": "lease expired; retry budget exhausted"}), now)
			} else {
				if err := workflow.Transition(t, workflow.TaskRetryScheduled); err != nil {
					return recovered, err
				}
				t.NextRunAt = now.Add(t.Retry.Delay(t.Attempt))
				s.appendEventLocked(e.ID, workflow.EventTaskRecovered, t.ID, workflow.EventPayload(map[string]any{"next_run_at": t.NextRunAt}), now)
			}
			s.decrementWorkerActiveLocked(workerID)
			e.Version++
			e.UpdatedAt = now
			recovered++
		}
		s.updateWorkflowStateLocked(e, now)
	}
	return recovered, nil
}

func (s *MemoryStore) decrementWorkerActiveLocked(workerID string) {
	worker, ok := s.workers[workerID]
	if !ok || worker.Active == 0 {
		return
	}
	worker.Active--
	s.workers[workerID] = worker
}

func sameCapabilities(left, right []string) bool {
	set := func(values []string) map[string]struct{} {
		out := make(map[string]struct{}, len(values))
		for _, value := range values {
			out[value] = struct{}{}
		}
		return out
	}
	a, b := set(left), set(right)
	if len(a) != len(b) {
		return false
	}
	for value := range a {
		if _, ok := b[value]; !ok {
			return false
		}
	}
	return true
}

func (s *MemoryStore) markReadyLocked(e *workflow.Execution, now time.Time) {
	for _, t := range e.Tasks {
		if t.State == workflow.TaskPending && dependenciesSucceeded(e, t) {
			_ = workflow.Transition(t, workflow.TaskReady)
			t.NextRunAt = now
			s.appendEventLocked(e.ID, workflow.EventTaskReady, t.ID, nil, now)
		}
	}
}
func (s *MemoryStore) updateWorkflowStateLocked(e *workflow.Execution, now time.Time) {
	all := true
	failed := false
	for _, t := range e.Tasks {
		if t.State != workflow.TaskSucceeded {
			all = false
		}
		if t.State == workflow.TaskFailed || t.State == workflow.TaskDeadLettered || t.State == workflow.TaskTimedOut {
			failed = true
		}
	}
	if all {
		e.State = workflow.WorkflowSucceeded
		s.appendEventLocked(e.ID, workflow.EventWorkflowCompleted, "", nil, now)
	} else if failed {
		e.State = workflow.WorkflowDeadLettered
	}
}
func (s *MemoryStore) appendEventLocked(workflowID, typ, taskID string, payload []byte, at time.Time) {
	s.sequence++
	s.events[workflowID] = append(s.events[workflowID], workflow.Event{Sequence: s.sequence, WorkflowID: workflowID, TaskID: taskID, Type: typ, Payload: append([]byte(nil), payload...), At: at})
}

func newID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return time.Now().UTC().Format("20060102150405.000000000")
	}
	return hex.EncodeToString(b)
}
func cloneExecution(in *workflow.Execution) *workflow.Execution {
	if in == nil {
		return nil
	}
	out := *in
	out.Tasks = map[string]*workflow.TaskInstance{}
	for id, task := range in.Tasks {
		out.Tasks[id] = cloneTask(task)
	}
	return &out
}
func cloneTask(in *workflow.TaskInstance) *workflow.TaskInstance {
	if in == nil {
		return nil
	}
	out := *in
	out.DependsOn = append([]string(nil), in.DependsOn...)
	out.Capabilities = append([]string(nil), in.Capabilities...)
	out.Input = append([]byte(nil), in.Input...)
	out.Output = append([]byte(nil), in.Output...)
	if in.Lease != nil {
		lease := *in.Lease
		out.Lease = &lease
	}
	return &out
}
