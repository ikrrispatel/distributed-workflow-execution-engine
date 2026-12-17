package store

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed schema.sql
var schemaFS embed.FS

type PostgresStore struct{ db *sql.DB }

func NewPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(8)
	db.SetConnMaxIdleTime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{db: db}, nil
}
func (s *PostgresStore) Close() error { return s.db.Close() }
func (s *PostgresStore) Migrate(ctx context.Context) error {
	b, err := schemaFS.ReadFile("schema.sql")
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, string(b))
	return err
}

func (s *PostgresStore) RegisterDefinition(ctx context.Context, d workflow.WorkflowDefinition) error {
	if err := d.Validate(); err != nil {
		return err
	}
	b, _ := json.Marshal(d)
	if _, err := s.db.ExecContext(ctx, `INSERT INTO workflow_definitions(name,version,definition) VALUES($1,$2,$3) ON CONFLICT(name,version) DO NOTHING`, d.Name, d.Version, b); err != nil {
		return err
	}
	var existing []byte
	if err := s.db.QueryRowContext(ctx, `SELECT definition FROM workflow_definitions WHERE name=$1 AND version=$2`, d.Name, d.Version).Scan(&existing); err != nil {
		return err
	}
	if !jsonEqual(existing, b) {
		return workflow.ErrConflict
	}
	return nil
}

func (s *PostgresStore) Submit(ctx context.Context, id string, d workflow.WorkflowDefinition, key string, now time.Time) (*workflow.Execution, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if id == "" {
		id = newID()
	}
	definitionBytes := mustJSON(d)
	_, err = tx.ExecContext(ctx, `INSERT INTO workflow_definitions(name,version,definition) VALUES($1,$2,$3) ON CONFLICT(name,version) DO NOTHING`, d.Name, d.Version, definitionBytes)
	if err != nil {
		return nil, err
	}
	var storedDefinition []byte
	if err = tx.QueryRowContext(ctx, `SELECT definition FROM workflow_definitions WHERE name=$1 AND version=$2`, d.Name, d.Version).Scan(&storedDefinition); err != nil {
		return nil, err
	}
	if !jsonEqual(storedDefinition, definitionBytes) {
		return nil, workflow.ErrConflict
	}
	var insertedID string
	err = tx.QueryRowContext(ctx, `INSERT INTO workflow_instances(id,definition_name,definition_version,state,idempotency_key,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$6) ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`, id, d.Name, d.Version, workflow.WorkflowRunning, nullable(key), now).Scan(&insertedID)
	if err == sql.ErrNoRows {
		if key == "" {
			return nil, workflow.ErrConflict
		}
		if err = tx.QueryRowContext(ctx, `SELECT id FROM workflow_instances WHERE idempotency_key=$1`, key).Scan(&insertedID); err != nil {
			return nil, err
		}
		return s.getExecutionTx(ctx, tx, insertedID)
	}
	if err != nil {
		return nil, err
	}
	id = insertedID
	for _, spec := range d.Tasks {
		t := workflow.NewTaskInstance(id, spec, now)
		_, err = tx.ExecContext(ctx, `INSERT INTO task_instances(workflow_id,task_id,handler,dependencies,capabilities,priority,deadline,timeout_ns,retry_policy,input,state,next_run_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, id, t.ID, t.Handler, stringListJSON(t.DependsOn), stringListJSON(t.Capabilities), t.Priority, t.Deadline, t.Timeout.Nanoseconds(), mustJSON(t.Retry), nullableJSON(t.Input), t.State, t.NextRunAt)
		if err != nil {
			return nil, err
		}
	}
	if err = appendEventTx(ctx, tx, id, "", workflow.EventWorkflowCreated, workflow.EventPayload(map[string]any{"definition": d.Name, "version": d.Version}), now); err != nil {
		return nil, err
	}
	for _, spec := range d.Tasks {
		if len(spec.DependsOn) == 0 {
			_, err = tx.ExecContext(ctx, `UPDATE task_instances SET state=$3,state_version=state_version+1 WHERE workflow_id=$1 AND task_id=$2`, id, spec.ID, workflow.TaskReady)
			if err != nil {
				return nil, err
			}
			if err = appendEventTx(ctx, tx, id, spec.ID, workflow.EventTaskReady, nil, now); err != nil {
				return nil, err
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return s.GetExecution(ctx, id)
}

func (s *PostgresStore) GetExecution(ctx context.Context, id string) (*workflow.Execution, error) {
	return s.getExecutionTx(ctx, s.db, id)
}

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (s *PostgresStore) getExecutionTx(ctx context.Context, q queryer, id string) (*workflow.Execution, error) {
	executionID := id
	var name, version, state, key string
	var stateVersion int64
	var created, updated time.Time
	err := q.QueryRowContext(ctx, `SELECT definition_name,definition_version,state,COALESCE(idempotency_key,''),state_version,created_at,updated_at FROM workflow_instances WHERE id=$1`, id).Scan(&name, &version, &state, &key, &stateVersion, &created, &updated)
	if err == sql.ErrNoRows {
		return nil, workflow.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var definitionBytes []byte
	if err = q.QueryRowContext(ctx, `SELECT definition FROM workflow_definitions WHERE name=$1 AND version=$2`, name, version).Scan(&definitionBytes); err != nil {
		return nil, err
	}
	var definition workflow.WorkflowDefinition
	if err = json.Unmarshal(definitionBytes, &definition); err != nil {
		return nil, err
	}
	e := &workflow.Execution{ID: id, Definition: definition, State: workflow.State(state), Version: stateVersion, IdempotencyKey: key, CreatedAt: created, UpdatedAt: updated, Tasks: map[string]*workflow.TaskInstance{}}
	rows, err := q.QueryContext(ctx, `SELECT task_id,handler,dependencies,capabilities,priority,deadline,timeout_ns,retry_policy,input,output,state,state_version,attempt,next_run_at,lease_owner,lease_attempt_id,lease_expires_at,fencing_token,last_error FROM task_instances WHERE workflow_id=$1 ORDER BY task_id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, handler, state, depsJSON, capsJSON, retryJSON string
		var deadline, leaseExpires sql.NullTime
		var input, output []byte
		var priority, timeoutNS, taskVersion, fencing int64
		var attempt int
		var next time.Time
		var owner, attemptID, lastErr sql.NullString
		if err = rows.Scan(&id, &handler, &depsJSON, &capsJSON, &priority, &deadline, &timeoutNS, &retryJSON, &input, &output, &state, &taskVersion, &attempt, &next, &owner, &attemptID, &leaseExpires, &fencing, &lastErr); err != nil {
			return nil, err
		}
		var deps, caps []string
		var retry workflow.RetryPolicy
		_ = json.Unmarshal([]byte(depsJSON), &deps)
		_ = json.Unmarshal([]byte(capsJSON), &caps)
		_ = json.Unmarshal([]byte(retryJSON), &retry)
		t := &workflow.TaskInstance{WorkflowID: executionID, ID: id, Handler: handler, DependsOn: deps, Capabilities: caps, Priority: int(priority), Timeout: time.Duration(timeoutNS), Retry: retry, Input: input, Output: output, State: workflow.State(state), StateVersion: taskVersion, Attempt: attempt, NextRunAt: next, LastError: lastErr.String, FencingToken: uint64(fencing)}
		if deadline.Valid {
			t.Deadline = &deadline.Time
		}
		if owner.Valid {
			t.Lease = &workflow.Lease{WorkerID: owner.String, AttemptID: attemptID.String, FencingToken: uint64(fencing)}
			if leaseExpires.Valid {
				t.Lease.ExpiresAt = leaseExpires.Time
			}
		}
		e.Tasks[t.ID] = t
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return e, nil
}

func (s *PostgresStore) Events(ctx context.Context, id string) ([]workflow.Event, error) {
	if _, err := s.GetExecution(ctx, id); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sequence,task_id,event_type,payload,created_at FROM execution_events WHERE workflow_id=$1 ORDER BY sequence`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []workflow.Event
	for rows.Next() {
		var e workflow.Event
		var task sql.NullString
		var payload []byte
		if err := rows.Scan(&e.Sequence, &task, &e.Type, &payload, &e.At); err != nil {
			return nil, err
		}
		e.WorkflowID = id
		e.TaskID = task.String
		e.Payload = payload
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *PostgresStore) RegisterWorker(ctx context.Context, w workflow.Worker) error {
	if w.ID == "" {
		return fmt.Errorf("worker id is required")
	}
	if w.Concurrency < 1 {
		w.Concurrency = 1
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO worker_registrations(worker_id,capabilities,concurrency,last_heartbeat,active) VALUES($1,$2,$3,$4,$5) ON CONFLICT(worker_id) DO UPDATE SET capabilities=EXCLUDED.capabilities,concurrency=EXCLUDED.concurrency,last_heartbeat=EXCLUDED.last_heartbeat`, w.ID, mustJSON(w.Capabilities), w.Concurrency, w.LastHeartbeat, w.Active)
	return err
}
func (s *PostgresStore) Heartbeat(ctx context.Context, id string, now time.Time) error {
	r, err := s.db.ExecContext(ctx, `UPDATE worker_registrations SET last_heartbeat=$2 WHERE worker_id=$1`, id, now)
	if err != nil {
		return err
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return workflow.ErrNotFound
	}
	return nil
}

func (s *PostgresStore) ClaimReady(ctx context.Context, workerID string, capabilities []string, limit int, leaseDuration time.Duration, now time.Time) ([]workflow.Claim, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var registeredJSON []byte
	var concurrency, active int
	if err = tx.QueryRowContext(ctx, `SELECT capabilities,concurrency,active FROM worker_registrations WHERE worker_id=$1 FOR UPDATE`, workerID).Scan(&registeredJSON, &concurrency, &active); err != nil {
		if err == sql.ErrNoRows {
			return nil, workflow.ErrNotFound
		}
		return nil, err
	}
	var registeredCapabilities []string
	if err = json.Unmarshal(registeredJSON, &registeredCapabilities); err != nil {
		return nil, err
	}
	if !sameCapabilities(capabilities, registeredCapabilities) {
		return nil, workflow.ErrWorkerMismatch
	}
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM task_instances WHERE lease_owner=$1 AND state IN ('claimed','running')`, workerID).Scan(&active); err != nil {
		return nil, err
	}
	if limit > concurrency-active {
		limit = concurrency - active
	}
	if limit < 1 {
		return nil, tx.Commit()
	}
	if leaseDuration <= 0 {
		leaseDuration = 15 * time.Second
	}
	rows, err := tx.QueryContext(ctx, `SELECT t.workflow_id,t.task_id,t.handler,t.dependencies,t.capabilities,t.priority,t.deadline,t.timeout_ns,t.retry_policy,t.input,t.state,t.state_version,t.attempt,t.next_run_at,t.last_error FROM task_instances t WHERE t.state IN ('ready','retry_scheduled') AND t.next_run_at <= $1 AND jsonb_typeof(t.dependencies) = 'array' AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.dependencies) d(id) JOIN task_instances dep ON dep.workflow_id=t.workflow_id AND dep.task_id=d.id WHERE dep.state <> 'succeeded') AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.capabilities) required(capability) WHERE NOT ($3::jsonb ? required.capability)) ORDER BY t.priority DESC,t.deadline NULLS LAST,GREATEST(0, EXTRACT(EPOCH FROM ($1 - t.next_run_at))) DESC,t.next_run_at,t.task_id FOR UPDATE SKIP LOCKED LIMIT $2`, now, limit, registeredJSON)
	if err != nil {
		return nil, err
	}
	type row struct {
		wid, tid, handler, depsJSON, capsJSON, retryJSON, state string
		deadline                                                sql.NullTime
		input                                                   []byte
		priority, attempt                                       int
		timeoutNS, stateVersion                                 int64
		next                                                    time.Time
		lastErr                                                 sql.NullString
	}
	var pending []row
	for rows.Next() {
		var r row
		if err = rows.Scan(&r.wid, &r.tid, &r.handler, &r.depsJSON, &r.capsJSON, &r.priority, &r.deadline, &r.timeoutNS, &r.retryJSON, &r.input, &r.state, &r.stateVersion, &r.attempt, &r.next, &r.lastErr); err != nil {
			rows.Close()
			return nil, err
		}
		pending = append(pending, r)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	var claims []workflow.Claim
	for _, r := range pending {
		var deps, caps []string
		var retry workflow.RetryPolicy
		_ = json.Unmarshal([]byte(r.depsJSON), &deps)
		_ = json.Unmarshal([]byte(r.retryJSON), &retry)
		_ = json.Unmarshal([]byte(r.capsJSON), &caps)
		if !supports(registeredCapabilities, caps) {
			continue
		}
		version := r.stateVersion
		if r.state == string(workflow.TaskRetryScheduled) {
			if _, err = tx.ExecContext(ctx, `UPDATE task_instances SET state='ready',state_version=state_version+1 WHERE workflow_id=$1 AND task_id=$2 AND state='retry_scheduled'`, r.wid, r.tid); err != nil {
				return nil, err
			}
			version++
			if err = appendEventTx(ctx, tx, r.wid, r.tid, workflow.EventTaskReady, nil, now); err != nil {
				return nil, err
			}
		}
		attemptID := newID()
		expires := now.Add(leaseDuration)
		var token int64
		err = tx.QueryRowContext(ctx, `UPDATE task_instances SET state='claimed',state_version=state_version+1,attempt=attempt+1,lease_owner=$3,lease_attempt_id=$4,lease_expires_at=$5,fencing_token=fencing_token+1 WHERE workflow_id=$1 AND task_id=$2 RETURNING fencing_token,attempt`, r.wid, r.tid, workerID, attemptID, expires).Scan(&token, &r.attempt)
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO execution_attempts(id,workflow_id,task_id,worker_id,fencing_token,attempt_number,started_at,state) VALUES($1,$2,$3,$4,$5,$6,$7,'running')`, attemptID, r.wid, r.tid, workerID, token, r.attempt, now); err != nil {
			return nil, err
		}
		if err = appendEventTx(ctx, tx, r.wid, r.tid, workflow.EventTaskClaimed, workflow.EventPayload(map[string]any{"worker_id": workerID, "attempt_id": attemptID, "fencing_token": token, "expires_at": expires}), now); err != nil {
			return nil, err
		}
		t := workflow.TaskInstance{WorkflowID: r.wid, ID: r.tid, Handler: r.handler, DependsOn: deps, Capabilities: caps, Priority: r.priority, Timeout: time.Duration(r.timeoutNS), Retry: retry, Input: r.input, State: workflow.TaskClaimed, StateVersion: version + 1, Attempt: r.attempt, NextRunAt: r.next, LastError: r.lastErr.String, FencingToken: uint64(token)}
		if r.deadline.Valid {
			t.Deadline = &r.deadline.Time
		}
		t.Lease = &workflow.Lease{WorkerID: workerID, AttemptID: attemptID, FencingToken: uint64(token), ExpiresAt: expires}
		claims = append(claims, workflow.Claim{ExecutionID: r.wid, Task: t, Attempt: workflow.Attempt{ID: attemptID, TaskID: r.tid, WorkflowID: r.wid, WorkerID: workerID, FencingToken: uint64(token), Number: r.attempt, StartedAt: now, State: workflow.TaskRunning}})
	}
	if _, err = tx.ExecContext(ctx, `UPDATE worker_registrations SET active=$2 WHERE worker_id=$1`, workerID, active+len(claims)); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return claims, nil
}

func (s *PostgresStore) RenewLease(ctx context.Context, c workflow.Claim, now time.Time, d time.Duration) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := tx.ExecContext(ctx, `UPDATE task_instances SET state='running',lease_expires_at=$6,state_version=state_version+1 WHERE workflow_id=$1 AND task_id=$2 AND lease_owner=$3 AND lease_attempt_id=$4 AND fencing_token=$5 AND state IN ('claimed','running')`, c.ExecutionID, c.Task.ID, c.Attempt.WorkerID, c.Attempt.ID, c.Attempt.FencingToken, now.Add(d))
	if err != nil {
		return err
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return workflow.ErrStaleLease
	}
	if err = appendEventTx(ctx, tx, c.ExecutionID, c.Task.ID, workflow.EventLeaseRenewed, workflow.EventPayload(map[string]any{"attempt_id": c.Attempt.ID, "fencing_token": c.Attempt.FencingToken, "expires_at": now.Add(d)}), now); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PostgresStore) Complete(ctx context.Context, c workflow.Claim, output []byte, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := tx.ExecContext(ctx, `UPDATE task_instances SET state='succeeded',state_version=state_version+1,output=$6,lease_owner=NULL,lease_attempt_id=NULL,lease_expires_at=NULL,last_error=NULL WHERE workflow_id=$1 AND task_id=$2 AND lease_owner=$3 AND lease_attempt_id=$4 AND fencing_token=$5 AND state IN ('claimed','running')`, c.ExecutionID, c.Task.ID, c.Attempt.WorkerID, c.Attempt.ID, c.Attempt.FencingToken, nullableJSON(output))
	if err != nil {
		return err
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return workflow.ErrStaleLease
	}
	if _, err = tx.ExecContext(ctx, `UPDATE execution_attempts SET state='succeeded',finished_at=$2 WHERE id=$1`, c.Attempt.ID, now); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE worker_registrations SET active=GREATEST(active-1,0) WHERE worker_id=$1`, c.Attempt.WorkerID); err != nil {
		return err
	}
	if err = appendEventTx(ctx, tx, c.ExecutionID, c.Task.ID, workflow.EventTaskSucceeded, workflow.EventPayload(map[string]any{"attempt_id": c.Attempt.ID}), now); err != nil {
		return err
	}
	if err = s.activateDependentsTx(ctx, tx, c.ExecutionID, now); err != nil {
		return err
	}
	if err = s.refreshWorkflowTx(ctx, tx, c.ExecutionID, now); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PostgresStore) Fail(ctx context.Context, c workflow.Claim, reason string, retryable bool, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var attempt int
	var policyJSON []byte
	if err = tx.QueryRowContext(ctx, `SELECT attempt,retry_policy FROM task_instances WHERE workflow_id=$1 AND task_id=$2 AND lease_owner=$3 AND lease_attempt_id=$4 AND fencing_token=$5 FOR UPDATE`, c.ExecutionID, c.Task.ID, c.Attempt.WorkerID, c.Attempt.ID, c.Attempt.FencingToken).Scan(&attempt, &policyJSON); err != nil {
		if err == sql.ErrNoRows {
			return workflow.ErrStaleLease
		}
		return err
	}
	var p workflow.RetryPolicy
	_ = json.Unmarshal(policyJSON, &p)
	next := attempt < p.MaxAttempts && retryable
	state := workflow.TaskDeadLettered
	event := workflow.EventTaskFailed
	var runAt any = now
	if next {
		state = workflow.TaskRetryScheduled
		event = workflow.EventRetryScheduled
		runAt = now.Add(p.Delay(attempt))
	}
	if _, err = tx.ExecContext(ctx, `UPDATE task_instances SET state=$6,state_version=state_version+1,last_error=$7,next_run_at=$8,lease_owner=NULL,lease_attempt_id=NULL,lease_expires_at=NULL WHERE workflow_id=$1 AND task_id=$2 AND lease_owner=$3 AND lease_attempt_id=$4 AND fencing_token=$5`, c.ExecutionID, c.Task.ID, c.Attempt.WorkerID, c.Attempt.ID, c.Attempt.FencingToken, state, reason, runAt); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE execution_attempts SET state='failed',finished_at=$2,error=$3 WHERE id=$1`, c.Attempt.ID, now, reason)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE worker_registrations SET active=GREATEST(active-1,0) WHERE worker_id=$1`, c.Attempt.WorkerID); err != nil {
		return err
	}
	if err = appendEventTx(ctx, tx, c.ExecutionID, c.Task.ID, event, workflow.EventPayload(map[string]any{"error": reason, "attempt": attempt, "retryable": next}), now); err != nil {
		return err
	}
	if err = s.refreshWorkflowTx(ctx, tx, c.ExecutionID, now); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PostgresStore) Cancel(ctx context.Context, id string, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := tx.ExecContext(ctx, `UPDATE workflow_instances SET state='cancelled',state_version=state_version+1,updated_at=$2 WHERE id=$1 AND state NOT IN ('succeeded','failed','cancelled','dead_lettered')`, id, now)
	if err != nil {
		return err
	}
	n, _ := r.RowsAffected()
	if n == 0 {
		return workflow.ErrNotFound
	}
	if _, err = tx.ExecContext(ctx, `UPDATE task_instances SET state='cancelled',state_version=state_version+1,lease_owner=NULL,lease_attempt_id=NULL,lease_expires_at=NULL WHERE workflow_id=$1 AND state NOT IN ('succeeded','failed','cancelled','dead_lettered','timed_out')`, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE worker_registrations w SET active=(SELECT count(*) FROM task_instances t WHERE t.lease_owner=w.worker_id AND t.state IN ('claimed','running'))`); err != nil {
		return err
	}
	if err = appendEventTx(ctx, tx, id, "", workflow.EventWorkflowCancelled, nil, now); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PostgresStore) RecoverExpired(ctx context.Context, now time.Time) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT workflow_id,task_id,attempt,retry_policy,lease_owner,lease_attempt_id FROM task_instances WHERE lease_expires_at <= $1 AND state IN ('claimed','running') FOR UPDATE SKIP LOCKED`, now)
	if err != nil {
		return 0, err
	}
	type expired struct {
		workflowID, taskID  string
		attempt             int
		policy              []byte
		workerID, attemptID sql.NullString
	}
	var pending []expired
	for rows.Next() {
		var item expired
		if err = rows.Scan(&item.workflowID, &item.taskID, &item.attempt, &item.policy, &item.workerID, &item.attemptID); err != nil {
			rows.Close()
			return 0, err
		}
		pending = append(pending, item)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	if err = rows.Close(); err != nil {
		return 0, err
	}
	workflows := map[string]bool{}
	for _, item := range pending {
		var p workflow.RetryPolicy
		_ = json.Unmarshal(item.policy, &p)
		p = p.Normalized()
		state := workflow.TaskDeadLettered
		event := workflow.EventTaskFailed
		next := now
		if item.attempt < p.MaxAttempts {
			state = workflow.TaskRetryScheduled
			event = workflow.EventRetryScheduled
			next = now.Add(p.Delay(item.attempt))
		}
		if _, err = tx.ExecContext(ctx, `UPDATE task_instances SET state=$3,state_version=state_version+1,lease_owner=NULL,lease_attempt_id=NULL,lease_expires_at=NULL,next_run_at=$4,last_error=$5 WHERE workflow_id=$1 AND task_id=$2 AND state IN ('claimed','running')`, item.workflowID, item.taskID, state, next, "lease expired; reconciliation required"); err != nil {
			return 0, err
		}
		if item.attemptID.Valid {
			if _, err = tx.ExecContext(ctx, `UPDATE execution_attempts SET state='expired',finished_at=$2,error=$3 WHERE id=$1 AND finished_at IS NULL`, item.attemptID.String, now, "lease expired; reassigned by scheduler"); err != nil {
				return 0, err
			}
		}
		if item.workerID.Valid {
			if _, err = tx.ExecContext(ctx, `UPDATE worker_registrations SET active=GREATEST(active-1,0) WHERE worker_id=$1`, item.workerID.String); err != nil {
				return 0, err
			}
		}
		if err = appendEventTx(ctx, tx, item.workflowID, item.taskID, event, workflow.EventPayload(map[string]any{"attempt": item.attempt, "reason": "lease_expired", "next_run_at": next}), now); err != nil {
			return 0, err
		}
		workflows[item.workflowID] = true
	}
	for id := range workflows {
		if err = s.refreshWorkflowTx(ctx, tx, id, now); err != nil {
			return 0, err
		}
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return len(pending), nil
}

func (s *PostgresStore) activateDependentsTx(ctx context.Context, tx *sql.Tx, wid string, now time.Time) error {
	rows, err := tx.QueryContext(ctx, `SELECT t.task_id FROM task_instances t WHERE t.workflow_id=$1 AND t.state='pending' AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements_text(t.dependencies) d(id) JOIN task_instances dep ON dep.workflow_id=t.workflow_id AND dep.task_id=d.id WHERE dep.state <> 'succeeded')`, wid)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err = rows.Close(); err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = tx.ExecContext(ctx, `UPDATE task_instances SET state='ready',state_version=state_version+1,next_run_at=$3 WHERE workflow_id=$1 AND task_id=$2`, wid, id, now); err != nil {
			return err
		}
		if err = appendEventTx(ctx, tx, wid, id, workflow.EventTaskReady, nil, now); err != nil {
			return err
		}
	}
	return nil
}
func (s *PostgresStore) refreshWorkflowTx(ctx context.Context, tx *sql.Tx, wid string, now time.Time) error {
	var unfinished, failed int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE state <> 'succeeded'),count(*) FILTER (WHERE state IN ('failed','dead_lettered','timed_out')) FROM task_instances WHERE workflow_id=$1`, wid).Scan(&unfinished, &failed); err != nil {
		return err
	}
	state := workflow.WorkflowRunning
	event := ""
	if failed > 0 {
		state = workflow.WorkflowDeadLettered
	} else if unfinished == 0 {
		state = workflow.WorkflowSucceeded
		event = workflow.EventWorkflowCompleted
	}
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_instances SET state=$2,state_version=state_version+1,updated_at=$3 WHERE id=$1 AND state NOT IN ('cancelled','failed','dead_lettered')`, wid, state, now); err != nil {
		return err
	}
	if event != "" {
		return appendEventTx(ctx, tx, wid, "", event, nil, now)
	}
	return nil
}
func appendEventTx(ctx context.Context, tx *sql.Tx, wid, tid, typ string, payload []byte, now time.Time) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO execution_events(workflow_id,task_id,event_type,payload,created_at) VALUES($1,$2,$3,$4,$5)`, wid, nullable(tid), typ, nullableJSON(payload), now)
	return err
}
func stringListJSON(v []string) []byte {
	if v == nil {
		return []byte("[]")
	}
	return mustJSON(v)
}
func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }
func jsonEqual(left, right []byte) bool {
	var a, b any
	if json.Unmarshal(left, &a) != nil || json.Unmarshal(right, &b) != nil {
		return false
	}
	return reflect.DeepEqual(a, b)
}
func nullable(v string) any {
	if v == "" {
		return nil
	}
	return v
}
func nullableJSON(v []byte) any {
	if len(v) == 0 {
		return nil
	}
	return v
}
