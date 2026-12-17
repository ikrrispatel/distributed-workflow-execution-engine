package api

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/engine"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

type Server struct {
	Engine  *engine.Engine
	Store   store.Store
	MaxBody int64
	Token   string
}

func New(e *engine.Engine) *Server { return &Server{Engine: e, Store: e.Store, MaxBody: 1 << 20} }
func NewWithToken(e *engine.Engine, token string) *Server {
	s := New(e)
	s.Token = token
	return s
}
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.health)
	mux.HandleFunc("/metrics", s.metrics)
	mux.HandleFunc("/v1/definitions", s.definitions)
	mux.HandleFunc("/v1/workflows", s.workflows)
	mux.HandleFunc("/v1/workflows/", s.workflowByID)
	mux.HandleFunc("/v1/workers/register", s.registerWorker)
	mux.HandleFunc("/v1/workers/heartbeat", s.heartbeat)
	mux.HandleFunc("/v1/tasks/claim", s.claim)
	mux.HandleFunc("/v1/tasks/", s.taskMutation)
	return requestLimit(s.authenticate(mux), s.MaxBody)
}
func (s *Server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || s.Token == "" {
			next.ServeHTTP(w, r)
			return
		}
		const prefix = "Bearer "
		provided := r.Header.Get("Authorization")
		if len(provided) < len(prefix) || !strings.EqualFold(provided[:len(prefix)], prefix) || subtle.ConstantTimeCompare([]byte(provided[len(prefix):]), []byte(s.Token)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="workflowd"`)
			errorJSON(w, http.StatusUnauthorized, errors.New("authentication required"))
			return
		}
		next.ServeHTTP(w, r)
	})
}
func requestLimit(next http.Handler, max int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if max <= 0 {
			max = 1 << 20
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), bodyLimitKey{}, max)))
	})
}

type bodyLimitKey struct{}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	payload := []byte("workflow_claims_total " + itoa(s.Engine.Metrics.Claims.Load()) + "\nworkflow_successes_total " + itoa(s.Engine.Metrics.Successes.Load()) + "\nworkflow_failures_total " + itoa(s.Engine.Metrics.Failures.Load()) + "\nworkflow_recoveries_total " + itoa(s.Engine.Metrics.Recoveries.Load()) + "\nworkflow_stale_completions_total " + itoa(s.Engine.Metrics.StaleCompletions.Load()) + "\nworkflow_persistence_errors_total " + itoa(s.Engine.Metrics.PersistenceErrors.Load()) + "\n")
	http.ServeContent(w, r, "metrics", time.Now(), bytes.NewReader(payload))
}
func (s *Server) definitions(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		method(w, http.MethodPost)
		return
	}
	var d workflow.WorkflowDefinition
	if err := decode(r, &d); err != nil {
		errorJSON(w, 400, err)
		return
	}
	if err := s.Engine.RegisterDefinition(r.Context(), d); err != nil {
		errorJSON(w, 400, err)
		return
	}
	writeJSON(w, 201, map[string]string{"name": d.Name, "version": d.Version})
}

type submitRequest struct {
	ID             string                      `json:"id"`
	IdempotencyKey string                      `json:"idempotency_key"`
	Definition     workflow.WorkflowDefinition `json:"definition"`
}

func (s *Server) workflows(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/workflows" {
		s.workflowByID(w, r)
		return
	}
	if r.Method != "POST" {
		method(w, http.MethodPost)
		return
	}
	var req submitRequest
	if err := decode(r, &req); err != nil {
		errorJSON(w, 400, err)
		return
	}
	e, err := s.Engine.Submit(r.Context(), req.ID, req.Definition, req.IdempotencyKey, time.Now())
	if err != nil {
		errorJSON(w, 400, err)
		return
	}
	writeJSON(w, 201, e)
}
func (s *Server) workflowByID(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 3 || parts[0] != "v1" || parts[1] != "workflows" {
		http.NotFound(w, r)
		return
	}
	id := parts[2]
	if len(parts) == 4 && parts[3] == "events" {
		events, err := s.Store.Events(r.Context(), id)
		if err != nil {
			errorJSON(w, 404, err)
			return
		}
		writeJSON(w, 200, events)
		return
	}
	if len(parts) == 4 && parts[3] == "cancel" {
		if r.Method != "POST" {
			method(w, http.MethodPost)
			return
		}
		if err := s.Store.Cancel(r.Context(), id, time.Now()); err != nil {
			errorJSON(w, 409, err)
			return
		}
		writeJSON(w, 200, map[string]string{"status": "cancelled"})
		return
	}
	if r.Method != "GET" {
		method(w, http.MethodGet)
		return
	}
	e, err := s.Store.GetExecution(r.Context(), id)
	if err != nil {
		errorJSON(w, 404, err)
		return
	}
	writeJSON(w, 200, e)
}
func (s *Server) registerWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		method(w, http.MethodPost)
		return
	}
	var worker workflow.Worker
	if err := decode(r, &worker); err != nil {
		errorJSON(w, 400, err)
		return
	}
	worker.LastHeartbeat = time.Now()
	if err := s.Store.RegisterWorker(r.Context(), worker); err != nil {
		errorJSON(w, 400, err)
		return
	}
	writeJSON(w, 201, worker)
}
func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		method(w, http.MethodPost)
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := decode(r, &req); err != nil {
		errorJSON(w, 400, err)
		return
	}
	if err := s.Store.Heartbeat(r.Context(), req.ID, time.Now()); err != nil {
		errorJSON(w, 404, err)
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

type claimRequest struct {
	WorkerID      string        `json:"worker_id"`
	Capabilities  []string      `json:"capabilities,omitempty"`
	Limit         int           `json:"limit"`
	LeaseDuration time.Duration `json:"lease_duration"`
}

func (s *Server) claim(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w, http.MethodPost)
		return
	}
	var req claimRequest
	if err := decode(r, &req); err != nil {
		errorJSON(w, 400, err)
		return
	}
	if err := s.Store.Heartbeat(r.Context(), req.WorkerID, time.Now()); err != nil {
		errorJSON(w, 404, err)
		return
	}
	claims, err := s.Store.ClaimReady(r.Context(), req.WorkerID, req.Capabilities, req.Limit, req.LeaseDuration, time.Now())
	if err != nil {
		errorJSON(w, 409, err)
		return
	}
	writeJSON(w, 200, claims)
}

type taskMutationRequest struct {
	WorkerID      string          `json:"worker_id"`
	AttemptID     string          `json:"attempt_id"`
	FencingToken  uint64          `json:"fencing_token"`
	Output        json.RawMessage `json:"output,omitempty"`
	Error         string          `json:"error,omitempty"`
	Retryable     bool            `json:"retryable"`
	LeaseDuration time.Duration   `json:"lease_duration"`
}

func (s *Server) taskMutation(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 5 || parts[0] != "v1" || parts[1] != "tasks" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		method(w, http.MethodPost)
		return
	}
	wid, tid, action := parts[2], parts[3], parts[4]
	var req taskMutationRequest
	if err := decode(r, &req); err != nil {
		errorJSON(w, 400, err)
		return
	}
	e, err := s.Store.GetExecution(r.Context(), wid)
	if err != nil {
		errorJSON(w, 404, err)
		return
	}
	task, ok := e.Tasks[tid]
	if !ok {
		errorJSON(w, 404, workflow.ErrNotFound)
		return
	}
	claim := workflow.Claim{ExecutionID: wid, Task: *task, Attempt: workflow.Attempt{ID: req.AttemptID, TaskID: tid, WorkflowID: wid, WorkerID: req.WorkerID, FencingToken: req.FencingToken, Number: task.Attempt, State: workflow.TaskRunning}}
	switch action {
	case "renew":
		err = s.Store.RenewLease(r.Context(), claim, time.Now(), req.LeaseDuration)
	case "complete":
		err = s.Store.Complete(r.Context(), claim, req.Output, time.Now())
	case "fail":
		err = s.Store.Fail(r.Context(), claim, req.Error, req.Retryable, time.Now())
	default:
		http.NotFound(w, r)
		return
	}
	if err != nil {
		status := 409
		if errors.Is(err, workflow.ErrNotFound) {
			status = 404
		}
		errorJSON(w, status, err)
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}
func decode(r *http.Request, v any) error {
	max, _ := r.Context().Value(bodyLimitKey{}).(int64)
	if max == 0 {
		max = 1 << 20
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, max))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("request must contain one JSON value")
	}
	return nil
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func errorJSON(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": err.Error()})
}
func method(w http.ResponseWriter, m string) {
	w.Header().Set("Allow", m)
	writeJSON(w, 405, map[string]string{"error": "method not allowed"})
}
func itoa(v int64) string {
	const digits = "0123456789"
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	b := make([]byte, 0, 20)
	for v > 0 {
		b = append(b, digits[v%10])
		v /= 10
	}
	if neg {
		b = append(b, '-')
	}
	for i, j := 0, len(b)-1; i < j; i, j = i+1, j-1 {
		b[i], b[j] = b[j], b[i]
	}
	return string(b)
}
