package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/engine"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/store"
	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

func TestWorkflowAPIRejectsUnknownFieldsAndServesMetrics(t *testing.T) {
	s := store.NewMemory()
	srv := newTestServer(t, New(engine.New(s)).Handler())
	defer srv.Close()
	body := []byte(`{"definition":{"name":"x","version":"1","tasks":[{"id":"a","handler":"echo"}],"unexpected":true}}`)
	resp, err := http.Post(srv.URL+"/v1/workflows", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	metrics, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Body.Close()
	if metrics.StatusCode != http.StatusOK {
		t.Fatalf("metrics=%d", metrics.StatusCode)
	}
}

func TestWorkflowAPIRequiresBearerTokenWhenConfigured(t *testing.T) {
	s := store.NewMemory()
	srv := newTestServer(t, NewWithToken(engine.New(s), "test-token").Handler())
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/v1/workflows", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	health, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	if health.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d", health.StatusCode)
	}
	_ = health.Body.Close()
}

func TestWorkflowAPIEndToEndWithMemoryStore(t *testing.T) {
	s := store.NewMemory()
	e := engine.New(s)
	_ = e.Register("echo", func(_ context.Context, task workflow.TaskInstance) ([]byte, error) { return task.Input, nil })
	srv := newTestServer(t, New(e).Handler())
	defer srv.Close()
	request := map[string]any{"id": "run", "definition": map[string]any{"name": "x", "version": "1", "tasks": []any{map[string]any{"id": "a", "handler": "echo", "input": json.RawMessage(`{"v":1}`)}}}}
	b, _ := json.Marshal(request)
	resp, err := http.Post(srv.URL+"/v1/workflows", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	status, err := http.Get(srv.URL + "/v1/workflows/run")
	if err != nil {
		t.Fatal(err)
	}
	if status.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", status.StatusCode)
	}
	_ = status.Body.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() {
		_ = e.RunWorker(ctx, engine.WorkerConfig{ID: "w", Concurrency: 1, PollInterval: time.Millisecond})
	}()
	for ctx.Err() == nil {
		run, _ := s.GetExecution(ctx, "run")
		if run != nil && run.State == workflow.WorkflowSucceeded {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("workflow did not finish")
}

func newTestServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Skipf("sandbox disallows local listeners: %v", err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.Listener = listener
	srv.Start()
	return srv
}
