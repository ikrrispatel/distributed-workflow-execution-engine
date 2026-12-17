package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ikrrispatel/distributed-workflow-execution-engine/internal/workflow"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
	Token   string
}

func New(base string) *Client {
	return &Client{BaseURL: strings.TrimRight(base, "/"), HTTP: &http.Client{Timeout: 30 * time.Second}}
}
func NewWithToken(base, token string) *Client {
	c := New(base)
	c.Token = token
	return c
}
func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	b, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("remote %s: %s", resp.Status, e.Error)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
func (c *Client) RegisterWorker(ctx context.Context, w workflow.Worker) error {
	return c.do(ctx, http.MethodPost, "/v1/workers/register", w, nil)
}

type claimRequest struct {
	WorkerID      string        `json:"worker_id"`
	Capabilities  []string      `json:"capabilities,omitempty"`
	Limit         int           `json:"limit"`
	LeaseDuration time.Duration `json:"lease_duration"`
}

func (c *Client) Claim(ctx context.Context, id string, caps []string, limit int, d time.Duration) ([]workflow.Claim, error) {
	var out []workflow.Claim
	err := c.do(ctx, http.MethodPost, "/v1/tasks/claim", claimRequest{id, caps, limit, d}, &out)
	return out, err
}

type mutation struct {
	WorkerID      string          `json:"worker_id"`
	AttemptID     string          `json:"attempt_id"`
	FencingToken  uint64          `json:"fencing_token"`
	Output        json.RawMessage `json:"output,omitempty"`
	Error         string          `json:"error,omitempty"`
	Retryable     bool            `json:"retryable"`
	LeaseDuration time.Duration   `json:"lease_duration"`
}

func (c *Client) Renew(ctx context.Context, claim workflow.Claim, d time.Duration) error {
	return c.do(ctx, http.MethodPost, "/v1/tasks/"+claim.ExecutionID+"/"+claim.Task.ID+"/renew", mutation{WorkerID: claim.Attempt.WorkerID, AttemptID: claim.Attempt.ID, FencingToken: claim.Attempt.FencingToken, LeaseDuration: d}, nil)
}
func (c *Client) Complete(ctx context.Context, claim workflow.Claim, out []byte) error {
	return c.do(ctx, http.MethodPost, "/v1/tasks/"+claim.ExecutionID+"/"+claim.Task.ID+"/complete", mutation{WorkerID: claim.Attempt.WorkerID, AttemptID: claim.Attempt.ID, FencingToken: claim.Attempt.FencingToken, Output: out}, nil)
}
func (c *Client) Fail(ctx context.Context, claim workflow.Claim, err string, retryable bool) error {
	return c.do(ctx, http.MethodPost, "/v1/tasks/"+claim.ExecutionID+"/"+claim.Task.ID+"/fail", mutation{WorkerID: claim.Attempt.WorkerID, AttemptID: claim.Attempt.ID, FencingToken: claim.Attempt.FencingToken, Error: err, Retryable: retryable}, nil)
}
