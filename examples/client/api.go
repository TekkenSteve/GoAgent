package client

import (
	"context"
	"fmt"
	"net/http"
)

// StartRun starts an AgentOS run.
// POST /v1/agentos/runs.
func (c *Client) StartRun(ctx context.Context, req *AgentOSRunRequest) (*RunStatus, error) {
	if req.AccountID == "" {
		req.AccountID = c.accountID
	}

	if req.ProjectID == "" {
		req.ProjectID = c.projectID
	}

	var status RunStatus
	if err := c.Do(ctx, http.MethodPost, "/v1/agentos/runs", &req, &status); err != nil {
		return nil, fmt.Errorf("StartRun: %w", err)
	}

	return &status, nil
}

// GetStatus queries the current state of an AgentOS run.
// GET /v1/agentos/runs/{runID}/status.
func (c *Client) GetStatus(ctx context.Context, runID string) (*RunStatus, error) {
	var status RunStatus
	if err := c.Do(ctx, http.MethodGet, "/v1/agentos/runs/"+runID+"/status", nil, &status); err != nil {
		return nil, fmt.Errorf("GetStatus: %w", err)
	}

	return &status, nil
}

// SignalRun sends a business signal to an AgentOS run.
// POST /v1/agentos/runs/{runID}/signals.
func (c *Client) SignalRun(ctx context.Context, runID string, req AgentOSSignalRequest) error {
	if err := c.Do(ctx, http.MethodPost, "/v1/agentos/runs/"+runID+"/signals", &req, nil); err != nil {
		return fmt.Errorf("SignalRun: %w", err)
	}

	return nil
}

// ControlRun sends a lifecycle operation to an AgentOS run.
// POST /v1/agentos/runs/{runID}/control.
func (c *Client) ControlRun(ctx context.Context, runID string, req AgentOSControlRequest) error {
	if err := c.Do(ctx, http.MethodPost, "/v1/agentos/runs/"+runID+"/control", &req, nil); err != nil {
		return fmt.Errorf("ControlRun: %w", err)
	}

	return nil
}
