// Command quickstart-crash-recovery proves GoAgent's core control-plane value
// end to end against a real Postgres + Temporal deployment:
//
//  1. Submit a durable agent Run (POST /v1/agentos/runs) -> completes step 1
//     and enters durable waiting_input state.
//  2. File a high-risk GovernedAction (POST /v1/agentos/actions) requiring human
//     approval, and prove execution is rejected before approval.
//  3. (Between phases) SIGKILL (kill -9) the GoAgent server process and start a
//     brand-new process with zero in-memory state.
//  4. Verify the exact same run_id (still at step 1, waiting_input) and
//     action_id (still waiting_approval) survived the crash.
//  5. Approve the action as an operator, record execution, signal the recovered
//     run to advance to step 2, and print attempts, events, and audit records.
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	_defaultBaseURL       = "http://127.0.0.1:18080"
	_defaultAccountID     = "quickstart-account"
	_defaultProjectID     = "quickstart-project"
	_defaultIssuer        = "goagent-quickstart"
	_defaultAudience      = "goagent"
	_defaultDevSigningKey = "quickstart-dev-secret-not-for-production"
	_pollInterval         = 500 * time.Millisecond
	_pollTimeout          = 45 * time.Second
	_httpTimeout          = 15 * time.Second
	_approvalTTLSeconds   = 3600
	_jwtTTLSeconds        = 3600
	_stateFileMode        = 0o600

	_fieldIdempotencyKey = "idempotency_key"
	_fieldKind           = "kind"
)

var (
	errUnknownPhase       = errors.New("unknown demo phase")
	errExpectedRejection  = errors.New("expected 4xx rejection for unapproved action execution")
	errUnexpectedRunState = errors.New("unexpected recovered run state")
	errUnexpectedAction   = errors.New("unexpected recovered action state")
	errRunTerminal        = errors.New("run reached unexpected terminal state")
	errRunWaitTimeout     = errors.New("timed out waiting for run state")
	errUnexpectedStatus   = errors.New("unexpected HTTP status")
	errMarshalJWTClaims   = errors.New("marshal dev JWT claims")
)

type demoState struct {
	RunID     string `json:"run_id"`
	ActionID  string `json:"action_id"`
	AccountID string `json:"account_id"`
	ProjectID string `json:"project_id"`
	StepAfter int32  `json:"step_after_phase1"`
}

type runStatus struct {
	RunID          string `json:"run_id"`
	LifecycleState string `json:"lifecycle_state"`
	Progress       struct {
		Current int32 `json:"current"`
	} `json:"progress"`
	Reason string `json:"reason"`
}

type runAttempt struct {
	AttemptID string `json:"attempt_id"`
	Backend   struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
	} `json:"backend"`
	DispatchState string `json:"dispatch_state"`
}

type runEvent struct {
	Sequence  int64  `json:"sequence"`
	EventType string `json:"event_type"`
}

type actionStatus struct {
	ActionID       string `json:"action_id"`
	Kind           string `json:"kind"`
	LifecycleState string `json:"lifecycle_state"`
	ApprovalState  string `json:"approval_state"`
	ExecutionState string `json:"execution_state"`
	Reason         string `json:"reason"`
}

type apiClient struct {
	baseURL string
	token   string
	http    *http.Client
}

func main() {
	phase := flag.String("phase", "all", "demo phase: before-crash, after-crash, or all")
	stateFile := flag.String("state-file", ".quickstart-demo-state.json", "path to share run_id/action_id across crash phases")

	flag.Parse()

	token, err := mintDevJWT(env("ACCOUNT_ID", _defaultAccountID), env("ACTOR_ID", "demo-operator"))
	if err != nil {
		writeErrf("\n[FAIL] %v\n", err)
		os.Exit(1)
	}

	client := &apiClient{
		baseURL: strings.TrimRight(env("BASE_URL", _defaultBaseURL), "/"),
		token:   token,
		http:    &http.Client{Timeout: _httpTimeout},
	}

	if err := dispatchPhase(context.Background(), client, *phase, *stateFile); err != nil {
		writeErrf("\n[FAIL] %v\n", err)
		os.Exit(1)
	}
}

func dispatchPhase(ctx context.Context, client *apiClient, phase, stateFile string) error {
	switch phase {
	case "before-crash":
		return runBeforeCrash(ctx, client, stateFile)
	case "after-crash":
		return runAfterCrash(ctx, client, stateFile)
	case "all":
		if err := runBeforeCrash(ctx, client, stateFile); err != nil {
			return err
		}

		writeOutf("\n[info] Running in single-pass mode (no SIGKILL injected). Use scripts/quickstart-demo.sh for live kill -9.\n")

		return runAfterCrash(ctx, client, stateFile)
	default:
		return fmt.Errorf("%w: %q (expected before-crash, after-crash, or all)", errUnknownPhase, phase)
	}
}

func runBeforeCrash(ctx context.Context, c *apiClient, stateFile string) error {
	now := time.Now().UTC()
	runID := fmt.Sprintf("incident-run-%d", now.UnixMilli())
	actionID := fmt.Sprintf("action-restart-%d", now.UnixMilli())
	accountID := env("ACCOUNT_ID", _defaultAccountID)
	projectID := env("PROJECT_ID", _defaultProjectID)

	writeOutf("=== PHASE 1: Submit Durable Agent Run & High-Risk Governed Action ===\n")

	st, err := startAndParkRun(ctx, c, runID, projectID)
	if err != nil {
		return err
	}

	if err := createAndVerifyGatedAction(ctx, c, runID, actionID, projectID); err != nil {
		return err
	}

	saved := demoState{
		RunID:     runID,
		ActionID:  actionID,
		AccountID: accountID,
		ProjectID: projectID,
		StepAfter: st.Progress.Current,
	}

	return saveState(stateFile, &saved)
}

func startAndParkRun(ctx context.Context, c *apiClient, runID, projectID string) (runStatus, error) {
	startReq := map[string]any{
		"run_id":             runID,
		"project_id":         projectID,
		_fieldIdempotencyKey: runID + ":start",
		"user_message":       "Investigate elevated 5xx errors in payments-api and propose a safe remediation.",
		"backend": map[string]any{
			_fieldKind: "http",
			"name":     "python-soc-agent",
		},
	}

	var started runStatus
	if err := c.doJSON(ctx, http.MethodPost, "/v1/agentos/runs", startReq, http.StatusAccepted, &started); err != nil {
		return runStatus{}, fmt.Errorf("start run: %w", err)
	}

	writeOutf("  [1] Run accepted     : run_id=%s state=%s\n", started.RunID, started.LifecycleState)

	st, err := waitForRunState(ctx, c, runID, "waiting_input", 1)
	if err != nil {
		return runStatus{}, fmt.Errorf("wait for waiting_input: %w", err)
	}

	writeOutf("  [2] Step 1 durable   : run_id=%s state=%s completed_steps=%d\n", st.RunID, st.LifecycleState, st.Progress.Current)

	return st, nil
}

func createAndVerifyGatedAction(ctx context.Context, c *apiClient, runID, actionID, projectID string) error {
	actionReq := map[string]any{
		"action_id":                actionID,
		_fieldIdempotencyKey:       actionID + ":request",
		"project_id":               projectID,
		_fieldKind:                 "restart_service",
		"intent":                   "Rolling restart of payments-api deployment after 5xx spike",
		"approval_required":        true,
		"approval_timeout_seconds": _approvalTTLSeconds,
		"resource": map[string]any{
			_fieldKind:    "run",
			"resource_id": runID,
			"project_id":  projectID,
		},
		"requested_by": map[string]any{
			_fieldKind: "agent",
			"actor_id": runID,
		},
		"risk": map[string]any{
			"level":  "high",
			"reason": "Production workload restart requires on-call human approval",
		},
	}

	var act actionStatus
	if err := c.doJSON(ctx, http.MethodPost, "/v1/agentos/actions", actionReq, http.StatusAccepted, &act); err != nil {
		return fmt.Errorf("request governed action: %w", err)
	}

	writeOutf("  [3] Action gated     : action_id=%s state=%s approval=%s\n", act.ActionID, act.LifecycleState, act.ApprovalState)

	prematureExec := map[string]any{
		_fieldIdempotencyKey: actionID + ":premature-exec",
		"succeeded":          true,
		"summary":            "attempted bypass before approval",
	}

	actionPath := fmt.Sprintf("/v1/agentos/actions/%s/execution?project_id=%s", url.PathEscape(actionID), url.QueryEscape(projectID))

	statusCode, rawBody, err := c.doRaw(ctx, http.MethodPost, actionPath, prematureExec)
	if err != nil {
		return fmt.Errorf("premature execution check: %w", err)
	}

	if statusCode < http.StatusBadRequest || statusCode >= http.StatusInternalServerError {
		return fmt.Errorf("%w: got HTTP %d (%s)", errExpectedRejection, statusCode, string(rawBody))
	}

	writeOutf("  [4] Gate enforced    : unapproved execution rejected (HTTP %d)\n", statusCode)

	return nil
}

func runAfterCrash(ctx context.Context, c *apiClient, stateFile string) error {
	saved, err := loadState(stateFile)
	if err != nil {
		return err
	}

	writeOutf("=== PHASE 2: Verify Survival After SIGKILL, Approve & Complete ===\n")

	if err := verifySurvivedState(ctx, c, &saved); err != nil {
		return err
	}

	executedAct, err := approveAndExecuteAction(ctx, c, &saved)
	if err != nil {
		return err
	}

	if err := resumeAndCloseRun(ctx, c, &saved); err != nil {
		return err
	}

	return printDurableEvidence(ctx, c, &saved, &executedAct)
}

func verifySurvivedState(ctx context.Context, c *apiClient, saved *demoState) error {
	var recoveredRun runStatus
	if err := c.doJSON(ctx, http.MethodGet, "/v1/agentos/runs/"+url.PathEscape(saved.RunID)+"/status", nil, http.StatusOK, &recoveredRun); err != nil {
		return fmt.Errorf("status recovered run: %w", err)
	}

	if recoveredRun.LifecycleState != "waiting_input" || recoveredRun.Progress.Current != saved.StepAfter {
		return fmt.Errorf("%w: got state=%s steps=%d (want waiting_input, steps=%d)",
			errUnexpectedRunState, recoveredRun.LifecycleState, recoveredRun.Progress.Current, saved.StepAfter)
	}

	writeOutf("  [5] Run survived     : run_id=%s state=%s completed_steps=%d (step 1 NOT re-run)\n",
		recoveredRun.RunID, recoveredRun.LifecycleState, recoveredRun.Progress.Current)

	actionQuery := "?project_id=" + url.QueryEscape(saved.ProjectID)

	var recoveredAct actionStatus
	if err := c.doJSON(ctx, http.MethodGet, "/v1/agentos/actions/"+url.PathEscape(saved.ActionID)+actionQuery, nil, http.StatusOK, &recoveredAct); err != nil {
		return fmt.Errorf("status recovered action: %w", err)
	}

	if recoveredAct.LifecycleState != "waiting_approval" {
		return fmt.Errorf("%w: got %s (want waiting_approval)", errUnexpectedAction, recoveredAct.LifecycleState)
	}

	writeOutf("  [6] Action survived  : action_id=%s state=%s approval=%s\n",
		recoveredAct.ActionID, recoveredAct.LifecycleState, recoveredAct.ApprovalState)

	return nil
}

func approveAndExecuteAction(ctx context.Context, c *apiClient, saved *demoState) (actionStatus, error) {
	actionQuery := "?project_id=" + url.QueryEscape(saved.ProjectID)
	approvalReq := map[string]any{
		_fieldIdempotencyKey: saved.ActionID + ":approve",
		"approved":           true,
		"actor": map[string]any{
			_fieldKind: "human",
			"actor_id": "oncall-sre@example.com",
		},
		"reason": "Verified canary health; safe to roll payments-api",
	}

	var approvedAct actionStatus
	if err := c.doJSON(ctx, http.MethodPost, "/v1/agentos/actions/"+url.PathEscape(saved.ActionID)+"/approval"+actionQuery, approvalReq, http.StatusOK, &approvedAct); err != nil {
		return actionStatus{}, fmt.Errorf("approve action: %w", err)
	}

	writeOutf("  [7] Operator approved: action_id=%s state=%s approval=%s\n",
		approvedAct.ActionID, approvedAct.LifecycleState, approvedAct.ApprovalState)

	execReq := map[string]any{
		_fieldIdempotencyKey: saved.ActionID + ":exec",
		"succeeded":          true,
		"summary":            "payments-api restarted cleanly; 5xx rate returned to 0.0%",
	}

	var executedAct actionStatus
	if err := c.doJSON(ctx, http.MethodPost, "/v1/agentos/actions/"+url.PathEscape(saved.ActionID)+"/execution"+actionQuery, execReq, http.StatusOK, &executedAct); err != nil {
		return actionStatus{}, fmt.Errorf("complete action execution: %w", err)
	}

	writeOutf("  [8] Action executed  : action_id=%s state=%s execution=%s\n",
		executedAct.ActionID, executedAct.LifecycleState, executedAct.ExecutionState)

	return executedAct, nil
}

func resumeAndCloseRun(ctx context.Context, c *apiClient, saved *demoState) error {
	signalReq := map[string]any{
		"type":               "user.message",
		_fieldIdempotencyKey: saved.RunID + ":post-approval-resume",
		"payload": map[string]any{
			"content": fmt.Sprintf("Action %s approved and executed cleanly. Write final incident summary.", saved.ActionID),
		},
	}

	if err := c.doJSON(ctx, http.MethodPost, "/v1/agentos/runs/"+url.PathEscape(saved.RunID)+"/signals", signalReq, http.StatusAccepted, nil); err != nil {
		return fmt.Errorf("signal recovered run: %w", err)
	}

	step2, err := waitForRunState(ctx, c, saved.RunID, "completed", saved.StepAfter+1)
	if err != nil {
		return fmt.Errorf("wait for completion after recovery: %w", err)
	}

	writeOutf("  [9] Run completed    : run_id=%s state=%s completed_steps=%d\n",
		step2.RunID, step2.LifecycleState, step2.Progress.Current)

	return nil
}

func printDurableEvidence(ctx context.Context, c *apiClient, saved *demoState, executedAct *actionStatus) error {
	var attempts []runAttempt
	if err := c.doJSON(ctx, http.MethodGet, "/v1/agentos/runs/"+url.PathEscape(saved.RunID)+"/attempts", nil, http.StatusOK, &attempts); err != nil {
		return fmt.Errorf("list run attempts: %w", err)
	}

	var events []runEvent
	if err := c.doJSON(ctx, http.MethodGet, "/v1/agentos/runs/"+url.PathEscape(saved.RunID)+"/events/history", nil, http.StatusOK, &events); err != nil {
		return fmt.Errorf("list run events: %w", err)
	}

	writeOutf("\n=== DURABLE EVIDENCE ===\n")
	writeOutf("  Run ID          : %s\n", saved.RunID)
	writeOutf("  Attempts logged : %d\n", len(attempts))

	for _, a := range attempts {
		writeOutf("    - attempt=%s backend=%s/%s dispatch=%s\n", a.AttemptID, a.Backend.Kind, a.Backend.Name, a.DispatchState)
	}

	writeOutf("  Events logged   : %d\n", len(events))

	for _, ev := range events {
		writeOutf("    - seq=%d type=%s\n", ev.Sequence, ev.EventType)
	}

	writeOutf("  Governed Action : %s (state=%s, approval=%s, execution=%s)\n",
		executedAct.ActionID, executedAct.LifecycleState, executedAct.ApprovalState, executedAct.ExecutionState)
	writeOutf("\n[PASS] Run and approval gate survived SIGKILL and completed cleanly.\n")

	return nil
}

func waitForRunState(ctx context.Context, c *apiClient, runID, wantState string, minSteps int32) (runStatus, error) {
	deadline := time.Now().Add(_pollTimeout)

	for time.Now().Before(deadline) {
		var st runStatus

		err := c.doJSON(ctx, http.MethodGet, "/v1/agentos/runs/"+url.PathEscape(runID)+"/status", nil, http.StatusOK, &st)
		if err == nil && st.LifecycleState == wantState && st.Progress.Current >= minSteps {
			return st, nil
		}

		if err == nil && (st.LifecycleState == "failed" || st.LifecycleState == "canceled") {
			return st, fmt.Errorf("%w: run %s state=%s reason=%s", errRunTerminal, runID, st.LifecycleState, st.Reason)
		}

		time.Sleep(_pollInterval)
	}

	return runStatus{}, fmt.Errorf("%w: run %s want state=%s steps>=%d", errRunWaitTimeout, runID, wantState, minSteps)
}

func (c *apiClient) doJSON(ctx context.Context, method, path string, body any, wantStatus int, out any) error {
	statusCode, raw, err := c.doRaw(ctx, method, path, body)
	if err != nil {
		return err
	}

	if statusCode != wantStatus {
		return fmt.Errorf("%w: %s %s got HTTP %d (want %d): %s", errUnexpectedStatus, method, path, statusCode, wantStatus, strings.TrimSpace(string(raw)))
	}

	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("%s %s: decode response: %w", method, path, err)
		}
	}

	return nil
}

func (c *apiClient) doRaw(ctx context.Context, method, path string, body any) (statusCode int, raw []byte, err error) {
	var reader io.Reader

	if body != nil {
		encoded, marshalErr := json.Marshal(body)
		if marshalErr != nil {
			return 0, nil, fmt.Errorf("marshal body: %w", marshalErr)
		}

		reader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	raw, err = io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read response: %w", err)
	}

	return resp.StatusCode, raw, nil
}

func saveState(path string, saved *demoState) error {
	data, err := json.MarshalIndent(saved, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	if err := os.WriteFile(path, data, _stateFileMode); err != nil {
		return fmt.Errorf("write state file: %w", err)
	}

	return nil
}

func loadState(path string) (demoState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return demoState{}, fmt.Errorf("read state file %s: %w", path, err)
	}

	var saved demoState
	if err := json.Unmarshal(data, &saved); err != nil {
		return demoState{}, fmt.Errorf("parse state file: %w", err)
	}

	return saved, nil
}

// mintDevJWT builds a standard HS256 JWT matching the quickstart server's dev
// signing key using only the Go standard library.
func mintDevJWT(accountID, actorID string) (string, error) {
	if token := os.Getenv("AUTH_TOKEN"); token != "" {
		return token, nil
	}

	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	now := time.Now().Unix()
	claimsMap := map[string]any{
		"sub": accountID,
		"act": actorID,
		"iss": env("AUTH_ISSUER", _defaultIssuer),
		"aud": env("AUTH_AUDIENCE", _defaultAudience),
		"iat": now,
		"exp": now + _jwtTTLSeconds,
	}

	claimsJSON, err := json.Marshal(claimsMap)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errMarshalJWTClaims, err)
	}

	payload := base64.RawURLEncoding.EncodeToString(claimsJSON)
	signingInput := header + "." + payload

	mac := hmac.New(sha256.New, []byte(env("AUTH_HMAC_SECRET", _defaultDevSigningKey)))
	mac.Write([]byte(signingInput))

	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))

	return signingInput + "." + sig, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return fallback
}

func writeOutf(format string, args ...any) {
	if _, err := fmt.Fprintf(os.Stdout, format, args...); err != nil {
		log.Fatalf("write stdout: %v", err)
	}
}

func writeErrf(format string, args ...any) {
	if _, err := fmt.Fprintf(os.Stderr, format, args...); err != nil {
		log.Fatalf("write stderr: %v", err)
	}
}
