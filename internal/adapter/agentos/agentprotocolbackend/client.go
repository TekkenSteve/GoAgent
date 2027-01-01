package agentprotocolbackend

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/TekkenSteve/GoAgent/pkg/sse"
	"github.com/google/uuid"
)

const (
	_maxErrorBodyBytes  = 4096
	_threadUUIDPrefix   = "agentos-thread:"
	_threadNamespaceStr = "b59d09b0-7f6e-4a8e-9d3f-2f0e4c8a1d42"
)

var (
	errProtocolUnexpectedStatus = errors.New("agent protocol backend: unexpected HTTP status")
	errProtocolCommandRejected  = errors.New("agent protocol backend: command rejected")
	errProtocolMissingRunID     = errors.New("agent protocol backend: command response missing run_id")
)

type protocolClient struct {
	commandClient *http.Client
	streamClient  *http.Client
	config        Config
}

func newProtocolClient(httpClient *http.Client, cfg *Config) *protocolClient {
	cmdClient := httpClient
	if cmdClient == nil {
		cmdClient = &http.Client{Timeout: cfg.CommandTimeout}
	}

	streamClient := &http.Client{
		Transport: cmdClient.Transport,
	}

	return &protocolClient{
		commandClient: cmdClient,
		streamClient:  streamClient,
		config:        *cfg,
	}
}

// deterministicThreadID derives a stable UUIDv5 thread identifier from a
// session/thread key so multi-turn conversations rejoin the same remote thread.
func deterministicThreadID(raw string) string {
	if parsed, err := uuid.Parse(raw); err == nil {
		return parsed.String()
	}

	ns := uuid.MustParse(_threadNamespaceStr)

	return uuid.NewSHA1(ns, []byte(_threadUUIDPrefix+raw)).String()
}

type commandEnvelope struct {
	ID     int            `json:"id"`
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

type commandResponse struct {
	Type    string         `json:"type"`
	Error   string         `json:"error"`
	Message string         `json:"message"`
	Result  map[string]any `json:"result"`
}

type streamEnvelope struct {
	Type   string       `json:"type"`
	Seq    int64        `json:"seq"`
	Method string       `json:"method"`
	Params streamParams `json:"params"`
}

type streamParams struct {
	Data      json.RawMessage `json:"data"`
	Namespace []string        `json:"namespace"`
	Timestamp string          `json:"timestamp"`
}

type pendingInterrupt struct {
	InterruptID string
	Value       any
	Payload     any
}

func (c *protocolClient) runStart(
	ctx context.Context,
	userID, threadID, assistantID string,
	input map[string]any,
	runCtx map[string]any,
	metadata map[string]string,
) (string, error) {
	params := map[string]any{
		"assistant_id": assistantID,
	}

	if input != nil {
		params["input"] = input
	}

	if len(runCtx) > 0 {
		params["context"] = runCtx
	}

	if len(metadata) > 0 {
		params["metadata"] = metadata
	}

	return c.sendCommand(ctx, userID, threadID, "run.start", params)
}

func (c *protocolClient) inputRespond(ctx context.Context, userID, threadID, interruptID string, response any) (string, error) {
	params := map[string]any{
		"interrupt_id": interruptID,
		"response":     response,
	}

	return c.sendCommand(ctx, userID, threadID, "input.respond", params)
}

func (c *protocolClient) sendCommand(ctx context.Context, userID, threadID, method string, params map[string]any) (string, error) {
	var resp commandResponse

	payload := commandEnvelope{
		ID:     1,
		Method: method,
		Params: params,
	}

	if err := c.doJSON(ctx, http.MethodPost, "/threads/"+threadID+"/commands", userID, payload, &resp); err != nil {
		return "", fmt.Errorf("%s: %w", method, err)
	}

	if resp.Type == "error" {
		return "", fmt.Errorf("%w (%s): %s: %s", errProtocolCommandRejected, method, resp.Error, resp.Message)
	}

	runID := stringField(resp.Result, "run_id")
	if runID == "" {
		return "", fmt.Errorf("%w (%s)", errProtocolMissingRunID, method)
	}

	return runID, nil
}

func (c *protocolClient) cancelRun(ctx context.Context, userID, threadID, runID string) error {
	path := fmt.Sprintf("/threads/%s/runs/%s/cancel", threadID, runID)

	return c.doJSON(ctx, http.MethodPost, path, userID, nil, nil)
}

func (c *protocolClient) runStatus(ctx context.Context, userID, threadID, runID string) (string, error) {
	var body struct {
		Status string `json:"status"`
	}

	path := fmt.Sprintf("/threads/%s/runs/%s", threadID, runID)
	if err := c.doJSON(ctx, http.MethodGet, path, userID, nil, &body); err != nil {
		return "", err
	}

	return body.Status, nil
}

func (c *protocolClient) threadState(ctx context.Context, userID, threadID string) (map[string]any, error) {
	var body map[string]any
	if err := c.doJSON(ctx, http.MethodPost, "/threads/"+threadID+"/state", userID, map[string]any{}, &body); err != nil {
		return nil, err
	}

	return body, nil
}

func (c *protocolClient) pendingInterrupts(ctx context.Context, userID, threadID string) ([]pendingInterrupt, error) {
	state, err := c.threadState(ctx, userID, threadID)
	if err != nil {
		return nil, err
	}

	return extractInterruptsFromState(state), nil
}

// streamEvents opens POST /threads/{id}/stream/events and invokes onEnvelope for
// every decoded event frame using GoAgent's WHATWG-compliant pkg/sse reader.
func (c *protocolClient) streamEvents(
	ctx context.Context,
	userID, threadID string,
	channels []string,
	since *int64,
	onEnvelope func(*streamEnvelope) (stop bool, err error),
) error {
	req, err := c.buildStreamRequest(ctx, userID, threadID, channels, since)
	if err != nil {
		return err
	}

	resp, err := c.streamClient.Do(req)
	if err != nil {
		return err
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	if err := checkStatus(resp); err != nil {
		return err
	}

	return readSSEEnvelopes(resp.Body, onEnvelope)
}

func (c *protocolClient) buildStreamRequest(
	ctx context.Context,
	userID, threadID string,
	channels []string,
	since *int64,
) (*http.Request, error) {
	reqBody := map[string]any{"channels": channels}
	if since != nil {
		reqBody["since"] = *since
	}

	rawBody, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("marshal stream request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.config.endpoint("/threads/"+threadID+"/stream/events"), bytes.NewReader(rawBody))
	if err != nil {
		return nil, fmt.Errorf("build stream request: %w", err)
	}

	c.applyHeaders(req, userID, true)

	return req, nil
}

func readSSEEnvelopes(body io.Reader, onEnvelope func(*streamEnvelope) (bool, error)) error {
	readCfg := &sse.ReadConfig{MaxEventSize: _defaultMaxSSEEventSize}

	for evt, readErr := range sse.Read(body, readCfg) {
		if readErr != nil {
			return readErr
		}

		env, ok := decodeEventEnvelope(evt.Data)
		if !ok {
			continue
		}

		stop, cbErr := onEnvelope(&env)
		if cbErr != nil {
			return cbErr
		}

		if stop {
			return nil
		}
	}

	return nil
}

func decodeEventEnvelope(raw string) (streamEnvelope, bool) {
	if raw == "" {
		return streamEnvelope{}, false
	}

	var env streamEnvelope
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		return streamEnvelope{}, false
	}

	if env.Type != "event" {
		return streamEnvelope{}, false
	}

	return env, true
}

func (c *protocolClient) doJSON(ctx context.Context, method, path, userID string, input, output any) (err error) {
	var body io.Reader

	if input != nil {
		raw, marshalErr := json.Marshal(input)
		if marshalErr != nil {
			return fmt.Errorf("marshal request: %w", marshalErr)
		}

		body = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.config.endpoint(path), body)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	c.applyHeaders(req, userID, false)

	resp, err := c.commandClient.Do(req)
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	if err := checkStatus(resp); err != nil {
		return err
	}

	if output == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}

	if err := json.NewDecoder(resp.Body).Decode(output); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}

	return nil
}

func (c *protocolClient) applyHeaders(req *http.Request, userID string, acceptSSE bool) {
	if acceptSSE {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}

	if req.Body != nil && req.Body != http.NoBody {
		req.Header.Set("Content-Type", "application/json")
	}

	for key, value := range c.config.Headers {
		req.Header.Set(key, value)
	}

	if userID != "" && c.config.UserHeader != "" {
		req.Header.Set(c.config.UserHeader, userID)
	}
}

func checkStatus(resp *http.Response) error {
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return nil
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, _maxErrorBodyBytes))
	if err != nil {
		return fmt.Errorf("read error body: %w", err)
	}

	return fmt.Errorf("%w: status %d: %s", errProtocolUnexpectedStatus, resp.StatusCode, string(data))
}

func extractInterruptsFromState(state map[string]any) []pendingInterrupt {
	candidates := collectInterruptCandidates(state)
	seen := make(map[string]struct{}, len(candidates))
	out := make([]pendingInterrupt, 0, len(candidates))

	for _, entry := range candidates {
		id := stringField(entry, "id")
		if id == "" {
			continue
		}

		if _, dup := seen[id]; dup {
			continue
		}

		seen[id] = struct{}{}
		val := entry["value"]
		out = append(out, pendingInterrupt{
			InterruptID: id,
			Value:       val,
			Payload:     val,
		})
	}

	return out
}

func collectInterruptCandidates(state map[string]any) []map[string]any {
	var out []map[string]any

	out = appendMapSlice(out, state["interrupts"])

	tasks, ok := state["tasks"].([]any)
	if !ok {
		return out
	}

	for _, item := range tasks {
		taskMap, ok := item.(map[string]any)
		if !ok {
			continue
		}

		out = appendMapSlice(out, taskMap["interrupts"])
	}

	return out
}

func appendMapSlice(dst []map[string]any, raw any) []map[string]any {
	slice, ok := raw.([]any)
	if !ok {
		return dst
	}

	for _, item := range slice {
		if m, ok := item.(map[string]any); ok {
			dst = append(dst, m)
		}
	}

	return dst
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}

	v, ok := m[key].(string)
	if !ok {
		return ""
	}

	return v
}
