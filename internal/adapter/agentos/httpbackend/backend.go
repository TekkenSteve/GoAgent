// Package httpbackend implements an AgentOS backend over HTTP.
package httpbackend

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosruntime "github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
)

const _defaultHTTPBackendTimeout = 30 * time.Second

var (
	errHTTPBackendSubscriberNotConfigured = errors.New("http backend: event subscriber is not configured")
	errHTTPBackendUnexpectedStatus        = errors.New("http backend: unexpected status")
)

// Backend adapts a remote HTTP agent runtime to AgentOS.
type Backend struct {
	client     *http.Client
	subscriber agentosruntime.EventSubscriber
	lifecycle  agentosruntime.LifecyclePublisher
	config     Config
}

// NewBackend creates an HTTP backend.
func NewBackend(client *http.Client, subscriber agentosruntime.EventSubscriber, lifecycle agentosruntime.LifecyclePublisher, config Config) (*Backend, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}

	if client == nil {
		client = &http.Client{Timeout: _defaultHTTPBackendTimeout}
	}

	return &Backend{
		client:     client,
		subscriber: subscriber,
		lifecycle:  lifecycle,
		config:     config,
	}, nil
}

// Start starts a remote HTTP agent run.
func (b *Backend) Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	if spec == nil {
		return agentos.RunStatus{}, fmt.Errorf("%w: run spec is required", agentoscore.ErrInvalidRunSpec)
	}

	if spec.RunID == "" {
		return agentos.RunStatus{}, fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if spec.Backend != b.config.Ref() {
		return agentos.RunStatus{}, fmt.Errorf(
			"%w: run backend %s/%s does not match http backend %s/%s",
			agentoscore.ErrInvalidBackendRef,
			spec.Backend.Kind,
			spec.Backend.Name,
			b.config.Ref().Kind,
			b.config.Ref().Name,
		)
	}

	var status agentos.RunStatus
	if err := b.doJSON(ctx, http.MethodPost, "/runs", startRequestFromSpec(spec), &status); err != nil {
		return agentos.RunStatus{}, fmt.Errorf("http backend - start: %w", err)
	}

	if status.RunID == "" {
		status.RunID = spec.RunID
	}

	if err := b.publishStarted(ctx, spec, &status); err != nil {
		return agentos.RunStatus{}, err
	}

	return status, nil
}

// Signal sends a business signal to a remote HTTP agent run.
func (b *Backend) Signal(ctx context.Context, runID string, signal *agentoscore.Signal) error {
	if runID == "" {
		return fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if signal == nil {
		return fmt.Errorf("%w: signal is required", agentoscore.ErrInvalidSignal)
	}

	if signal.Type == "" {
		return fmt.Errorf("%w: type is required", agentoscore.ErrInvalidSignal)
	}

	if err := b.doJSON(ctx, http.MethodPost, "/runs/"+runID+"/signals", signalRequestFromSignal(signal), nil); err != nil {
		return fmt.Errorf("http backend - signal: %w", err)
	}

	return nil
}

// Control sends a lifecycle control operation to a remote HTTP agent run.
func (b *Backend) Control(ctx context.Context, runID string, control *agentoscore.ControlRequest) error {
	if runID == "" {
		return fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if err := agentoscore.ValidateControlRequest(control); err != nil {
		return err
	}

	if err := b.doJSON(ctx, http.MethodPost, "/runs/"+runID+"/control", controlRequestFromControl(control), nil); err != nil {
		return fmt.Errorf("http backend - control: %w", err)
	}

	return nil
}

// Status returns remote HTTP agent run status.
func (b *Backend) Status(ctx context.Context, runID string) (agentos.RunStatus, error) {
	if runID == "" {
		return agentos.RunStatus{}, fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	var status agentos.RunStatus
	if err := b.doJSON(ctx, http.MethodGet, "/runs/"+runID+"/status", nil, &status); err != nil {
		return agentos.RunStatus{}, fmt.Errorf("http backend - status: %w", err)
	}

	if status.RunID == "" {
		status.RunID = runID
	}

	if err := b.publishStatus(ctx, runID, &status); err != nil {
		return agentos.RunStatus{}, err
	}

	return status, nil
}

// Subscribe returns the shared AgentOS event stream for the run.
func (b *Backend) Subscribe(ctx context.Context, scope agentoscore.StreamScope) (agentoscore.Subscription, error) {
	if b.subscriber == nil {
		return nil, errHTTPBackendSubscriberNotConfigured
	}

	return b.subscriber.SubscribeAgentOS(ctx, scope)
}

// Capabilities reports baseline HTTP backend features.
func (b *Backend) Capabilities() agentosruntime.BackendCapabilities {
	return agentosruntime.BackendCapabilities{
		SupportsSignal:            true,
		SupportsSignalUserMessage: true,
		SupportsPause:             true,
		SupportsResume:            true,
		SupportsCancel:            true,
		SupportsStreaming:         b.subscriber != nil,
	}
}

// publishStarted mirrors a successful Start onto the data plane. A nil
// lifecycle adapter (unwired backend) degrades to a no-op. The error means the
// RUN_STARTED milestone could not be made durable and the caller must fail.
func (b *Backend) publishStarted(ctx context.Context, spec *agentos.RunSpec, status *agentos.RunStatus) error {
	if b.lifecycle == nil {
		return nil
	}

	return b.lifecycle.PublishStarted(ctx, spec, status)
}

// publishStatus mirrors a Status observation onto the data plane, publishing
// the run's terminal milestone once the remote reports one. The error
// semantics match publishStarted.
func (b *Backend) publishStatus(ctx context.Context, runID string, status *agentos.RunStatus) error {
	if b.lifecycle == nil {
		return nil
	}

	return b.lifecycle.PublishStatus(ctx, runID, status)
}

const maxResponseBodySize = 4096

func checkHTTPResponse(resp *http.Response) error {
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return nil
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodySize))
	if err != nil {
		return fmt.Errorf("read response body: %w", err)
	}

	return fmt.Errorf("%w: status %d: %s", errHTTPBackendUnexpectedStatus, resp.StatusCode, string(data))
}

func (b *Backend) doJSON(ctx context.Context, method, path string, input, output any) (err error) {
	body, err := jsonBody(input)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, method, b.config.endpoint(path), body)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	applyJSONHeaders(req, b.config.Headers)

	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	if err := checkHTTPResponse(resp); err != nil {
		return err
	}

	return decodeJSONResponse(resp, output)
}

func jsonBody(input any) (io.Reader, error) {
	if input == nil {
		return nil, nil
	}

	data, err := json.Marshal(input)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	return bytes.NewReader(data), nil
}

func applyJSONHeaders(req *http.Request, headers map[string]string) {
	req.Header.Set("Accept", "application/json")

	if req.Body != nil && req.Body != http.NoBody {
		req.Header.Set("Content-Type", "application/json")
	}

	for key, value := range headers {
		req.Header.Set(key, value)
	}
}

func decodeJSONResponse(resp *http.Response, output any) error {
	if output == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}

	if err := json.NewDecoder(resp.Body).Decode(output); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}

	return nil
}
