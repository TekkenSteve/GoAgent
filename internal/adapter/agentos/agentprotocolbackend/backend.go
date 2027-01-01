package agentprotocolbackend

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosstream "github.com/TekkenSteve/GoAgent/agentos/stream"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/streamadapter"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

const (
	_stateRunning      = "running"
	_stateWaitingInput = "waiting_input"
	_stateCompleted    = "completed"
	_stateFailed       = "failed"
	_stateCanceled     = "canceled"
	_statePaused       = "paused"

	_streamResumeBackoff = 500 * time.Millisecond
)

var (
	errRunNotFound             = fmt.Errorf("agent protocol backend: %w", agentoscore.ErrRunNotFound)
	errSubscriberNotConfigured = errors.New("agent protocol backend: event subscriber is not configured")
	errUnsupportedSignal       = fmt.Errorf("agent protocol backend: %w", agentoscore.ErrUnsupportedByBackend)
)

// Backend adapts an Agent Protocol v2 HTTP+SSE server into an AgentOS streaming
// backend. Each run drives a deterministic remote thread, streams token and
// tool events onto the AgentOS bus via PublishWriter, and supports HITL
// interrupt/resume, steer, and cancellation natively.
type Backend struct {
	client     *protocolClient
	subscriber agentosruntime.EventSubscriber
	publisher  agentosstream.Publisher
	facts      *streamadapter.MilestoneRecorder
	logger     logger.Interface
	config     Config

	mu   sync.Mutex
	runs map[string]*runState
}

var _ agentosruntime.AgentBackend = (*Backend)(nil)

type runState struct {
	runID          string
	threadID       string
	remoteThreadID string
	userID         string
	assistantID    string
	baseInput      map[string]any
	metadata       map[string]string
	writer         *streamadapter.PublishWriter
	canceled       atomic.Bool
	activeCancelFn context.CancelFunc

	mu               sync.Mutex
	remoteRunID      string
	pendingInterrupt string
	status           agentos.RunStatus
}

// NewBackend creates an Agent Protocol v2 backend. Publisher and facts are
// optional (nil publisher degrades cleanly to control/status without live bus
// mirroring; nil subscriber makes Subscribe fail explicitly).
func NewBackend(
	httpClient *http.Client,
	subscriber agentosruntime.EventSubscriber,
	publisher agentosstream.Publisher,
	facts *streamadapter.MilestoneRecorder,
	l logger.Interface,
	cfg *Config,
) (*Backend, error) {
	if cfg == nil {
		return nil, fmt.Errorf("%w: agent protocol config is required", agentoscore.ErrInvalidBackendRef)
	}

	resolved := *cfg
	resolved.withDefaults()

	if err := resolved.validate(); err != nil {
		return nil, err
	}

	return &Backend{
		client:     newProtocolClient(httpClient, &resolved),
		subscriber: subscriber,
		publisher:  publisher,
		facts:      facts,
		logger:     l,
		config:     resolved,
		runs:       make(map[string]*runState),
	}, nil
}

// Start opens a remote Agent Protocol turn on a deterministic thread and spawns
// a detached SSE consumer publishing live deltas and durable milestones.
func (b *Backend) Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	if err := b.validateStartSpec(spec); err != nil {
		return agentos.RunStatus{}, err
	}

	state := b.newRunState(spec)
	inputPayload, runContext := extractTurnInput(spec)

	if err := b.writeEvent(ctx, state, &entity.AgentRunStartEvent{
		BaseEvent: entity.BaseEvent{
			Source:      entity.SourceAgent,
			Phase:       entity.PhaseStart,
			ContentType: entity.ContentStatus,
		},
		AgentName:    b.config.Name,
		InputSummary: spec.UserMessage,
	}); err != nil {
		return agentos.RunStatus{}, err
	}

	remoteRunID, err := b.client.runStart(
		ctx,
		state.userID,
		state.remoteThreadID,
		state.assistantID,
		inputPayload,
		runContext,
		state.metadata,
	)
	if err != nil {
		b.publishFailure(ctx, state, fmt.Sprintf("agent protocol run.start failed: %v", err))

		return agentos.RunStatus{}, fmt.Errorf("agent protocol backend - start: %w", err)
	}

	state.mu.Lock()
	state.remoteRunID = remoteRunID
	state.mu.Unlock()

	b.mu.Lock()
	b.runs[spec.RunID] = state
	b.mu.Unlock()

	b.launchStream(context.WithoutCancel(ctx), state, remoteRunID)

	return agentos.RunStatus{
		RunID:          spec.RunID,
		LifecycleState: _stateRunning,
		UpdatedAt:      time.Now().UTC(),
	}, nil
}

// Signal delivers a user message to an active or waiting run (answering a
// pending HITL interrupt, steering an active run, or starting a follow-up turn).
func (b *Backend) Signal(ctx context.Context, runID string, signal *agentoscore.Signal) error {
	if runID == "" {
		return fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if signal == nil || signal.Type == "" {
		return fmt.Errorf("%w: signal type is required", agentoscore.ErrInvalidSignal)
	}

	if signal.Type != agentoscore.SignalUserMessage {
		return fmt.Errorf("%w: unsupported signal type %q", errUnsupportedSignal, signal.Type)
	}

	state, ok := b.getRun(runID)
	if !ok {
		return fmt.Errorf("%w: %s", errRunNotFound, runID)
	}

	return b.handleUserMessageSignal(ctx, state, signal)
}

func (b *Backend) handleUserMessageSignal(ctx context.Context, state *runState, signal *agentoscore.Signal) error {
	content := extractSignalText(signal)
	deliveryMode := stringField(signal.Payload, "delivery_mode")

	state.mu.Lock()
	pendingID := state.pendingInterrupt
	prevRemoteRunID := state.remoteRunID
	prevCancel := state.activeCancelFn
	state.mu.Unlock()

	newRemoteRunID, err := b.dispatchSignalTurn(ctx, state, deliveryMode, pendingID, prevRemoteRunID, prevCancel, content)
	if err != nil {
		return fmt.Errorf("agent protocol backend - signal: %w", err)
	}

	state.mu.Lock()
	state.pendingInterrupt = ""
	state.remoteRunID = newRemoteRunID
	state.status = agentos.RunStatus{
		RunID:          state.runID,
		LifecycleState: _stateRunning,
		UpdatedAt:      time.Now().UTC(),
	}
	state.mu.Unlock()

	b.launchStream(context.WithoutCancel(ctx), state, newRemoteRunID)

	return nil
}

func (b *Backend) dispatchSignalTurn(
	ctx context.Context,
	state *runState,
	deliveryMode, pendingID, prevRemoteRunID string,
	prevCancel context.CancelFunc,
	content string,
) (string, error) {
	if strings.EqualFold(deliveryMode, "steer") {
		if prevCancel != nil {
			prevCancel()
		}

		b.bestEffortCancelRemote(ctx, state.userID, state.remoteThreadID, prevRemoteRunID)

		nextInput := cloneInputWithQuery(state.baseInput, content)

		return b.client.runStart(ctx, state.userID, state.remoteThreadID, state.assistantID, nextInput, nil, state.metadata)
	}

	if pendingID != "" {
		return b.client.inputRespond(ctx, state.userID, state.remoteThreadID, pendingID, content)
	}

	nextInput := cloneInputWithQuery(state.baseInput, content)

	return b.client.runStart(ctx, state.userID, state.remoteThreadID, state.assistantID, nextInput, nil, state.metadata)
}

// Control applies cancel, pause, or resume lifecycle intents.
func (b *Backend) Control(ctx context.Context, runID string, control *agentoscore.ControlRequest) error {
	if runID == "" {
		return fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if err := agentoscore.ValidateControlRequest(control); err != nil {
		return err
	}

	state, ok := b.getRun(runID)
	if !ok {
		return fmt.Errorf("%w: %s", errRunNotFound, runID)
	}

	reason := control.Metadata["reason"]

	switch control.Operation {
	case agentoscore.ControlCancel:
		b.cancelActiveRun(ctx, state, reason)

		return nil
	case agentoscore.ControlPause:
		b.setPaused(state, true, reason)

		return nil
	case agentoscore.ControlResume:
		b.setPaused(state, false, reason)

		return nil
	default:
		return fmt.Errorf("%w: unsupported control operation %q", agentoscore.ErrUnsupportedByBackend, control.Operation)
	}
}

func (b *Backend) cancelActiveRun(ctx context.Context, state *runState, reason string) {
	state.canceled.Store(true)

	state.mu.Lock()
	remoteRunID := state.remoteRunID
	cancelFn := state.activeCancelFn
	state.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}

	b.bestEffortCancelRemote(ctx, state.userID, state.remoteThreadID, remoteRunID)

	if err := b.writeEvent(ctx, state, &entity.AgentRunCanceledEvent{
		BaseEvent: entity.BaseEvent{
			Source:      entity.SourceAgent,
			Phase:       entity.PhaseFinish,
			ContentType: entity.ContentStatus,
		},
	}); err != nil {
		b.logError(err)
	}

	b.setTerminalStatus(ctx, state, _stateCanceled, reason)
}

func (b *Backend) setPaused(state *runState, paused bool, reason string) {
	state.mu.Lock()
	defer state.mu.Unlock()

	if paused {
		state.status.LifecycleState = _statePaused
		state.status.Reason = reason
		state.status.UpdatedAt = time.Now().UTC()

		return
	}

	if state.status.LifecycleState == _statePaused {
		state.status.LifecycleState = _stateRunning
		state.status.UpdatedAt = time.Now().UTC()
	}
}

func (b *Backend) bestEffortCancelRemote(ctx context.Context, userID, remoteThreadID, remoteRunID string) {
	if remoteRunID == "" {
		return
	}

	if err := b.client.cancelRun(ctx, userID, remoteThreadID, remoteRunID); err != nil {
		b.logError(fmt.Errorf("agent protocol backend: cancel remote run %s: %w", remoteRunID, err))
	}
}

// Status returns the current lifecycle view for the run.
func (b *Backend) Status(_ context.Context, runID string) (agentos.RunStatus, error) {
	if runID == "" {
		return agentos.RunStatus{}, fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	state, ok := b.getRun(runID)
	if !ok {
		return agentos.RunStatus{}, fmt.Errorf("%w: %s", errRunNotFound, runID)
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	return state.status, nil
}

// Subscribe attaches to the shared AgentOS event stream for the run.
func (b *Backend) Subscribe(ctx context.Context, scope agentoscore.StreamScope) (agentoscore.Subscription, error) {
	if b.subscriber == nil {
		return nil, errSubscriberNotConfigured
	}

	return b.subscriber.SubscribeAgentOS(ctx, scope)
}

// Capabilities reports Agent Protocol backend capabilities.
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

func (b *Backend) launchStream(ctx context.Context, state *runState, remoteRunID string) {
	streamCtx, cancel := context.WithCancel(ctx)

	state.mu.Lock()
	state.activeCancelFn = cancel
	state.mu.Unlock()

	go b.consumeTurn(streamCtx, state, remoteRunID)
}

type streamAttemptResult struct {
	cursor   *int64
	terminal string
	pending  []pendingInterrupt
}

func (b *Backend) consumeTurn(ctx context.Context, state *runState, remoteRunID string) {
	res := &streamAttemptResult{}

	for attempt := 0; attempt <= b.config.StreamResumeAttempts; attempt++ {
		if b.isStopped(ctx, state) {
			return
		}

		streamErr := b.drainStreamOnce(ctx, state, res)
		if res.terminal != "" {
			break
		}

		if b.isStopped(ctx, state) {
			return
		}

		b.logStreamDrop(streamErr)

		if attempt < b.config.StreamResumeAttempts && !sleepRetry(ctx, _streamResumeBackoff*time.Duration(attempt+1)) {
			return
		}
	}

	b.finalizeTurn(ctx, state, remoteRunID, res.terminal, res.pending)
}

func (b *Backend) isStopped(ctx context.Context, state *runState) bool {
	return ctx.Err() != nil || state.canceled.Load()
}

func (b *Backend) logStreamDrop(err error) {
	if err != nil && b.logger != nil {
		b.logger.Warn("agent protocol stream dropped; reconnecting: %v", err)
	}
}

func (b *Backend) drainStreamOnce(ctx context.Context, state *runState, res *streamAttemptResult) error {
	channels := []string{"messages", "tools", "input", "lifecycle"}

	return b.client.streamEvents(ctx, state.userID, state.remoteThreadID, channels, res.cursor, func(env *streamEnvelope) (bool, error) {
		if env.Seq > 0 {
			seq := env.Seq
			res.cursor = &seq
		}

		done, term, reqs, err := b.absorbEnvelope(ctx, state, env)
		if len(reqs) > 0 {
			res.pending = append(res.pending, reqs...)
		}

		if err != nil {
			return true, err
		}

		if done {
			res.terminal = term

			return true, nil
		}

		return false, nil
	})
}

func sleepRetry(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (b *Backend) absorbEnvelope(
	ctx context.Context,
	state *runState,
	env *streamEnvelope,
) (done bool, terminal string, reqs []pendingInterrupt, err error) {
	switch env.Method {
	case _methodMessages:
		for _, ev := range mapMessageEnvelope(env) {
			if writeErr := b.writeEvent(ctx, state, ev); writeErr != nil {
				return false, "", nil, writeErr
			}
		}

		return false, "", nil, nil
	case _methodInputRequested:
		return false, "", parseInputRequested(env), nil
	case _methodLifecycle:
		term := parseLifecycleTerminal(env)
		if term != "" {
			return true, term, nil, nil
		}

		return false, "", nil, nil
	default:
		return false, "", nil, nil
	}
}

func (b *Backend) finalizeTurn(
	ctx context.Context,
	state *runState,
	remoteRunID, terminalStatus string,
	pending []pendingInterrupt,
) {
	if state.canceled.Load() {
		return
	}

	status, resolvedPending := b.resolveTurnOutcome(ctx, state, remoteRunID, terminalStatus, pending)

	if len(resolvedPending) > 0 {
		b.parkOnInterrupt(ctx, state, resolvedPending)

		return
	}

	if status != "success" {
		b.publishFailure(ctx, state, fmt.Sprintf("agent protocol run ended with status %q", status))

		return
	}

	b.publishThreadState(ctx, state)

	if err := b.writeEvent(ctx, state, &entity.AgentRunFinishEvent{
		BaseEvent: entity.BaseEvent{
			Source:      entity.SourceAgent,
			Phase:       entity.PhaseFinish,
			ContentType: entity.ContentStatus,
		},
		FinishReason: "completed",
	}); err != nil {
		b.logError(err)
		b.setTerminalStatus(ctx, state, _stateFailed, err.Error())

		return
	}

	b.setTerminalStatus(ctx, state, _stateCompleted, "")
}

func (b *Backend) resolveTurnOutcome(
	ctx context.Context,
	state *runState,
	remoteRunID, terminalStatus string,
	pending []pendingInterrupt,
) (string, []pendingInterrupt) {
	status := terminalStatus
	if status == "" && remoteRunID != "" {
		if polled, err := b.client.runStatus(ctx, state.userID, state.remoteThreadID, remoteRunID); err == nil {
			status = polled
		}
	}

	if len(pending) == 0 && status == "interrupted" {
		if fetched, err := b.client.pendingInterrupts(ctx, state.userID, state.remoteThreadID); err == nil {
			pending = fetched
		}
	}

	return status, pending
}

func (b *Backend) parkOnInterrupt(ctx context.Context, state *runState, pending []pendingInterrupt) {
	prompt := interruptPrompt(pending)
	if err := b.writeEvent(ctx, state, &entity.InterruptEvent{
		BaseEvent: entity.BaseEvent{
			Source:      entity.SourceSystem,
			Phase:       entity.PhaseFinish,
			ContentType: entity.ContentStatus,
		},
		Reason:             prompt,
		InterruptedEventID: pending[0].InterruptID,
	}); err != nil {
		b.logError(err)
	}

	state.mu.Lock()
	state.pendingInterrupt = pending[0].InterruptID
	state.status = agentos.RunStatus{
		RunID:          state.runID,
		LifecycleState: _stateWaitingInput,
		Reason:         prompt,
		UpdatedAt:      time.Now().UTC(),
	}
	state.mu.Unlock()
}

func (b *Backend) publishThreadState(ctx context.Context, state *runState) {
	threadState, err := b.client.threadState(ctx, state.userID, state.remoteThreadID)
	if err != nil {
		return
	}

	values, ok := threadState["values"]
	if !ok || values == nil {
		return
	}

	if writeErr := b.writeEvent(ctx, state, &entity.StateDeltaEvent{
		BaseEvent: entity.BaseEvent{
			Source:      entity.SourceSystem,
			Phase:       entity.PhaseFinish,
			ContentType: entity.ContentState,
		},
		Key:   "thread_state",
		Value: values,
	}); writeErr != nil {
		b.logError(writeErr)
	}
}

func (b *Backend) validateStartSpec(spec *agentos.RunSpec) error {
	if spec == nil {
		return fmt.Errorf("%w: run spec is required", agentoscore.ErrInvalidRunSpec)
	}

	if spec.RunID == "" {
		return fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if spec.Backend != b.config.Ref() {
		return fmt.Errorf(
			"%w: run backend %s/%s does not match agent protocol backend %s/%s",
			agentoscore.ErrInvalidBackendRef,
			spec.Backend.Kind,
			spec.Backend.Name,
			b.config.Ref().Kind,
			b.config.Ref().Name,
		)
	}

	return nil
}

func (b *Backend) newRunState(spec *agentos.RunSpec) *runState {
	threadSeed := spec.ThreadID
	if threadSeed == "" {
		threadSeed = spec.RunID
	}

	writer := b.newPublishWriter(spec)
	taskType := stringField(spec.Input, "task_type")
	baseInput, _ := extractTurnInput(spec)
	meta := make(map[string]string, len(spec.Metadata))
	maps.Copy(meta, spec.Metadata)

	return &runState{
		runID:          spec.RunID,
		threadID:       spec.ThreadID,
		remoteThreadID: deterministicThreadID(threadSeed),
		userID:         spec.AccountID,
		assistantID:    b.config.assistantIDFor(taskType),
		baseInput:      baseInput,
		metadata:       meta,
		writer:         writer,
		status: agentos.RunStatus{
			RunID:          spec.RunID,
			LifecycleState: _stateRunning,
			UpdatedAt:      time.Now().UTC(),
		},
	}
}

func (b *Backend) newPublishWriter(spec *agentos.RunSpec) *streamadapter.PublishWriter {
	if b.publisher == nil {
		return nil
	}

	handle := streamadapter.HandleForRun(spec.AccountID, spec.RunID)
	writer := streamadapter.NewPublishWriter(b.publisher, handle, spec.ThreadID, spec.RunID, b.logger)

	if b.facts != nil {
		writer = writer.WithFacts(b.facts)
	}

	return writer
}

func (b *Backend) getRun(runID string) (*runState, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	state, ok := b.runs[runID]

	return state, ok
}

func (b *Backend) writeEvent(ctx context.Context, state *runState, event entity.StreamEvent) error {
	if state.writer == nil {
		return nil
	}

	if err := state.writer.WriteEvent(ctx, event); err != nil {
		return fmt.Errorf("agent protocol backend: fact %s: %w", event.EventType(), err)
	}

	return nil
}

func (b *Backend) publishFailure(ctx context.Context, state *runState, reason string) {
	if err := b.writeEvent(ctx, state, agentErrorEvent(reason)); err != nil {
		b.logError(err)
	}

	b.setTerminalStatus(ctx, state, _stateFailed, reason)
}

func (b *Backend) setTerminalStatus(ctx context.Context, state *runState, lifecycle, reason string) {
	if state.writer != nil {
		if err := state.writer.Flush(ctx); err != nil {
			b.logError(err)

			lifecycle = _stateFailed
		}
	}

	state.mu.Lock()
	state.status = agentos.RunStatus{
		RunID:          state.runID,
		LifecycleState: lifecycle,
		Reason:         reason,
		UpdatedAt:      time.Now().UTC(),
	}
	state.mu.Unlock()
}

func (b *Backend) logError(err error) {
	if b.logger != nil {
		b.logger.Error(err)
	}
}

func extractTurnInput(spec *agentos.RunSpec) (input, runCtx map[string]any) {
	input = make(map[string]any, len(spec.Input)+1)

	for k, v := range spec.Input {
		if k == "context" {
			if ctxMap, ok := v.(map[string]any); ok {
				runCtx = ctxMap

				continue
			}
		}

		input[k] = v
	}

	if spec.UserMessage != "" {
		if _, exists := input["query"]; !exists {
			input["query"] = spec.UserMessage
		}
	}

	return input, runCtx
}

func extractSignalText(signal *agentoscore.Signal) string {
	for _, key := range []string{"content", "message", "text", "query", "response"} {
		if val := strings.TrimSpace(stringField(signal.Payload, key)); val != "" {
			return val
		}
	}

	return ""
}

func cloneInputWithQuery(base map[string]any, query string) map[string]any {
	out := make(map[string]any, len(base)+1)
	maps.Copy(out, base)

	if query != "" {
		out["query"] = query
	}

	return out
}
