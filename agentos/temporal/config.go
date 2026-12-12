package temporal

import (
	"context"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosstream "github.com/TekkenSteve/GoAgent/agentos/stream"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/streamadapter"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	agentosruntime "github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

// RuntimeConfig configures the default Temporal runtime implementation.
type RuntimeConfig struct {
	TemporalAddress    string
	TemporalNamespace  string
	TemporalTaskQueues TaskQueues
	// NexusEndpoint overrides the default Nexus endpoint name callers use to
	// reach the AgentOS run service. Empty keeps the framework default.
	NexusEndpoint string
	// NexusPeers maps a peer town to the Nexus endpoint that reaches it, so a
	// plan node can run in another town. Empty keeps every node local.
	NexusPeers map[string]string
	// RunBackendResolver lets the worker supervise external-backend runs
	// (HTTP, gRPC, DSH): their signal/control/status then run through a
	// Temporal workflow instead of backend I/O. Optional — embedders that do
	// not expose their run backends keep the direct control path.
	RunBackendResolver BackendResolver
	PostgresURL        string
	PostgresPoolMax    int
	Subscriber         agentosstream.Subscriber
	// Publisher is the data-plane write side one-shot external backends (HTTP /
	// gRPC / temporal_external) mirror their observable lifecycle onto: Start
	// success → RUN_STARTED, a terminal Status → RUN_FINISHED / RUN_ERROR /
	// RUN_CANCELED. Nil degrades external backends to no-op lifecycle
	// publishing — the run still works, its milestones just never reach the bus.
	Publisher agentosstream.Publisher
	// Facts optionally makes every external-backend lifecycle milestone durable
	// at the writer (RUN_STARTED and the terminal event, each with its fact-log
	// publication intent) before it reaches the bus. A persist failure fails
	// the enclosing operation so the platform retries it. Nil leaves
	// external-run milestones on the bus live tail only.
	Facts *streamadapter.MilestoneRecorder
	// Logger reports data-plane publish failures from the external-backend
	// lifecycle adapters. Nil drops those diagnostics.
	Logger                   logger.Interface
	PlanEventPublisher       agentosplan.PlanEventPublisher
	PlanEventSubscriber      agentosplan.PlanEventSubscriber
	ArtifactStore            ArtifactStoreConfig
	TemporalExternalBackends []ExternalBackendConfig
	HTTPBackends             []HTTPBackendConfig
	GRPCBackends             []GRPCBackendConfig
	DSHBackends              []DSHBackendConfig
}

// ExternalBackendConfig configures a temporal_external AgentOS backend.
type ExternalBackendConfig struct {
	Name         string
	TaskQueue    string
	WorkflowType string
	QueryType    string
	Signals      ExternalSignalNames
}

// ExternalSignalNames maps AgentOS signals and controls to external workflow signal names.
type ExternalSignalNames struct {
	Pause    string
	Resume   string
	Cancel   string
	Defaults map[agentoscore.SignalType]string
}

// HTTPBackendConfig configures an HTTP AgentOS backend.
type HTTPBackendConfig struct {
	Name     string
	Endpoint string
	Headers  map[string]string
}

// DSHBackendConfig configures a DeepSeek Harness SDK AgentOS backend.
type DSHBackendConfig struct {
	Name       string
	Command    string
	Profile    string
	Args       []string
	Env        []string
	WorkingDir string
}

// GRPCBackendConfig configures a gRPC AgentOS backend.
type GRPCBackendConfig struct {
	Name      string
	Target    string
	Authority string
	Insecure  bool
	Service   string
	Methods   GRPCMethodNames
}

// GRPCMethodNames maps AgentOS operations to external gRPC unary method names.
type GRPCMethodNames struct {
	Start   string
	Signal  string
	Control string
	Status  string
}

// ArtifactStoreBackend selects the blob store implementation used for large plan artifacts.
type ArtifactStoreBackend string

const (
	// ArtifactStoreBackendLocal stores artifacts on the local filesystem.
	ArtifactStoreBackendLocal ArtifactStoreBackend = "local"
	// ArtifactStoreBackendS3 stores artifacts in an S3-compatible bucket.
	ArtifactStoreBackendS3 ArtifactStoreBackend = "s3"
)

// ArtifactStoreConfig selects the blob store used for large AgentOS plan
// artifacts. Artifact metadata is still stored in the durable plan database.
type ArtifactStoreConfig struct {
	Backend ArtifactStoreBackend
	Local   LocalArtifactStoreConfig
	S3      S3ArtifactStoreConfig
}

// LocalArtifactStoreConfig configures the local filesystem artifact backend.
type LocalArtifactStoreConfig struct {
	Root string
}

// S3ArtifactStoreConfig configures the S3-compatible artifact backend.
type S3ArtifactStoreConfig struct {
	Bucket          string
	Region          string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	ForcePathStyle  bool
}

// RunBackendIndex persists run ownership for Signal/Control/Status routing.
type RunBackendIndex = agentosruntime.RunBackendIndex

type runtimeOptions struct {
	runBackendIndex        RunBackendIndex
	runBackendIndexFactory runtimeRunBackendIndexFactory
	runAttempts            agentosruntime.RunAttemptStore
	runAttemptsFactory     runtimeRunAttemptStoreFactory
	runCommands            agentosruntime.RunCommandStore
	runCommandsFactory     runtimeRunCommandStoreFactory
	runDispatches          agentosruntime.RunDispatchOutbox
	runDispatchesFactory   runtimeRunDispatchOutboxFactory
	backendSelector        RunBackendSelector
}

// RunBackendSelector resolves a backend when RunSpec.Backend is intentionally empty.
type RunBackendSelector interface {
	Select(ctx context.Context, spec *agentos.RunSpec) (agentos.BackendRef, error)
}

// RuntimeOption customizes runtime construction.
type RuntimeOption func(*runtimeOptions)

// WithRunAttempts provides the durable run dispatch record.
func WithRunAttempts(store agentosruntime.RunAttemptStore) RuntimeOption {
	return func(o *runtimeOptions) {
		o.runAttempts = store
	}
}

// WithRunDispatches provides the durable dispatch-intent outbox: the relay
// re-drives accepted runs whose dispatch never settled.
func WithRunDispatches(outbox agentosruntime.RunDispatchOutbox) RuntimeOption {
	return func(o *runtimeOptions) {
		o.runDispatches = outbox
	}
}

// WithRunCommands provides the durable control-intent record.
func WithRunCommands(store agentosruntime.RunCommandStore) RuntimeOption {
	return func(o *runtimeOptions) {
		o.runCommands = store
	}
}

// WithRunBackendIndex provides a durable run -> backend route index.
func WithRunBackendIndex(index RunBackendIndex) RuntimeOption {
	return func(opts *runtimeOptions) {
		opts.runBackendIndex = index
	}
}

// WithRunBackendSelector installs an optional backend policy resolver.
func WithRunBackendSelector(selector RunBackendSelector) RuntimeOption {
	return func(opts *runtimeOptions) {
		opts.backendSelector = selector
	}
}

// WorkerConfig configures registration of GoAgent workflows and activities into
// a Temporal worker.
type WorkerConfig struct {
	TemporalAddress    string
	TemporalNamespace  string
	TemporalTaskQueues TaskQueues
	// NexusEndpoint overrides the default Nexus endpoint name callers use to
	// reach the AgentOS run service. Empty keeps the framework default.
	NexusEndpoint string
	// NexusPeers maps a peer town to the Nexus endpoint that reaches it, so a
	// plan node can run in another town. Empty keeps every node local.
	NexusPeers map[string]string
	// RunBackendResolver lets the worker supervise external-backend runs
	// (HTTP, gRPC, DSH): their signal/control/status then run through a
	// Temporal workflow instead of backend I/O. Optional — embedders that do
	// not expose their run backends keep the direct control path.
	RunBackendResolver BackendResolver
	PostgresURL        string
	PostgresPoolMax    int
	LogLevel           string
	ArtifactStore      ArtifactStoreConfig

	TemporalExternalBackends []ExternalBackendConfig
	HTTPBackends             []HTTPBackendConfig
	GRPCBackends             []GRPCBackendConfig
	DSHBackends              []DSHBackendConfig
	Capabilities             []agentos.Capability
	ArtifactSchemas          []agentos.ArtifactSchema

	// StreamCentrifugo configures the Centrifugo data-plane bus the streaming
	// activities mirror their AG-UI timeline onto — the default transport. Leave
	// empty to degrade the data plane to the in-process memstream bus (fine for
	// a single-machine run, not a production transport). Requires an `agentos`
	// namespace (covering agentos:run:* / agentos:plan:* channels) with
	// history_size/history_ttl on the server so publications carry replayable
	// offsets; the dev default also needs anonymous subscribe + history access.
	StreamCentrifugo StreamCentrifugoConfig
}

// StreamCentrifugoConfig is the data-plane transport for the AG-UI timeline.
// An empty BaseURL degrades the data plane to the in-process memstream bus.
type StreamCentrifugoConfig struct {
	BaseURL string
	APIKey  string
	// EventOutbox enqueues every milestone the projector persists for
	// publication to the run.timeline domain of the fact log — the log-first
	// half of the data plane. It sits with the transport config because the
	// projector store is part of the data plane; enable it exactly when the
	// deployment runs a backbone drainer, otherwise rows pile up undrained.
	EventOutbox bool
}
