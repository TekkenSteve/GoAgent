package temporal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	agentfwconfig "github.com/TekkenSteve/GoAgent/internal/temporal/config"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	_defaultBootstrapAddress       = "temporal:7233"
	_defaultBootstrapNamespace     = "default"
	_defaultBootstrapRetention     = 72 * time.Hour
	_defaultBootstrapMaxAttempts   = 30
	_defaultBootstrapRetryInterval = 2 * time.Second
	_defaultBootstrapRPCTimeout    = 10 * time.Second
)

var (
	// ErrTemporalBootstrapAddressRequired reports an empty Temporal address in BootstrapConfig.
	ErrTemporalBootstrapAddressRequired = errors.New("agentos temporal bootstrap: address is required")
	// ErrTemporalBootstrapUnhealthy reports that Temporal did not become reachable within the retry budget.
	ErrTemporalBootstrapUnhealthy = errors.New("agentos temporal bootstrap: temporal server did not become healthy")
)

// BootstrapConfig configures idempotent Temporal cluster setup for AgentOS:
// namespace creation, canonical goagent.* search attributes, and Nexus endpoint routing.
type BootstrapConfig struct {
	Address           string
	Namespace         string
	Retention         time.Duration
	NexusEndpointName string
	NexusTaskQueue    string
	SkipNexus         bool
	MaxAttempts       int
	RetryInterval     time.Duration
}

// RequiredSearchAttributes returns the canonical custom visibility search
// attributes every AgentOS Temporal deployment must register.
func RequiredSearchAttributes() map[string]enumspb.IndexedValueType {
	return map[string]enumspb.IndexedValueType{
		SearchAttrRunID:          enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		SearchAttrLifecycleState: enumspb.INDEXED_VALUE_TYPE_KEYWORD,
	}
}

func (c *BootstrapConfig) withDefaults() BootstrapConfig {
	var out BootstrapConfig
	if c != nil {
		out = *c
	}

	out.Address = strings.TrimSpace(out.Address)
	out.Namespace = strings.TrimSpace(out.Namespace)
	out.NexusEndpointName = strings.TrimSpace(out.NexusEndpointName)
	out.NexusTaskQueue = strings.TrimSpace(out.NexusTaskQueue)

	if out.Address == "" {
		out.Address = _defaultBootstrapAddress
	}

	if out.Namespace == "" {
		out.Namespace = _defaultBootstrapNamespace
	}

	if out.Retention <= 0 {
		out.Retention = _defaultBootstrapRetention
	}

	if out.NexusEndpointName == "" {
		out.NexusEndpointName = agentfwconfig.DefaultNexusEndpoint
	}

	if out.NexusTaskQueue == "" {
		out.NexusTaskQueue = DefaultTaskQueues().Nexus
	}

	if out.MaxAttempts <= 0 {
		out.MaxAttempts = _defaultBootstrapMaxAttempts
	}

	if out.RetryInterval <= 0 {
		out.RetryInterval = _defaultBootstrapRetryInterval
	}

	return out
}

// BootstrapTemporal waits for Temporal to become healthy and idempotently
// registers the AgentOS namespace, canonical goagent.* search attributes, and
// optional Nexus run-control endpoint.
func BootstrapTemporal(ctx context.Context, cfg *BootstrapConfig) error {
	resolved := cfg.withDefaults()
	if resolved.Address == "" {
		return ErrTemporalBootstrapAddressRequired
	}

	tc, err := dialBootstrapClient(ctx, &resolved)
	if err != nil {
		return err
	}
	defer tc.Close()

	return BootstrapWithClient(ctx, tc, &resolved)
}

// BootstrapWithClient runs the idempotent AgentOS bootstrap sequence against an
// existing Temporal client (used by BootstrapTemporal and tests).
func BootstrapWithClient(ctx context.Context, tc client.Client, cfg *BootstrapConfig) error {
	resolved := cfg.withDefaults()

	if err := waitTemporalReady(ctx, tc.WorkflowService(), resolved.MaxAttempts, resolved.RetryInterval); err != nil {
		return err
	}

	if err := ensureNamespace(ctx, tc.WorkflowService(), resolved.Namespace, resolved.Retention); err != nil {
		return err
	}

	if err := ensureSearchAttributes(ctx, tc.OperatorService(), resolved.Namespace, RequiredSearchAttributes()); err != nil {
		return err
	}

	if resolved.SkipNexus {
		return nil
	}

	return ensureNexusEndpoint(
		ctx,
		tc.OperatorService(),
		resolved.NexusEndpointName,
		resolved.Namespace,
		resolved.NexusTaskQueue,
	)
}

func dialBootstrapClient(ctx context.Context, cfg *BootstrapConfig) (client.Client, error) {
	var lastErr error

	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		tc, err := client.NewLazyClient(client.Options{
			HostPort:  cfg.Address,
			Namespace: cfg.Namespace,
		})
		if err != nil {
			lastErr = err
		} else {
			healthErr := probeSystemInfo(ctx, tc.WorkflowService())
			if healthErr == nil {
				return tc, nil
			}

			lastErr = healthErr

			tc.Close()
		}

		if attempt == cfg.MaxAttempts {
			break
		}

		if err := sleepWithContext(ctx, cfg.RetryInterval); err != nil {
			return nil, err
		}
	}

	return nil, fmt.Errorf("%w (%s): %w", ErrTemporalBootstrapUnhealthy, cfg.Address, lastErr)
}

func waitTemporalReady(ctx context.Context, wf workflowservice.WorkflowServiceClient, maxAttempts int, interval time.Duration) error {
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := probeSystemInfo(ctx, wf)
		if err == nil {
			return nil
		}

		lastErr = err

		if attempt == maxAttempts {
			break
		}

		if err := sleepWithContext(ctx, interval); err != nil {
			return err
		}
	}

	return fmt.Errorf("%w: %w", ErrTemporalBootstrapUnhealthy, lastErr)
}

func probeSystemInfo(ctx context.Context, wf workflowservice.WorkflowServiceClient) error {
	callCtx, cancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer cancel()

	_, err := wf.GetSystemInfo(callCtx, &workflowservice.GetSystemInfoRequest{})

	return err
}

func ensureNamespace(ctx context.Context, wf workflowservice.WorkflowServiceClient, namespace string, retention time.Duration) error {
	callCtx, cancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer cancel()

	_, err := wf.DescribeNamespace(callCtx, &workflowservice.DescribeNamespaceRequest{
		Namespace: namespace,
	})
	if err == nil {
		return nil
	}

	var notFound *serviceerror.NamespaceNotFound
	if !errors.As(err, &notFound) {
		return fmt.Errorf("describe namespace %q: %w", namespace, err)
	}

	regCtx, regCancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer regCancel()

	_, regErr := wf.RegisterNamespace(regCtx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(retention),
	})
	if regErr != nil {
		var alreadyExists *serviceerror.NamespaceAlreadyExists
		if errors.As(regErr, &alreadyExists) {
			return nil
		}

		return fmt.Errorf("register namespace %q: %w", namespace, regErr)
	}

	return nil
}

func ensureSearchAttributes(
	ctx context.Context,
	op operatorservice.OperatorServiceClient,
	namespace string,
	desired map[string]enumspb.IndexedValueType,
) error {
	listCtx, cancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer cancel()

	resp, err := op.ListSearchAttributes(listCtx, &operatorservice.ListSearchAttributesRequest{
		Namespace: namespace,
	})
	if err != nil {
		return fmt.Errorf("list search attributes for namespace %q: %w", namespace, err)
	}

	missing := make(map[string]enumspb.IndexedValueType)
	existing := resp.GetCustomAttributes()

	for name, valType := range desired {
		if _, ok := existing[name]; !ok {
			missing[name] = valType
		}
	}

	if len(missing) == 0 {
		return nil
	}

	addCtx, addCancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer addCancel()

	if _, addErr := op.AddSearchAttributes(addCtx, &operatorservice.AddSearchAttributesRequest{
		Namespace:        namespace,
		SearchAttributes: missing,
	}); addErr != nil {
		var alreadyExists *serviceerror.AlreadyExists
		if errors.As(addErr, &alreadyExists) {
			return nil
		}

		return fmt.Errorf("add search attributes for namespace %q: %w", namespace, addErr)
	}

	return nil
}

func ensureNexusEndpoint(
	ctx context.Context,
	op operatorservice.OperatorServiceClient,
	endpointName, namespace, taskQueue string,
) error {
	listCtx, cancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer cancel()

	resp, err := op.ListNexusEndpoints(listCtx, &operatorservice.ListNexusEndpointsRequest{
		Name: endpointName,
	})
	if err != nil {
		return fmt.Errorf("list nexus endpoints (%q): %w", endpointName, err)
	}

	for _, ep := range resp.GetEndpoints() {
		if ep.GetSpec().GetName() == endpointName {
			return nil
		}
	}

	createCtx, createCancel := context.WithTimeout(ctx, _defaultBootstrapRPCTimeout)
	defer createCancel()

	if _, createErr := op.CreateNexusEndpoint(createCtx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpointName,
			Target: &nexuspb.EndpointTarget{
				Variant: &nexuspb.EndpointTarget_Worker_{
					Worker: &nexuspb.EndpointTarget_Worker{
						Namespace: namespace,
						TaskQueue: taskQueue,
					},
				},
			},
		},
	}); createErr != nil {
		var alreadyExists *serviceerror.AlreadyExists
		if errors.As(createErr, &alreadyExists) {
			return nil
		}

		return fmt.Errorf("create nexus endpoint %q: %w", endpointName, createErr)
	}

	return nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
