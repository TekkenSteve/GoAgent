package temporal_test

import (
	"context"
	"maps"
	"testing"
	"time"

	agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
)

type fakeWorkflowService struct {
	workflowservice.WorkflowServiceClient

	namespaces map[string]bool
	registered []string
}

func (f *fakeWorkflowService) GetSystemInfo(_ context.Context, _ *workflowservice.GetSystemInfoRequest, _ ...grpc.CallOption) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}

func (f *fakeWorkflowService) DescribeNamespace(_ context.Context, req *workflowservice.DescribeNamespaceRequest, _ ...grpc.CallOption) (*workflowservice.DescribeNamespaceResponse, error) {
	if f.namespaces[req.GetNamespace()] {
		return &workflowservice.DescribeNamespaceResponse{}, nil
	}

	return nil, serviceerror.NewNamespaceNotFound(req.GetNamespace())
}

func (f *fakeWorkflowService) RegisterNamespace(_ context.Context, req *workflowservice.RegisterNamespaceRequest, _ ...grpc.CallOption) (*workflowservice.RegisterNamespaceResponse, error) {
	f.namespaces[req.GetNamespace()] = true
	f.registered = append(f.registered, req.GetNamespace())

	return &workflowservice.RegisterNamespaceResponse{}, nil
}

type fakeOperatorService struct {
	operatorservice.OperatorServiceClient

	searchAttrs map[string]enumspb.IndexedValueType
	addedAttrs  []map[string]enumspb.IndexedValueType
	endpoints   map[string]*nexuspb.Endpoint
	createdEPs  []string
}

func (f *fakeOperatorService) ListSearchAttributes(_ context.Context, _ *operatorservice.ListSearchAttributesRequest, _ ...grpc.CallOption) (*operatorservice.ListSearchAttributesResponse, error) {
	cp := make(map[string]enumspb.IndexedValueType, len(f.searchAttrs))
	maps.Copy(cp, f.searchAttrs)

	return &operatorservice.ListSearchAttributesResponse{CustomAttributes: cp}, nil
}

func (f *fakeOperatorService) AddSearchAttributes(_ context.Context, req *operatorservice.AddSearchAttributesRequest, _ ...grpc.CallOption) (*operatorservice.AddSearchAttributesResponse, error) {
	cp := make(map[string]enumspb.IndexedValueType, len(req.GetSearchAttributes()))
	maps.Copy(cp, req.GetSearchAttributes())
	maps.Copy(f.searchAttrs, req.GetSearchAttributes())
	f.addedAttrs = append(f.addedAttrs, cp)

	return &operatorservice.AddSearchAttributesResponse{}, nil
}

func (f *fakeOperatorService) ListNexusEndpoints(_ context.Context, req *operatorservice.ListNexusEndpointsRequest, _ ...grpc.CallOption) (*operatorservice.ListNexusEndpointsResponse, error) {
	var list []*nexuspb.Endpoint
	if ep, ok := f.endpoints[req.GetName()]; ok {
		list = append(list, ep)
	}

	return &operatorservice.ListNexusEndpointsResponse{Endpoints: list}, nil
}

func (f *fakeOperatorService) CreateNexusEndpoint(_ context.Context, req *operatorservice.CreateNexusEndpointRequest, _ ...grpc.CallOption) (*operatorservice.CreateNexusEndpointResponse, error) {
	name := req.GetSpec().GetName()
	f.endpoints[name] = &nexuspb.Endpoint{Spec: req.GetSpec()}
	f.createdEPs = append(f.createdEPs, name)

	return &operatorservice.CreateNexusEndpointResponse{Endpoint: f.endpoints[name]}, nil
}

type fakeBootstrapClient struct {
	client.Client

	wf *fakeWorkflowService
	op *fakeOperatorService
}

func (c *fakeBootstrapClient) WorkflowService() workflowservice.WorkflowServiceClient { return c.wf }

func (c *fakeBootstrapClient) OperatorService() operatorservice.OperatorServiceClient { return c.op }

func TestBootstrapWithClient_IdempotentSetup(t *testing.T) {
	t.Parallel()

	wf := &fakeWorkflowService{namespaces: make(map[string]bool)}
	op := &fakeOperatorService{
		searchAttrs: make(map[string]enumspb.IndexedValueType),
		endpoints:   make(map[string]*nexuspb.Endpoint),
	}
	tc := &fakeBootstrapClient{wf: wf, op: op}

	cfg := agentostemporal.BootstrapConfig{
		Namespace:         "custom-ns",
		NexusEndpointName: "agentos",
		NexusTaskQueue:    "kardcraft-agentos-nexus-v2",
		MaxAttempts:       2,
		RetryInterval:     time.Millisecond,
	}

	// First run creates namespace, canonical search attributes, and Nexus endpoint.
	require.NoError(t, agentostemporal.BootstrapWithClient(t.Context(), tc, &cfg))
	require.Equal(t, []string{"custom-ns"}, wf.registered)
	require.Len(t, op.addedAttrs, 1)
	require.Contains(t, op.addedAttrs[0], agentostemporal.SearchAttrRunID)
	require.Contains(t, op.addedAttrs[0], agentostemporal.SearchAttrLifecycleState)
	require.Equal(t, []string{"agentos"}, op.createdEPs)

	// Second run is a pure no-op (strictly idempotent).
	require.NoError(t, agentostemporal.BootstrapWithClient(t.Context(), tc, &cfg))
	require.Len(t, wf.registered, 1)
	require.Len(t, op.addedAttrs, 1)
	require.Len(t, op.createdEPs, 1)
}
