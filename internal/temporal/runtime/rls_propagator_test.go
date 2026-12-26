package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

type capturedRLSScope struct {
	AccountID string
	HasTenant bool
	System    bool
}

func captureRLSActivity(ctx context.Context) (capturedRLSScope, error) {
	accountID, hasTenant := postgres.TenantAccountFromContext(ctx)

	return capturedRLSScope{
		AccountID: accountID,
		HasTenant: hasTenant,
		System:    postgres.IsSystemTenant(ctx),
	}, nil
}

func captureRLSWorkflow(ctx workflow.Context) (capturedRLSScope, error) {
	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	})

	var captured capturedRLSScope
	if err := workflow.ExecuteActivity(actCtx, captureRLSActivity).Get(ctx, &captured); err != nil {
		return capturedRLSScope{}, err
	}

	return captured, nil
}

func TestTenantRLSPropagatorCarriesScopeToWorkflowActivities(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		ctx  context.Context
		want capturedRLSScope
	}{
		{
			name: "tenant account propagates to activity",
			ctx:  postgres.WithTenantAccount(context.Background(), "acct-alpha"),
			want: capturedRLSScope{AccountID: "acct-alpha", HasTenant: true},
		},
		{
			name: "system mode propagates to activity",
			ctx:  postgres.WithSystemTenant(context.Background()),
			want: capturedRLSScope{System: true},
		},
		{
			name: "unmarked context stays fail closed",
			ctx:  context.Background(),
			want: capturedRLSScope{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var suite testsuite.WorkflowTestSuite

			env := suite.NewTestWorkflowEnvironment()
			env.SetContextPropagators([]workflow.ContextPropagator{NewTenantRLSPropagator()})
			env.SetHeader(newHeaderFromContext(tc.ctx, t))
			env.RegisterWorkflow(captureRLSWorkflow)
			env.RegisterActivity(captureRLSActivity)

			env.ExecuteWorkflow(captureRLSWorkflow)

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}

			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error = %v", err)
			}

			var got capturedRLSScope
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatalf("GetWorkflowResult = %v", err)
			}

			if got != tc.want {
				t.Fatalf("activity captured %+v, want %+v", got, tc.want)
			}
		})
	}
}

type mapHeaderWriter struct {
	fields map[string]*commonpb.Payload
}

func (w mapHeaderWriter) Set(key string, value *commonpb.Payload) {
	w.fields[key] = value
}

func newHeaderFromContext(ctx context.Context, t *testing.T) *commonpb.Header {
	t.Helper()

	header := &commonpb.Header{Fields: make(map[string]*commonpb.Payload)}
	if err := NewTenantRLSPropagator().Inject(ctx, mapHeaderWriter{fields: header.Fields}); err != nil {
		t.Fatalf("Inject() error = %v", err)
	}

	return header
}
