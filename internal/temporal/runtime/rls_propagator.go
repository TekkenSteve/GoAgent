package runtime

import (
	"context"
	"strings"

	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
)

const (
	_headerRLSAccountID  = "x-goagent-rls-account-id"
	_headerRLSTenantMode = "x-goagent-rls-tenant-mode"
	_rlsSystemModeVal    = "system"
)

type workflowRLSKey struct{}

type propagatedRLSScope struct {
	accountID string
	system    bool
}

type tenantRLSPropagator struct{}

// NewTenantRLSPropagator returns a Temporal workflow.ContextPropagator that
// carries verified Postgres RLS tenant/system markers from client calls into
// workflows, child workflows, and activities. Unmarked contexts propagate
// nothing and remain fail closed on the receiving worker.
func NewTenantRLSPropagator() workflow.ContextPropagator {
	return tenantRLSPropagator{}
}

func (tenantRLSPropagator) Inject(ctx context.Context, writer workflow.HeaderWriter) error {
	if postgres.IsSystemTenant(ctx) {
		return writeHeaderString(writer, _headerRLSTenantMode, _rlsSystemModeVal)
	}

	if accountID, ok := postgres.TenantAccountFromContext(ctx); ok {
		return writeHeaderString(writer, _headerRLSAccountID, accountID)
	}

	return nil
}

func (tenantRLSPropagator) Extract(ctx context.Context, reader workflow.HeaderReader) (context.Context, error) {
	scope, ok := readRLSScope(reader)
	if !ok {
		return ctx, nil
	}

	if scope.system {
		return postgres.WithSystemTenant(ctx), nil
	}

	return postgres.WithTenantAccount(ctx, scope.accountID), nil
}

func (tenantRLSPropagator) InjectFromWorkflow(ctx workflow.Context, writer workflow.HeaderWriter) error {
	scope, ok := ctx.Value(workflowRLSKey{}).(propagatedRLSScope)
	if !ok {
		return nil
	}

	if scope.system {
		return writeHeaderString(writer, _headerRLSTenantMode, _rlsSystemModeVal)
	}

	if scope.accountID != "" {
		return writeHeaderString(writer, _headerRLSAccountID, scope.accountID)
	}

	return nil
}

func (tenantRLSPropagator) ExtractToWorkflow(ctx workflow.Context, reader workflow.HeaderReader) (workflow.Context, error) {
	scope, ok := readRLSScope(reader)
	if !ok {
		return ctx, nil
	}

	return workflow.WithValue(ctx, workflowRLSKey{}, scope), nil
}

func writeHeaderString(writer workflow.HeaderWriter, key, value string) error {
	payload, err := converter.GetDefaultDataConverter().ToPayload(value)
	if err != nil {
		return err
	}

	writer.Set(key, payload)

	return nil
}

func readRLSScope(reader workflow.HeaderReader) (propagatedRLSScope, bool) {
	if mode, ok := readHeaderString(reader, _headerRLSTenantMode); ok && mode == _rlsSystemModeVal {
		return propagatedRLSScope{system: true}, true
	}

	if accountID, ok := readHeaderString(reader, _headerRLSAccountID); ok && accountID != "" {
		return propagatedRLSScope{accountID: accountID}, true
	}

	return propagatedRLSScope{}, false
}

func readHeaderString(reader workflow.HeaderReader, key string) (string, bool) {
	payload, ok := reader.Get(key)
	if !ok || payload == nil {
		return "", false
	}

	var value string
	if err := converter.GetDefaultDataConverter().FromPayload(payload, &value); err != nil {
		return "", false
	}

	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", false
	}

	return trimmed, true
}
