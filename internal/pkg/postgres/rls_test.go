package postgres

import (
	"context"
	"testing"
)

func TestRLSContextPropagationAndFailClosedDefaults(t *testing.T) {
	t.Parallel()

	tenantCtx := WithTenantAccount(context.Background(), " acct-1 ")
	systemCtx := WithSystemTenant(tenantCtx)
	clearedCtx := WithTenantAccount(systemCtx, "   ")

	cases := []struct {
		name       string
		ctx        context.Context
		wantAcct   string
		wantHasAcc bool
		wantSystem bool
		wantMode   string
	}{
		{name: "unmarked fails closed", ctx: context.Background()},
		{name: "tenant trims whitespace", ctx: tenantCtx, wantAcct: "acct-1", wantHasAcc: true},
		{name: "system overrides tenant", ctx: systemCtx, wantSystem: true, wantMode: _rlsSystemModeVal},
		{name: "empty tenant clears system", ctx: clearedCtx},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gotAcct, hasAcc := TenantAccountFromContext(tc.ctx)
			if gotAcct != tc.wantAcct || hasAcc != tc.wantHasAcc {
				t.Fatalf("TenantAccountFromContext() = (%q, %v), want (%q, %v)", gotAcct, hasAcc, tc.wantAcct, tc.wantHasAcc)
			}

			if gotSys := IsSystemTenant(tc.ctx); gotSys != tc.wantSystem {
				t.Fatalf("IsSystemTenant() = %v, want %v", gotSys, tc.wantSystem)
			}

			resolvedAcct, resolvedMode := resolveRLSSessionValues(tc.ctx)
			if resolvedAcct != tc.wantAcct || resolvedMode != tc.wantMode {
				t.Fatalf("resolveRLSSessionValues() = (%q, %q), want (%q, %q)", resolvedAcct, resolvedMode, tc.wantAcct, tc.wantMode)
			}
		})
	}
}
