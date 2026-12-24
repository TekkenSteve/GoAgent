package postgres

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	_rlsResetTimeout  = 2 * time.Second
	_rlsSetConfigSQL  = "SELECT set_config('app.account_id', $1, false), set_config('app.tenant_mode', $2, false)"
	_rlsSystemModeVal = "system"
)

type rlsContextKey struct{}

type rlsScope struct {
	accountID string
	system    bool
}

// WithTenantAccount binds a verified account identifier to ctx so Postgres
// connections acquired from a Pool enforce row-level security for that tenant.
// Passing an empty accountID clears any inherited tenant or system marker
// (fail closed).
func WithTenantAccount(ctx context.Context, accountID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	return context.WithValue(ctx, rlsContextKey{}, rlsScope{
		accountID: strings.TrimSpace(accountID),
	})
}

// WithSystemTenant marks ctx as a cross-tenant platform loop (outbox drainer,
// projector, sweeper, recovery loop) so Postgres RLS policies permit system
// access via app.tenant_mode = 'system'.
func WithSystemTenant(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	return context.WithValue(ctx, rlsContextKey{}, rlsScope{system: true})
}

// TenantAccountFromContext returns the verified tenant account bound to ctx.
func TenantAccountFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}

	scope, ok := ctx.Value(rlsContextKey{}).(rlsScope)
	if !ok || scope.system || scope.accountID == "" {
		return "", false
	}

	return scope.accountID, true
}

// IsSystemTenant reports whether ctx carries the platform system-mode marker.
func IsSystemTenant(ctx context.Context) bool {
	if ctx == nil {
		return false
	}

	scope, ok := ctx.Value(rlsContextKey{}).(rlsScope)

	return ok && scope.system
}

func resolveRLSSessionValues(ctx context.Context) (accountID, tenantMode string) {
	if IsSystemTenant(ctx) {
		return "", _rlsSystemModeVal
	}

	if acct, ok := TenantAccountFromContext(ctx); ok {
		return acct, ""
	}

	return "", ""
}

// installRLSHooks binds fail-closed PrepareConn and AfterRelease hooks on
// poolConfig so every acquired connection carries the caller's tenant GUC (or
// empty GUCs when unmarked) and every released connection is scrubbed before
// returning to the pool.
func installRLSHooks(poolConfig *pgxpool.Config) {
	poolConfig.PrepareConn = func(ctx context.Context, conn *pgx.Conn) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		accountID, tenantMode := resolveRLSSessionValues(ctx)
		if _, err := conn.Exec(ctx, _rlsSetConfigSQL, accountID, tenantMode); err != nil {
			return false, err
		}

		return true, nil
	}

	poolConfig.AfterRelease = func(conn *pgx.Conn) bool {
		resetCtx, cancel := context.WithTimeout(context.Background(), _rlsResetTimeout)
		defer cancel()

		if _, err := conn.Exec(resetCtx, _rlsSetConfigSQL, "", ""); err != nil {
			return false
		}

		return true
	}
}
