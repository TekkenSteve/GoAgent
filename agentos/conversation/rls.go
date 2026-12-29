package conversation

import (
	"context"
	"strings"
	"time"

	"github.com/TekkenSteve/GoAgent/agentos/conversation/internal/convsql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	_rlsResetTimeout  = 2 * time.Second
	_rlsSystemModeVal = "system"
)

type rlsContextKey struct{}

type rlsScope struct {
	accountID string
	system    bool
}

func withTenantAccount(ctx context.Context, accountID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	return context.WithValue(ctx, rlsContextKey{}, rlsScope{
		accountID: strings.TrimSpace(accountID),
	})
}

func withSystemTenant(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	return context.WithValue(ctx, rlsContextKey{}, rlsScope{system: true})
}

func resolveRLSSessionValues(ctx context.Context) (accountID, tenantMode string) {
	if ctx == nil {
		return "", ""
	}

	scope, ok := ctx.Value(rlsContextKey{}).(rlsScope)
	if !ok {
		return "", ""
	}

	if scope.system {
		return "", _rlsSystemModeVal
	}

	return scope.accountID, ""
}

// installRLSHooks binds fail-closed PrepareConn and AfterRelease hooks on
// poolConfig so connections acquired by conversation operations carry the
// caller's tenant GUC (or system mode for the lease sweeper) and are scrubbed
// before returning to the pool.
func installRLSHooks(poolConfig *pgxpool.Config) {
	poolConfig.PrepareConn = func(ctx context.Context, conn *pgx.Conn) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		accountID, tenantMode := resolveRLSSessionValues(ctx)
		if err := convsql.New(conn).SetRLSSessionConfig(ctx, convsql.SetRLSSessionConfigParams{
			AccountID:  accountID,
			TenantMode: tenantMode,
		}); err != nil {
			return false, err
		}

		return true, nil
	}

	poolConfig.AfterRelease = func(conn *pgx.Conn) bool {
		resetCtx, cancel := context.WithTimeout(context.Background(), _rlsResetTimeout)
		defer cancel()

		if err := convsql.New(conn).SetRLSSessionConfig(resetCtx, convsql.SetRLSSessionConfigParams{}); err != nil {
			return false
		}

		return true
	}
}
