package entity

import agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"

// TenantIdempotencyKey is a comparable map key scoping an idempotency key to
// one (AccountID, ProjectID) tenant pair across in-memory stores.
type TenantIdempotencyKey struct {
	agentoscore.TenantScope
	IdempotencyKey string
}

// NewTenantIdempotencyKey constructs a comparable tenant-scoped idempotency key.
func NewTenantIdempotencyKey(accountID, projectID, idempotencyKey string) TenantIdempotencyKey {
	return TenantIdempotencyKey{
		TenantScope: agentoscore.TenantScope{
			AccountID: accountID,
			ProjectID: projectID,
		},
		IdempotencyKey: idempotencyKey,
	}
}
