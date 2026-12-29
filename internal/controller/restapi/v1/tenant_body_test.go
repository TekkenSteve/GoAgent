package v1

import (
	"testing"

	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
)

func TestFillResourceTenant(t *testing.T) {
	t.Parallel()

	t.Run("fills omitted tenant on referenced resource", func(t *testing.T) {
		t.Parallel()

		spec := agentosprocess.GovernedActionSpec{
			ProjectID: "proj-1",
			Resource: agentosprocess.ResourceRef{
				Kind:       "run",
				ResourceID: "run-42",
			},
		}

		governedActionBody{}.applyTenant(&spec, "acct-auth", "proj-1")

		if spec.AccountID != "acct-auth" || spec.ProjectID != "proj-1" {
			t.Fatalf("top-level tenant = (%q, %q), want (acct-auth, proj-1)", spec.AccountID, spec.ProjectID)
		}

		if spec.Resource.AccountID != "acct-auth" || spec.Resource.ProjectID != "proj-1" {
			t.Fatalf("resource tenant = (%q, %q), want (acct-auth, proj-1)", spec.Resource.AccountID, spec.Resource.ProjectID)
		}
	})

	t.Run("preserves foreign resource account so engine rejects cross-tenant ref", func(t *testing.T) {
		t.Parallel()

		spec := agentosprocess.GovernedActionSpec{
			ProjectID: "proj-1",
			Resource: agentosprocess.ResourceRef{
				Kind:       "run",
				ResourceID: "run-42",
				AccountID:  "acct-foreign",
				ProjectID:  "proj-1",
			},
		}

		governedActionBody{}.applyTenant(&spec, "acct-auth", "proj-1")

		if spec.Resource.AccountID != "acct-foreign" {
			t.Fatalf("foreign resource account overwritten: got %q", spec.Resource.AccountID)
		}
	})

	t.Run("leaves empty resource ref untouched", func(t *testing.T) {
		t.Parallel()

		spec := agentosprocess.GovernedActionSpec{ProjectID: "proj-1"}
		governedActionBody{}.applyTenant(&spec, "acct-auth", "proj-1")

		if spec.Resource.AccountID != "" || spec.Resource.ProjectID != "" {
			t.Fatalf("unexpected resource tenant on empty ref: %#v", spec.Resource)
		}
	})
}
