package authz

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

func liveOpenFGASeedTuples() []Tuple {
	return []Tuple{
		{User: "user:*", Relation: "member", Object: "system:global"},
		{User: "user:ops-admin", Relation: "admin", Object: "system:global"},
		{User: "user:acct-admin", Relation: "admin", Object: "account:acct-1"},
		{User: "account:acct-1", Relation: "account", Object: "project:acct-1/proj-1"},
		{User: "user:alice", Relation: "operator", Object: "project:acct-1/proj-1"},
		{User: "system:global", Relation: "system", Object: "skill_package:global-soc-triage"},
		{User: "user:alice", Relation: "owner", Object: "skill_package:alice-draft-skill"},
		{User: "project:acct-1/proj-1", Relation: "project", Object: "mcp_profile:siem-ro"},
		{User: "agent_backend:python-soc", Relation: "usable_by", Object: "mcp_profile:siem-ro"},
		{User: "project:acct-1/proj-1", Relation: "project", Object: "im_binding:feishu-soc-group"},
	}
}

func assertAuthzDecision(t *testing.T, authorizer agentoscore.Authorizer, req *agentoscore.AuthorizeRequest, wantErr error) {
	t.Helper()

	err := authorizer.Authorize(context.Background(), req)
	if wantErr == nil && err != nil {
		t.Fatalf("Authorize(%s, %s, %s) failed: %v", req.Principal.EffectiveActor(), req.Action, req.Object, err)
	}

	if wantErr != nil && !errors.Is(err, wantErr) {
		t.Fatalf("Authorize(%s, %s, %s) = %v, want %v", req.Principal.EffectiveActor(), req.Action, req.Object, err, wantErr)
	}
}

// TestOpenFGALiveModelAndAuthorizer verifies deploy/openfga/model.json,
// OpenFGAClient, and OpenFGAAuthorizer against a live OpenFGA server when
// GOAGENT_OPENFGA_TEST_URL and GOAGENT_OPENFGA_TEST_STORE_ID are set.
func TestOpenFGALiveModelAndAuthorizer(t *testing.T) {
	t.Parallel()

	apiURL := os.Getenv("GOAGENT_OPENFGA_TEST_URL")
	storeID := os.Getenv("GOAGENT_OPENFGA_TEST_STORE_ID")
	modelID := os.Getenv("GOAGENT_OPENFGA_TEST_MODEL_ID")

	if apiURL == "" || storeID == "" {
		t.Skip("set GOAGENT_OPENFGA_TEST_URL and GOAGENT_OPENFGA_TEST_STORE_ID to run live OpenFGA verification")
	}

	authorizer, err := NewOpenFGAAuthorizer(&OpenFGAConfig{
		APIURL:   apiURL,
		StoreID:  storeID,
		ModelID:  modelID,
		APIToken: os.Getenv("GOAGENT_OPENFGA_TEST_TOKEN"),
	})
	if err != nil {
		t.Fatalf("NewOpenFGAAuthorizer: %v", err)
	}

	ctx := context.Background()
	if err := authorizer.Client().WriteTuples(ctx, liveOpenFGASeedTuples(), nil); err != nil {
		t.Fatalf("WriteTuples: %v", err)
	}

	alice := mustPrincipal(t, "acct-1", "alice")
	acctAdmin := mustPrincipal(t, "acct-1", "acct-admin")
	bob := mustPrincipal(t, "acct-2", "bob")

	runObj := mustObjectRef(t, "run", "proj-1", "acct-1", "proj-1")
	actionObj := mustObjectRef(t, "action", "proj-1", "acct-1", "proj-1")
	globalSkillObj := mustObjectRef(t, "skill_package", "global-soc-triage", "acct-2", "proj-2")
	aliceSkillObj := mustObjectRef(t, "skill_package", "alice-draft-skill", "acct-1", "proj-1")
	imObj := mustObjectRef(t, "im_binding", "feishu-soc-group", "acct-1", "proj-1")

	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: agentoscore.ActionRunStart, Object: runObj}, nil)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: "channel:invoke", Object: imObj}, nil)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: agentoscore.ActionActionApprove, Object: actionObj}, agentoscore.ErrForbidden)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: acctAdmin, Action: agentoscore.ActionActionApprove, Object: actionObj}, nil)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: acctAdmin, Action: "channel:approve", Object: imObj}, nil)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: bob, Action: "skill:read", Object: globalSkillObj}, nil)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: bob, Action: "skill:write", Object: globalSkillObj}, agentoscore.ErrForbidden)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: bob, Action: "skill:read", Object: aliceSkillObj}, agentoscore.ErrForbidden)

	aliceSkills, err := authorizer.Client().ListObjects(ctx, "user:alice", "viewer", "skill_package")
	if err != nil {
		t.Fatalf("ListObjects(alice): %v", err)
	}

	if !slices.Contains(aliceSkills, "skill_package:global-soc-triage") || !slices.Contains(aliceSkills, "skill_package:alice-draft-skill") {
		t.Fatalf("ListObjects(alice) = %v, missing expected skills", aliceSkills)
	}

	allowed, err := authorizer.Client().Check(ctx, Tuple{
		User:     "agent_backend:python-soc",
		Relation: "usable_by",
		Object:   "mcp_profile:siem-ro",
	})
	if err != nil || !allowed {
		t.Fatalf("Check(agent_backend:python-soc usable_by mcp_profile:siem-ro) = (%v, %v), want (true, nil)", allowed, err)
	}
}
