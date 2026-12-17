package authz

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

func mustPrincipal(t *testing.T, accountID, actorID string) agentoscore.Principal {
	t.Helper()

	principal, err := agentoscore.NewPrincipal(accountID, actorID, agentoscore.PrincipalSourceJWT)
	if err != nil {
		t.Fatalf("NewPrincipal(%q, %q): %v", accountID, actorID, err)
	}

	return principal
}

func mustObjectRef(t *testing.T, kind, id, accountID, projectID string) agentoscore.ObjectRef {
	t.Helper()

	scope, err := agentoscore.NewTenantScope(accountID, projectID)
	if err != nil {
		t.Fatalf("NewTenantScope(%q, %q): %v", accountID, projectID, err)
	}

	obj, err := agentoscore.NewObjectRef(kind, id, scope)
	if err != nil {
		t.Fatalf("NewObjectRef(%q, %q): %v", kind, id, err)
	}

	return obj
}

func TestNewAuthorizerSelectsEngine(t *testing.T) {
	t.Parallel()

	t.Run("default empty engine selects tenant", func(t *testing.T) {
		t.Parallel()

		authorizer, err := NewAuthorizer(&Config{})
		if err != nil {
			t.Fatalf("NewAuthorizer: %v", err)
		}

		if _, ok := authorizer.(TenantAuthorizer); !ok {
			t.Fatalf("authorizer type = %T, want TenantAuthorizer", authorizer)
		}
	})

	t.Run("explicit openfga engine builds OpenFGAAuthorizer", func(t *testing.T) {
		t.Parallel()

		authorizer, err := NewAuthorizer(&Config{
			Engine: EngineOpenFGA,
			OpenFGA: OpenFGAConfig{
				APIURL:  "http://127.0.0.1:8085",
				StoreID: "store-1",
				ModelID: "model-1",
			},
		})
		if err != nil {
			t.Fatalf("NewAuthorizer: %v", err)
		}

		if _, ok := authorizer.(*OpenFGAAuthorizer); !ok {
			t.Fatalf("authorizer type = %T, want *OpenFGAAuthorizer", authorizer)
		}
	})
}

func TestNewAuthorizerRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	cases := map[string]Config{
		"unknown engine": {Engine: "casbin"},
		"missing url": {
			Engine:  EngineOpenFGA,
			OpenFGA: OpenFGAConfig{StoreID: "store-1"},
		},
		"bad scheme": {
			Engine:  EngineOpenFGA,
			OpenFGA: OpenFGAConfig{APIURL: "ftp://openfga:8080", StoreID: "store-1"},
		},
		"missing store": {
			Engine:  EngineOpenFGA,
			OpenFGA: OpenFGAConfig{APIURL: "http://openfga:8080"},
		},
		"negative timeout": {
			Engine: EngineOpenFGA,
			OpenFGA: OpenFGAConfig{
				APIURL:  "http://openfga:8080",
				StoreID: "store-1",
				Timeout: -1 * time.Second,
			},
		},
	}

	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if _, err := NewAuthorizer(&cfg); !errors.Is(err, ErrInvalidAuthzConfig) {
				t.Fatalf("NewAuthorizer error = %v, want ErrInvalidAuthzConfig", err)
			}
		})
	}
}

func TestResolveTupleMapsControlPlaneAndHubTargets(t *testing.T) {
	t.Parallel()

	principal := mustPrincipal(t, "acct-1", "alice")

	cases := []struct {
		name   string
		kind   string
		id     string
		action agentoscore.Action
		want   Tuple
	}{
		{"run start", "run", "proj-1", agentoscore.ActionRunStart, Tuple{User: "user:alice", Relation: "operator", Object: "project:acct-1/proj-1"}},
		{"plan read", "plan", "proj-1", agentoscore.ActionPlanRead, Tuple{User: "user:alice", Relation: "viewer", Object: "project:acct-1/proj-1"}},
		{"action approve", "action", "proj-1", agentoscore.ActionActionApprove, Tuple{User: "user:alice", Relation: "approver", Object: "project:acct-1/proj-1"}},
		{"skill read", "skill_package", "soc-triage", "skill:read", Tuple{User: "user:alice", Relation: "viewer", Object: "skill_package:soc-triage"}},
		{"mcp use", "mcp_profile", "siem-ro", "mcp:use", Tuple{User: "user:alice", Relation: "usable_by", Object: "mcp_profile:siem-ro"}},
		{"im invoke", "im_binding", "feishu-sec-ops", "channel:invoke", Tuple{User: "user:alice", Relation: "invoker", Object: "im_binding:feishu-sec-ops"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			obj := mustObjectRef(t, tc.kind, tc.id, "acct-1", "proj-1")

			got, err := ResolveTuple(&agentoscore.AuthorizeRequest{
				Principal: principal,
				Action:    tc.action,
				Object:    obj,
			})
			if err != nil {
				t.Fatalf("ResolveTuple: %v", err)
			}

			if got != tc.want {
				t.Fatalf("ResolveTuple = %+v, want %+v", got, tc.want)
			}
		})
	}
}

type fakeOpenFGARecorder struct {
	authHeader string
	modelID    string
	tuple      Tuple
}

func newFakeOpenFGAServer(t *testing.T, rec *fakeOpenFGARecorder) *httptest.Server {
	t.Helper()

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.authHeader = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/stores/store-123/check":
			var req openFGACheckRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}

			rec.modelID = req.AuthorizationModelID
			rec.tuple = req.TupleKey
			allowed := req.TupleKey.User == "user:alice" && req.TupleKey.Relation != "approver"

			if err := json.NewEncoder(w).Encode(openFGACheckResponse{Allowed: allowed}); err != nil {
				t.Errorf("encode check response: %v", err)
			}
		case "/stores/store-123/list-objects":
			resp := openFGAListObjectsResponse{
				Objects: []string{"skill_package:global-triage", "skill_package:team-playbook"},
			}
			if err := json.NewEncoder(w).Encode(resp); err != nil {
				t.Errorf("encode list-objects response: %v", err)
			}
		case "/stores/store-123/write":
			if _, err := w.Write([]byte(`{}`)); err != nil {
				t.Errorf("write response: %v", err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestOpenFGAAuthorizerEndToEndOverHTTP(t *testing.T) {
	t.Parallel()

	rec := &fakeOpenFGARecorder{}

	server := newFakeOpenFGAServer(t, rec)
	defer server.Close()

	authorizer, err := NewOpenFGAAuthorizer(&OpenFGAConfig{
		APIURL:     server.URL,
		StoreID:    "store-123",
		ModelID:    "model-456",
		APIToken:   "secret-token",
		HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenFGAAuthorizer: %v", err)
	}

	alice := mustPrincipal(t, "account-1", "alice")
	runObj := mustObjectRef(t, "run", "project-1", "account-1", "project-1")
	otherObj := mustObjectRef(t, "run", "project-1", "account-2", "project-1")
	skillObj := mustObjectRef(t, "skill_package", "global-triage", "account-2", "project-1")

	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: agentoscore.ActionRunStart, Object: runObj}, nil)

	wantTuple := Tuple{User: "user:alice", Relation: "operator", Object: "project:account-1/project-1"}
	if rec.authHeader != "Bearer secret-token" || rec.modelID != "model-456" || rec.tuple != wantTuple {
		t.Fatalf("captured = (%q, %q, %+v)", rec.authHeader, rec.modelID, rec.tuple)
	}

	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: agentoscore.ActionActionApprove, Object: runObj}, agentoscore.ErrForbidden)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: agentoscore.ActionRunRead, Object: otherObj}, agentoscore.ErrForbidden)
	assertAuthzDecision(t, authorizer, &agentoscore.AuthorizeRequest{Principal: alice, Action: "skill:read", Object: skillObj}, nil)
}

func TestOpenFGAClientListAndWriteOverHTTP(t *testing.T) {
	t.Parallel()

	rec := &fakeOpenFGARecorder{}

	server := newFakeOpenFGAServer(t, rec)
	defer server.Close()

	client, err := NewOpenFGAClient(&OpenFGAConfig{
		APIURL:     server.URL,
		StoreID:    "store-123",
		ModelID:    "model-456",
		APIToken:   "secret-token",
		HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenFGAClient: %v", err)
	}

	objects, err := client.ListObjects(context.Background(), "user:alice", "viewer", "skill_package")
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}

	wantObjects := []string{"skill_package:global-triage", "skill_package:team-playbook"}
	if !slices.Equal(objects, wantObjects) {
		t.Fatalf("ListObjects = %v, want %v", objects, wantObjects)
	}

	tuple := Tuple{User: "user:alice", Relation: "operator", Object: "project:account-1/project-1"}
	if err := client.WriteTuples(context.Background(), []Tuple{tuple}, nil); err != nil {
		t.Fatalf("WriteTuples: %v", err)
	}
}

func TestOpenFGAAuthorizerFailsClosedOnUpstreamErrorOrUnknownAction(t *testing.T) {
	t.Parallel()

	failingServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "downstream crash", http.StatusInternalServerError)
	}))
	defer failingServer.Close()

	authorizer, err := NewOpenFGAAuthorizer(&OpenFGAConfig{
		APIURL:     failingServer.URL,
		StoreID:    "store-1",
		HTTPClient: failingServer.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenFGAAuthorizer: %v", err)
	}

	alice := principalFor(t)
	obj := objectFor(t, "account-1", "project-1")

	err = authorizer.Authorize(context.Background(), &agentoscore.AuthorizeRequest{
		Principal: alice,
		Action:    agentoscore.ActionRunRead,
		Object:    obj,
	})
	if !errors.Is(err, ErrAuthorizationEngineUnavailable) {
		t.Fatalf("Authorize upstream 500 error = %v, want ErrAuthorizationEngineUnavailable", err)
	}

	err = authorizer.Authorize(context.Background(), &agentoscore.AuthorizeRequest{
		Principal: alice,
		Action:    agentoscore.Action("unknown:verb"),
		Object:    obj,
	})
	if !errors.Is(err, agentoscore.ErrForbidden) {
		t.Fatalf("Authorize unknown action error = %v, want ErrForbidden", err)
	}
}
