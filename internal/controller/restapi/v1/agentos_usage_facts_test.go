package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/gofiber/fiber/v2"
)

type fakeUsageFactService struct {
	facts map[string]entity.StoredUsageFact
}

func (f *fakeUsageFactService) Record(_ context.Context, fact *entity.UsageFact) (entity.UsageFactReceipt, error) {
	if err := fact.Validate(); err != nil {
		return entity.UsageFactReceipt{}, err
	}

	key := fact.AccountID + "/" + fact.ProjectID + "/" + fact.FactID
	if existing, ok := f.facts[key]; ok {
		d1, err := existing.Fact.Digest()
		if err != nil {
			return entity.UsageFactReceipt{}, err
		}

		d2, err := fact.Digest()
		if err != nil {
			return entity.UsageFactReceipt{}, err
		}

		if d1 != d2 {
			return entity.UsageFactReceipt{}, entity.ErrUsageFactConflict
		}

		return entity.UsageFactReceipt{StoredUsageFact: existing, Replay: true}, nil
	}

	stored := entity.StoredUsageFact{
		Fact:       *fact,
		RecordedAt: time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC),
	}
	f.facts[key] = stored

	return entity.UsageFactReceipt{StoredUsageFact: stored}, nil
}

func (f *fakeUsageFactService) Get(_ context.Context, accountID, projectID, factID string) (entity.StoredUsageFact, error) {
	stored, ok := f.facts[accountID+"/"+projectID+"/"+factID]
	if !ok {
		return entity.StoredUsageFact{}, entity.ErrUsageFactNotFound
	}

	return stored, nil
}

func doUsageFactRequest(t *testing.T, app *fiber.App, method, path, body string) (statusCode int, payload []byte) {
	t.Helper()

	var req *http.Request
	if body != "" {
		req = httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequestWithContext(t.Context(), method, path, http.NoBody)
	}

	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}

	return resp.StatusCode, raw
}

func TestUsageFactsRESTRecordReplayConflictAndGet(t *testing.T) {
	t.Parallel()

	svc := &fakeUsageFactService{facts: make(map[string]entity.StoredUsageFact)}
	app := fiber.New()
	withTestPrincipal(t, app)
	NewRoutes(app.Group("/v1"), logger.New("error"), nil, nil, nil, nil, nil, nil, nil, nil, authz.TenantAuthorizer{}, WithUsageFacts(svc))

	body := `{
		"fact_id":"bifrost-req-1",
		"project_id":"proj-soc",
		"run_id":"run-42",
		"operation_id":"chat.completions",
		"invocation_id":"inv-1",
		"provider":"openai",
		"model":"gpt-5",
		"raw_usage":{"prompt_tokens":100,"completion_tokens":50,"total_tokens":150},
		"raw_cost_decimal":"0.00125",
		"price_version":"bifrost-2026-12",
		"pricing_state":"priced",
		"amount_nano_usd":1250000
	}`

	status, raw := doUsageFactRequest(t, app, http.MethodPost, "/v1/agentos/usage-facts", body)
	if status != http.StatusCreated {
		t.Fatalf("first POST status = %d, want 201 (%s)", status, string(raw))
	}

	var receipt response.AgentOSUsageFactReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		t.Fatalf("decode receipt: %v", err)
	}

	if receipt.Replay || receipt.Fact.AccountID != testAccountID || receipt.Fact.AmountNanoUSD == nil || *receipt.Fact.AmountNanoUSD != 1_250_000 {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	replayStatus, _ := doUsageFactRequest(t, app, http.MethodPost, "/v1/agentos/usage-facts", body)
	if replayStatus != http.StatusOK {
		t.Fatalf("replay POST status = %d, want 200", replayStatus)
	}

	getStatus, _ := doUsageFactRequest(t, app, http.MethodGet, "/v1/agentos/usage-facts/bifrost-req-1?project_id=proj-soc", "")
	if getStatus != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", getStatus)
	}

	conflictBody := `{
		"fact_id":"bifrost-req-1",
		"project_id":"proj-soc",
		"run_id":"run-42",
		"operation_id":"chat.completions",
		"invocation_id":"inv-1",
		"provider":"openai",
		"model":"gpt-5-changed",
		"raw_usage":{"prompt_tokens":100,"completion_tokens":50,"total_tokens":150},
		"pricing_state":"unpriced"
	}`

	conflictStatus, _ := doUsageFactRequest(t, app, http.MethodPost, "/v1/agentos/usage-facts", conflictBody)
	if conflictStatus != http.StatusConflict {
		t.Fatalf("conflict POST status = %d, want 409", conflictStatus)
	}
}
