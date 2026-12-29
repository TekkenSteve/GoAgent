package authz

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

const _testMinimalModelJSON = `{
  "schema_version": "1.1",
  "type_definitions": [
    {"type": "user"},
    {
      "type": "account",
      "relations": {"admin": {"this": {}}},
      "metadata": {
        "relations": {
          "admin": {"directly_related_user_types": [{"type": "user"}]}
        }
      }
    }
  ]
}`

const _testServerReturnedModelJSON = `{
  "id": "model-existing-1",
  "schema_version": "1.1",
  "type_definitions": [
    {
      "type": "account",
      "relations": {"admin": {"this": {}}},
      "metadata": {
        "module": "",
        "source_info": null,
        "relations": {
          "admin": {
            "module": "",
            "source_info": null,
            "directly_related_user_types": [{"type": "user", "condition": ""}]
          }
        }
      }
    },
    {"type": "user", "relations": {}}
  ],
  "conditions": {}
}`

func writeTestJSON(t *testing.T, w http.ResponseWriter, payload any) {
	t.Helper()

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(payload); err != nil {
		t.Errorf("encode JSON response: %v", err)
	}
}

func writeTestRawJSON(t *testing.T, w http.ResponseWriter, raw string) {
	t.Helper()

	w.Header().Set("Content-Type", "application/json")

	if _, err := w.Write([]byte(raw)); err != nil {
		t.Errorf("write raw JSON response: %v", err)
	}
}

func TestBootstrapOpenFGAValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		opts *OpenFGABootstrapOptions
	}{
		{name: "nil options", opts: nil},
		{name: "missing api url", opts: &OpenFGABootstrapOptions{StoreName: "goagent", ModelJSON: []byte(_testMinimalModelJSON)}},
		{name: "invalid url scheme", opts: &OpenFGABootstrapOptions{APIURL: "ftp://openfga:8085", StoreName: "goagent", ModelJSON: []byte(_testMinimalModelJSON)}},
		{name: "missing store name", opts: &OpenFGABootstrapOptions{APIURL: "http://127.0.0.1:8085", ModelJSON: []byte(_testMinimalModelJSON)}},
		{name: "empty model json", opts: &OpenFGABootstrapOptions{APIURL: "http://127.0.0.1:8085", StoreName: "goagent"}},
		{name: "malformed model json", opts: &OpenFGABootstrapOptions{APIURL: "http://127.0.0.1:8085", StoreName: "goagent", ModelJSON: []byte(`{"schema_version":"1.1"}`)}},
		{name: "negative wait timeout", opts: &OpenFGABootstrapOptions{APIURL: "http://127.0.0.1:8085", StoreName: "goagent", ModelJSON: []byte(_testMinimalModelJSON), WaitTimeout: -time.Second}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := BootstrapOpenFGA(context.Background(), tc.opts)
			if !errors.Is(err, ErrInvalidAuthzConfig) {
				t.Fatalf("BootstrapOpenFGA() error = %v, want ErrInvalidAuthzConfig", err)
			}
		})
	}
}

func newCreateFlowServer(t *testing.T, postStores, postModels *atomic.Int32) *httptest.Server {
	t.Helper()

	var healthCalls atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if healthCalls.Add(1) < 2 {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /stores", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{"stores": []any{}})
	})
	mux.HandleFunc("POST /stores", func(w http.ResponseWriter, r *http.Request) {
		postStores.Add(1)

		if r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		writeTestJSON(t, w, map[string]any{"id": "store-new-1", "name": "goagent"})
	})
	mux.HandleFunc("GET /stores/store-new-1/authorization-models", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{"authorization_models": []any{}})
	})
	mux.HandleFunc("POST /stores/store-new-1/authorization-models", func(w http.ResponseWriter, _ *http.Request) {
		postModels.Add(1)
		writeTestJSON(t, w, map[string]any{"authorization_model_id": "model-new-1"})
	})

	return httptest.NewServer(mux)
}

func TestBootstrapOpenFGACreatesStoreAndModel(t *testing.T) {
	t.Parallel()

	var postStores, postModels atomic.Int32

	srv := newCreateFlowServer(t, &postStores, &postModels)
	defer srv.Close()

	res, err := BootstrapOpenFGA(context.Background(), &OpenFGABootstrapOptions{
		APIURL:      srv.URL + "/",
		StoreName:   "goagent",
		APIToken:    "test-token",
		ModelJSON:   []byte(_testMinimalModelJSON),
		WaitTimeout: 5 * time.Second,
		HTTPClient:  srv.Client(),
	})
	if err != nil {
		t.Fatalf("BootstrapOpenFGA() error = %v", err)
	}

	if res.APIURL != srv.URL || res.StoreID != "store-new-1" || res.ModelID != "model-new-1" {
		t.Fatalf("unexpected result: %+v", res)
	}

	if !res.StoreCreated || !res.ModelCreated {
		t.Fatalf("expected StoreCreated=true and ModelCreated=true, got %+v", res)
	}

	if postStores.Load() != 1 || postModels.Load() != 1 {
		t.Fatalf("expected 1 create store and 1 upload model, got %d / %d", postStores.Load(), postModels.Load())
	}
}

func newPaginatedReuseServer(t *testing.T, postModels *atomic.Int32) *httptest.Server {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /stores", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("continuation_token") == "" {
			writeTestJSON(t, w, map[string]any{
				"stores":             []map[string]string{{"id": "store-other", "name": "other"}},
				"continuation_token": "page-2",
			})

			return
		}

		writeTestJSON(t, w, map[string]any{
			"stores":             []map[string]string{{"id": "store-goagent", "name": "goagent"}},
			"continuation_token": "",
		})
	})
	mux.HandleFunc("GET /stores/store-goagent/authorization-models", func(w http.ResponseWriter, _ *http.Request) {
		writeTestRawJSON(t, w, `{"authorization_models":[`+_testServerReturnedModelJSON+`]}`)
	})
	mux.HandleFunc("POST /stores/store-goagent/authorization-models", func(w http.ResponseWriter, _ *http.Request) {
		postModels.Add(1)
		writeTestJSON(t, w, map[string]any{"authorization_model_id": "model-should-not-happen"})
	})

	return httptest.NewServer(mux)
}

func TestBootstrapOpenFGAReusesPaginatedStoreAndIdenticalModel(t *testing.T) {
	t.Parallel()

	var postModels atomic.Int32

	srv := newPaginatedReuseServer(t, &postModels)
	defer srv.Close()

	res, err := BootstrapOpenFGA(context.Background(), &OpenFGABootstrapOptions{
		APIURL:     srv.URL,
		StoreName:  "goagent",
		ModelJSON:  []byte(_testMinimalModelJSON),
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("BootstrapOpenFGA() error = %v", err)
	}

	if res.StoreID != "store-goagent" || res.ModelID != "model-existing-1" {
		t.Fatalf("unexpected result: %+v", res)
	}

	if res.StoreCreated || res.ModelCreated || postModels.Load() != 0 {
		t.Fatalf("expected full reuse without POST, got %+v (postModels=%d)", res, postModels.Load())
	}
}

func TestBootstrapOpenFGAUploadsModelWhenDefinitionChanges(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /stores", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{
			"stores": []map[string]string{{"id": "store-goagent", "name": "goagent"}},
		})
	})
	mux.HandleFunc("GET /stores/store-goagent/authorization-models", func(w http.ResponseWriter, _ *http.Request) {
		writeTestRawJSON(t, w, `{"authorization_models":[{"id":"model-old","schema_version":"1.1","type_definitions":[{"type":"user"}]}]}`)
	})
	mux.HandleFunc("POST /stores/store-goagent/authorization-models", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{"authorization_model_id": "model-v2"})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	res, err := BootstrapOpenFGA(context.Background(), &OpenFGABootstrapOptions{
		APIURL:     srv.URL,
		StoreName:  "goagent",
		ModelJSON:  []byte(_testMinimalModelJSON),
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("BootstrapOpenFGA() error = %v", err)
	}

	if res.StoreCreated || !res.ModelCreated || res.ModelID != "model-v2" {
		t.Fatalf("expected updated model upload, got %+v", res)
	}
}
