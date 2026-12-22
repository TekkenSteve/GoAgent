package authz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const (
	_bootstrapDefaultHTTPTimeout = 10 * time.Second
	_bootstrapHealthPollInterval = 500 * time.Millisecond
	_bootstrapStorePageSize      = 100
)

// OpenFGABootstrapOptions configures idempotent OpenFGA store and model bootstrap.
type OpenFGABootstrapOptions struct {
	APIURL      string
	StoreName   string
	APIToken    string
	ModelJSON   []byte
	WaitTimeout time.Duration
	HTTPClient  *http.Client
}

// OpenFGABootstrapResult reports the resolved OpenFGA identifiers and actions taken.
type OpenFGABootstrapResult struct {
	APIURL       string
	StoreID      string
	ModelID      string
	StoreCreated bool
	ModelCreated bool
}

// BootstrapOpenFGA idempotently ensures an OpenFGA store and authorization model exist.
func BootstrapOpenFGA(ctx context.Context, opts *OpenFGABootstrapOptions) (*OpenFGABootstrapResult, error) {
	admin, modelBytes, err := newOpenFGAAdminClient(opts)
	if err != nil {
		return nil, err
	}

	if opts.WaitTimeout > 0 {
		if err := admin.waitHealthy(ctx, opts.WaitTimeout); err != nil {
			return nil, err
		}
	}

	storeName := strings.TrimSpace(opts.StoreName)

	storeID, storeCreated, err := admin.ensureStore(ctx, storeName)
	if err != nil {
		return nil, err
	}

	modelID, modelCreated, err := admin.ensureModel(ctx, storeID, modelBytes)
	if err != nil {
		return nil, err
	}

	return &OpenFGABootstrapResult{
		APIURL:       admin.baseURL,
		StoreID:      storeID,
		ModelID:      modelID,
		StoreCreated: storeCreated,
		ModelCreated: modelCreated,
	}, nil
}

type openFGAAdminClient struct {
	baseURL    string
	apiToken   string
	httpClient *http.Client
}

func newOpenFGAAdminClient(opts *OpenFGABootstrapOptions) (*openFGAAdminClient, []byte, error) {
	if opts == nil {
		return nil, nil, fmt.Errorf("%w: bootstrap options are required", ErrInvalidAuthzConfig)
	}

	baseURL, err := validateOpenFGABaseURL(opts.APIURL)
	if err != nil {
		return nil, nil, err
	}

	if strings.TrimSpace(opts.StoreName) == "" {
		return nil, nil, fmt.Errorf("%w: openfga store name is required", ErrInvalidAuthzConfig)
	}

	modelBytes := bytes.TrimSpace(opts.ModelJSON)
	if len(modelBytes) == 0 {
		return nil, nil, fmt.Errorf("%w: openfga model json is required", ErrInvalidAuthzConfig)
	}

	if _, err := canonicalizeOpenFGAModel(modelBytes); err != nil {
		return nil, nil, fmt.Errorf("%w: invalid openfga model json: %w", ErrInvalidAuthzConfig, err)
	}

	if opts.WaitTimeout < 0 {
		return nil, nil, fmt.Errorf("%w: wait timeout must not be negative", ErrInvalidAuthzConfig)
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: _bootstrapDefaultHTTPTimeout}
	}

	return &openFGAAdminClient{
		baseURL:    baseURL,
		apiToken:   strings.TrimSpace(opts.APIToken),
		httpClient: httpClient,
	}, modelBytes, nil
}

func validateOpenFGABaseURL(rawURL string) (string, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", fmt.Errorf("%w: openfga api url is required", ErrInvalidAuthzConfig)
	}

	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("%w: openfga api url %q must be a valid http or https URL", ErrInvalidAuthzConfig, trimmed)
	}

	return strings.TrimRight(trimmed, "/"), nil
}

func (c *openFGAAdminClient) waitHealthy(ctx context.Context, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(_bootstrapHealthPollInterval)
	defer ticker.Stop()

	var lastErr error

	for {
		err := c.checkHealth(waitCtx)
		if err == nil {
			return nil
		}

		lastErr = err

		select {
		case <-waitCtx.Done():
			return fmt.Errorf("%w: openfga not healthy after %s: %w", ErrAuthorizationEngineUnavailable, timeout, lastErr)
		case <-ticker.C:
		}
	}
}

func (c *openFGAAdminClient) checkHealth(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/healthz", http.NoBody)
	if err != nil {
		return fmt.Errorf("build healthz request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("healthz request: %w", err)
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, _maxOpenFGAResponseBytes)); err != nil {
		return fmt.Errorf("drain healthz response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: healthz HTTP %d", ErrAuthorizationEngineUnavailable, resp.StatusCode)
	}

	return nil
}

type openFGAStoreRecord struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type openFGAListStoresResponse struct {
	Stores            []openFGAStoreRecord `json:"stores"`
	ContinuationToken string               `json:"continuation_token"`
}

type openFGACreateStoreRequest struct {
	Name string `json:"name"`
}

func (c *openFGAAdminClient) ensureStore(ctx context.Context, name string) (storeID string, created bool, err error) {
	existingID, err := c.findStoreByName(ctx, name)
	if err != nil {
		return "", false, err
	}

	if existingID != "" {
		return existingID, false, nil
	}

	var store openFGAStoreRecord
	if err := c.doJSON(ctx, http.MethodPost, "/stores", openFGACreateStoreRequest{Name: name}, &store); err != nil {
		return "", false, err
	}

	if strings.TrimSpace(store.ID) == "" {
		return "", false, fmt.Errorf("%w: openfga create store returned empty id", ErrAuthorizationEngineUnavailable)
	}

	return store.ID, true, nil
}

func (c *openFGAAdminClient) findStoreByName(ctx context.Context, name string) (string, error) {
	token := ""

	for {
		query := url.Values{}
		query.Set("page_size", fmt.Sprintf("%d", _bootstrapStorePageSize))

		if token != "" {
			query.Set("continuation_token", token)
		}

		var page openFGAListStoresResponse
		if err := c.doJSON(ctx, http.MethodGet, "/stores?"+query.Encode(), nil, &page); err != nil {
			return "", err
		}

		for _, store := range page.Stores {
			if store.Name == name && strings.TrimSpace(store.ID) != "" {
				return store.ID, nil
			}
		}

		if page.ContinuationToken == "" || page.ContinuationToken == token {
			return "", nil
		}

		token = page.ContinuationToken
	}
}

type openFGAListModelsResponse struct {
	AuthorizationModels []json.RawMessage `json:"authorization_models"`
}

type openFGAModelIDEnvelope struct {
	ID                   string `json:"id"`
	AuthorizationModelID string `json:"authorization_model_id"`
}

func (c *openFGAAdminClient) ensureModel(ctx context.Context, storeID string, modelJSON []byte) (modelID string, created bool, err error) {
	desiredCanonical, err := canonicalizeOpenFGAModel(modelJSON)
	if err != nil {
		return "", false, fmt.Errorf("%w: canonicalize desired model: %w", ErrInvalidAuthzConfig, err)
	}

	existingID, matched, err := c.matchesLatestModel(ctx, storeID, desiredCanonical)
	if err != nil {
		return "", false, err
	}

	if matched {
		return existingID, false, nil
	}

	path := fmt.Sprintf("/stores/%s/authorization-models", url.PathEscape(storeID))

	var uploaded openFGAModelIDEnvelope
	if err := c.doRawJSON(ctx, http.MethodPost, path, modelJSON, &uploaded); err != nil {
		return "", false, err
	}

	modelID = strings.TrimSpace(uploaded.AuthorizationModelID)
	if modelID == "" {
		return "", false, fmt.Errorf("%w: openfga upload model returned empty id", ErrAuthorizationEngineUnavailable)
	}

	return modelID, true, nil
}

func (c *openFGAAdminClient) matchesLatestModel(ctx context.Context, storeID string, desiredCanonical []byte) (modelID string, matched bool, err error) {
	path := fmt.Sprintf("/stores/%s/authorization-models?page_size=1", url.PathEscape(storeID))

	var resp openFGAListModelsResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return "", false, err
	}

	if len(resp.AuthorizationModels) == 0 {
		return "", false, nil
	}

	latestRaw := resp.AuthorizationModels[0]

	var envelope openFGAModelIDEnvelope
	if err := json.Unmarshal(latestRaw, &envelope); err != nil {
		return "", false, fmt.Errorf("%w: decode latest model id: %w", ErrAuthorizationEngineUnavailable, err)
	}

	if strings.TrimSpace(envelope.ID) == "" {
		return "", false, nil
	}

	latestCanonical, err := canonicalizeOpenFGAModel(latestRaw)
	if err != nil {
		return "", false, nil
	}

	return envelope.ID, bytes.Equal(desiredCanonical, latestCanonical), nil
}

func (c *openFGAAdminClient) doJSON(ctx context.Context, method, path string, payload, out any) error {
	var raw []byte

	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("%w: marshal openfga %s %s: %w", ErrAuthorizationEngineUnavailable, method, path, err)
		}

		raw = encoded
	}

	return c.doRawJSON(ctx, method, path, raw, out)
}

func (c *openFGAAdminClient) newRequest(ctx context.Context, method, path string, body []byte) (*http.Request, error) {
	var reader io.Reader = http.NoBody
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, fmt.Errorf("%w: build openfga %s %s: %w", ErrAuthorizationEngineUnavailable, method, path, err)
	}

	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}

	if c.apiToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiToken)
	}

	return req, nil
}

func (c *openFGAAdminClient) doRawJSON(ctx context.Context, method, path string, body []byte, out any) error {
	req, err := c.newRequest(ctx, method, path, body)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: openfga %s %s failed: %w", ErrAuthorizationEngineUnavailable, method, path, err)
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, _maxOpenFGAResponseBytes))
	if err != nil {
		return fmt.Errorf("%w: read openfga %s %s response: %w", ErrAuthorizationEngineUnavailable, method, path, err)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf(
			"%w: openfga %s %s returned HTTP %d: %s",
			ErrAuthorizationEngineUnavailable, method, path, resp.StatusCode, strings.TrimSpace(string(respBody)),
		)
	}

	if out == nil {
		return nil
	}

	if err := json.Unmarshal(respBody, out); err != nil {
		return fmt.Errorf("%w: decode openfga %s %s response: %w", ErrAuthorizationEngineUnavailable, method, path, err)
	}

	return nil
}

type canonicalModelDocument struct {
	SchemaVersion   string           `json:"schema_version"`
	TypeDefinitions []map[string]any `json:"type_definitions"`
	Conditions      map[string]any   `json:"conditions,omitempty"`
}

// canonicalizeOpenFGAModel strips protobuf3 zero-value defaults (nil, empty
// strings, empty maps) and orders type definitions by type name so an uploaded
// model can be compared against the local model JSON deterministically.
func canonicalizeOpenFGAModel(raw []byte) ([]byte, error) {
	var doc canonicalModelDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("unmarshal model: %w", err)
	}

	if strings.TrimSpace(doc.SchemaVersion) == "" || len(doc.TypeDefinitions) == 0 {
		return nil, fmt.Errorf("%w: schema_version and type_definitions are required", ErrInvalidAuthzConfig)
	}

	cleanedTypes := make([]map[string]any, 0, len(doc.TypeDefinitions))
	for _, td := range doc.TypeDefinitions {
		pruned, ok := pruneProtobufZeroValues(td).(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: type_definition must be a JSON object", ErrInvalidAuthzConfig)
		}

		cleanedTypes = append(cleanedTypes, pruned)
	}

	sort.Slice(cleanedTypes, func(i, j int) bool {
		return stringMapField(cleanedTypes[i], "type") < stringMapField(cleanedTypes[j], "type")
	})

	canonical := map[string]any{
		"schema_version":   doc.SchemaVersion,
		"type_definitions": cleanedTypes,
	}

	if cleanedConds, ok := pruneProtobufZeroValues(doc.Conditions).(map[string]any); ok && len(cleanedConds) > 0 {
		canonical["conditions"] = cleanedConds
	}

	encoded, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("marshal canonical model: %w", err)
	}

	return encoded, nil
}

func pruneProtobufZeroValues(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))

		for k, v := range typed {
			cleaned := pruneProtobufZeroValues(v)
			if isProtobufZeroValue(cleaned) {
				continue
			}

			out[k] = cleaned
		}

		return out
	case []any:
		out := make([]any, 0, len(typed))
		for _, item := range typed {
			out = append(out, pruneProtobufZeroValues(item))
		}

		return out
	default:
		return value
	}
}

func stringMapField(m map[string]any, key string) string {
	if value, ok := m[key].(string); ok {
		return value
	}

	return ""
}

func isProtobufZeroValue(value any) bool {
	if value == nil {
		return true
	}

	switch typed := value.(type) {
	case string:
		return typed == ""
	case map[string]any:
		return len(typed) == 0
	default:
		return false
	}
}
