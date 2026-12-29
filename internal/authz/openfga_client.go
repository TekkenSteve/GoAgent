package authz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

const _maxOpenFGAResponseBytes = 1 << 20

// Tuple is a single OpenFGA relationship tuple (user, relation, object).
type Tuple struct {
	User     string `json:"user"`
	Relation string `json:"relation"`
	Object   string `json:"object"`
}

// RelationStore is the minimal relationship-engine port required by the control
// plane and P3 hub modules (Skill Hub, MCP Hub, IM Center).
type RelationStore interface {
	Check(ctx context.Context, tuple Tuple) (bool, error)
	ListObjects(ctx context.Context, user, relation, objectType string) ([]string, error)
	WriteTuples(ctx context.Context, writes, deletes []Tuple) error
}

// OpenFGAClient calls OpenFGA's HTTP v1 API with fail-closed error handling.
type OpenFGAClient struct {
	baseURL    string
	storeID    string
	modelID    string
	apiToken   string
	httpClient *http.Client
}

// NewOpenFGAClient validates cfg and returns an OpenFGA HTTP client.
func NewOpenFGAClient(cfg *OpenFGAConfig) (*OpenFGAClient, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: cfg.ResolvedTimeout(),
		}
	}

	return &OpenFGAClient{
		baseURL:    strings.TrimRight(strings.TrimSpace(cfg.APIURL), "/"),
		storeID:    strings.TrimSpace(cfg.StoreID),
		modelID:    strings.TrimSpace(cfg.ModelID),
		apiToken:   strings.TrimSpace(cfg.APIToken),
		httpClient: client,
	}, nil
}

type openFGACheckRequest struct {
	TupleKey             Tuple  `json:"tuple_key"`
	AuthorizationModelID string `json:"authorization_model_id,omitempty"`
}

type openFGACheckResponse struct {
	Allowed bool `json:"allowed"`
}

type openFGAListObjectsRequest struct {
	User                 string `json:"user"`
	Relation             string `json:"relation"`
	Type                 string `json:"type"`
	AuthorizationModelID string `json:"authorization_model_id,omitempty"`
}

type openFGAListObjectsResponse struct {
	Objects []string `json:"objects"`
}

type openFGAWriteTuples struct {
	TupleKeys []Tuple `json:"tuple_keys"`
}

type openFGAWriteRequest struct {
	Writes               *openFGAWriteTuples `json:"writes,omitempty"`
	Deletes              *openFGAWriteTuples `json:"deletes,omitempty"`
	AuthorizationModelID string              `json:"authorization_model_id,omitempty"`
}

// Check asks OpenFGA whether tuple holds under the configured store and model.
func (c *OpenFGAClient) Check(ctx context.Context, tuple Tuple) (bool, error) {
	reqBody := openFGACheckRequest{
		TupleKey:             tuple,
		AuthorizationModelID: c.modelID,
	}

	var respBody openFGACheckResponse
	if err := c.postJSON(ctx, "check", reqBody, &respBody); err != nil {
		return false, err
	}

	return respBody.Allowed, nil
}

// ListObjects returns all object identifiers of objectType for which user has relation.
func (c *OpenFGAClient) ListObjects(ctx context.Context, user, relation, objectType string) ([]string, error) {
	reqBody := openFGAListObjectsRequest{
		User:                 strings.TrimSpace(user),
		Relation:             strings.TrimSpace(relation),
		Type:                 strings.TrimSpace(objectType),
		AuthorizationModelID: c.modelID,
	}

	var respBody openFGAListObjectsResponse
	if err := c.postJSON(ctx, "list-objects", reqBody, &respBody); err != nil {
		return nil, err
	}

	return respBody.Objects, nil
}

// WriteTuples atomically writes and/or deletes relationship tuples in OpenFGA.
func (c *OpenFGAClient) WriteTuples(ctx context.Context, writes, deletes []Tuple) error {
	if len(writes) == 0 && len(deletes) == 0 {
		return nil
	}

	reqBody := openFGAWriteRequest{
		AuthorizationModelID: c.modelID,
	}

	if len(writes) > 0 {
		reqBody.Writes = &openFGAWriteTuples{TupleKeys: writes}
	}

	if len(deletes) > 0 {
		reqBody.Deletes = &openFGAWriteTuples{TupleKeys: deletes}
	}

	return c.postJSON(ctx, "write", reqBody, nil)
}

func (c *OpenFGAClient) postJSON(ctx context.Context, operation string, payload, out any) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("%w: marshal openfga %s request: %w", ErrAuthorizationEngineUnavailable, operation, err)
	}

	endpoint := fmt.Sprintf("%s/stores/%s/%s", c.baseURL, url.PathEscape(c.storeID), operation)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		return fmt.Errorf("%w: build openfga %s request: %w", ErrAuthorizationEngineUnavailable, operation, err)
	}

	req.Header.Set("Content-Type", "application/json")

	if c.apiToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiToken)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: openfga %s request failed: %w", ErrAuthorizationEngineUnavailable, operation, err)
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(io.LimitReader(resp.Body, _maxOpenFGAResponseBytes))
	if err != nil {
		return fmt.Errorf("%w: read openfga %s response: %w", ErrAuthorizationEngineUnavailable, operation, err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: openfga %s returned HTTP %d: %s", ErrAuthorizationEngineUnavailable, operation, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	if out == nil {
		return nil
	}

	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%w: decode openfga %s response: %w", ErrAuthorizationEngineUnavailable, operation, err)
	}

	return nil
}

// Ensure OpenFGAClient satisfies RelationStore at compile time.
var _ RelationStore = (*OpenFGAClient)(nil)
