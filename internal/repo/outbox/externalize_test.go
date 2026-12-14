package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	"github.com/TekkenSteve/GoAgent/pkg/eventlog"
	"github.com/stretchr/testify/require"
)

// Test blob-store failures are static sentinels, so the fakes satisfy
// err113 like production code.
var (
	errTestBlobUnreachable = errors.New("test blob store unreachable")
	errTestBlobMissing     = errors.New("test blob store: no such blob")
)

// fakeBlobStore records puts and answers gets, keyed by storage key.
type fakeBlobStore struct {
	mu   sync.Mutex
	blob map[string][]byte
	fail bool
}

func newFakeBlobStore() *fakeBlobStore {
	return &fakeBlobStore{blob: map[string][]byte{}}
}

func (s *fakeBlobStore) Put(_ context.Context, key string, payload []byte) (artifact.BlobObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.fail {
		return artifact.BlobObject{}, errTestBlobUnreachable
	}

	s.blob[key] = payload

	return artifact.BlobObject{URI: "blob://" + key, SizeBytes: int64(len(payload)), Digest: "sha256:" + key}, nil
}

func (s *fakeBlobStore) Get(_ context.Context, uri string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	body, ok := s.blob[uri[len("blob://"):]]
	if !ok {
		return nil, errTestBlobMissing
	}

	return body, nil
}

func (s *fakeBlobStore) puts() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.blob)
}

func oversizedPending(t *testing.T) *Pending {
	t.Helper()

	envelope := eventlog.Envelope{
		EventID:   "evt-1",
		EventType: "RUN_TOOL_CALL_RESULT",
		Entity:    eventlog.EntityRef{Kind: "run", ID: "run-1"},
		Payload:   json.RawMessage(`{"result":"` + strings.Repeat("x", 256) + `"}`),
	}

	value, err := envelope.Encode()
	require.NoError(t, err)

	return &Pending{ID: "evt-1", Domain: "run.timeline", Key: "run-1", Payload: value}
}

// Below the threshold a fact stays inline: claim-check must not move every
// body out of the log, only the ones the log cannot carry.
func TestPayloadExternalizerLeavesInlineFactsAlone(t *testing.T) {
	t.Parallel()

	blobs := newFakeBlobStore()
	externalizer, err := NewPayloadExternalizer(blobs, 2048)
	require.NoError(t, err)

	record := oversizedPending(t)
	before := append([]byte(nil), record.Payload...)

	require.NoError(t, externalizer.Externalize(t.Context(), record))
	require.Equal(t, before, record.Payload)
	require.Zero(t, blobs.puts())
}

// Above the threshold the body moves to the blob store and the envelope
// carries the reference — and the stored bytes are exactly the fact's body.
func TestPayloadExternalizerExternalizesOversizedFacts(t *testing.T) {
	t.Parallel()

	blobs := newFakeBlobStore()
	externalizer, err := NewPayloadExternalizer(blobs, 300)
	require.NoError(t, err)

	record := oversizedPending(t)
	original, err := eventlog.DecodeEnvelope(record.Payload)
	require.NoError(t, err)

	require.NoError(t, externalizer.Externalize(t.Context(), record))

	externalized, err := eventlog.DecodeEnvelope(record.Payload)
	require.NoError(t, err)
	require.Nil(t, externalized.Payload)
	require.NotNil(t, externalized.PayloadRef)
	require.Equal(t, "blob://eventlog/run.timeline/evt-1", externalized.PayloadRef.URI)
	require.Less(t, len(record.Payload), 300, "the rewritten envelope must fit the threshold")

	body, err := blobs.Get(t.Context(), externalized.PayloadRef.URI)
	require.NoError(t, err)
	require.JSONEq(t, string(original.Payload), string(body))
}

// A publish that fails and republishes re-externalizes onto the same key:
// one fact, one object, no leaked copies across retries.
func TestPayloadExternalizerConvergesOnRepublish(t *testing.T) {
	t.Parallel()

	blobs := newFakeBlobStore()
	externalizer, err := NewPayloadExternalizer(blobs, 300)
	require.NoError(t, err)

	first := oversizedPending(t)
	require.NoError(t, externalizer.Externalize(t.Context(), first))

	// The retry claims the same outbox row again — the raw payload, as the
	// source stores it — and externalizes it a second time.
	second := oversizedPending(t)
	require.NoError(t, externalizer.Externalize(t.Context(), second))

	require.Equal(t, first.Payload, second.Payload)
	require.Equal(t, 1, blobs.puts())
}

// A blob store that cannot take the body fails the externalization, and the
// drainer records the failure: an unfetchable ref would be worse than an
// unpublished fact.
func TestPayloadExternalizerFailsWhenTheBlobStoreFails(t *testing.T) {
	t.Parallel()

	blobs := newFakeBlobStore()
	blobs.fail = true

	externalizer, err := NewPayloadExternalizer(blobs, 300)
	require.NoError(t, err)

	record := oversizedPending(t)
	require.Error(t, externalizer.Externalize(t.Context(), record))
}

// A threshold without a store — or a store without a threshold — refuses to
// build: an externalizer that would silently never externalize is a
// misconfiguration named at startup.
func TestPayloadExternalizerRefusesMisassembly(t *testing.T) {
	t.Parallel()

	_, err := NewPayloadExternalizer(nil, 1024)
	require.ErrorIs(t, err, errExternalizerMisconfigured)

	_, err = NewPayloadExternalizer(newFakeBlobStore(), 0)
	require.ErrorIs(t, err, errExternalizerMisconfigured)
}

// A fact whose envelope skeleton alone exceeds the ceiling cannot be
// published at any payload size: the failure is explicit, so the drainer's
// retries end in the dead letter instead of looping on an impossible publish.
func TestPayloadExternalizerRejectsEnvelopesTheLogCannotCarry(t *testing.T) {
	t.Parallel()

	externalizer, err := NewPayloadExternalizer(newFakeBlobStore(), 32)
	require.NoError(t, err)

	err = externalizer.Externalize(t.Context(), oversizedPending(t))
	require.ErrorIs(t, err, errEnvelopeSkeletonTooLarge)
}
