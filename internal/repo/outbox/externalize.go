package outbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	"github.com/TekkenSteve/GoAgent/pkg/eventlog"
)

// errExternalizerMisconfigured reports an externalizer assembled without the
// pieces its contract needs, and errEnvelopeSkeletonTooLarge reports a fact
// whose envelope alone exceeds the log's ceiling. Static, so the wrap sites
// satisfy err113.
var (
	errExternalizerMisconfigured = errors.New("payload externalizer: threshold and blob store are required together")
	errEnvelopeSkeletonTooLarge  = errors.New("payload externalizer: envelope skeleton exceeds the log payload ceiling")
)

// PayloadExternalizer keeps oversized fact bodies out of the log: below the
// threshold a fact is published inline; above it, the body is stored in a
// blob store first and the fact carries the reference — claim-check, so the
// log's own payload ceiling is never the ceiling on a fact's size.
//
// The threshold is the broker's max payload, set by the deployment: it is the
// one number the log and this externalizer must agree on, and duplicating it
// anywhere else is how an oversized record slips through.
type PayloadExternalizer struct {
	blobs     artifact.BlobStore
	threshold int
}

// NewPayloadExternalizer builds an externalizer over a blob store. A
// non-positive threshold refuses to build: an externalizer that never
// externalizes is a misconfiguration named loudly, not a quiet no-op.
func NewPayloadExternalizer(blobs artifact.BlobStore, threshold int) (*PayloadExternalizer, error) {
	if blobs == nil || threshold <= 0 {
		return nil, errExternalizerMisconfigured
	}

	return &PayloadExternalizer{blobs: blobs, threshold: threshold}, nil
}

// Externalize rewrites one pending record in place when its encoded fact
// exceeds the threshold. The blob key is the fact's identity, so a
// republish after a crash overwrites the same object instead of leaking a
// second copy, and the body is stored before the referencing record is
// published — a ref is never a dangling promise.
func (e *PayloadExternalizer) Externalize(ctx context.Context, record *Pending) error {
	if len(record.Payload) <= e.threshold {
		return nil
	}

	envelope, err := eventlog.DecodeEnvelope(record.Payload)
	if err != nil {
		return fmt.Errorf("outbox externalizer - decode %s: %w", record.ID, err)
	}

	if envelope.PayloadRef != nil {
		// Already externalized — an earlier attempt stored the body and the
		// rewrite happened; only the publish failed.
		return nil
	}

	object, err := e.blobs.Put(ctx, externalBlobKey(record), envelope.Payload)
	if err != nil {
		return fmt.Errorf("outbox externalizer - store body %s: %w", record.ID, err)
	}

	envelope.Payload = nil
	envelope.PayloadRef = &eventlog.PayloadReference{
		URI:       object.URI,
		SizeBytes: object.SizeBytes,
		Digest:    object.Digest,
	}

	value, err := envelope.Encode()
	if err != nil {
		return fmt.Errorf("outbox externalizer - encode %s: %w", record.ID, err)
	}

	// The reference envelope is the smallest this fact can ever be on the
	// wire. If even that exceeds the ceiling, the log cannot carry this fact
	// at any payload size — the drainer records the failure and the record
	// reaches the dead letter, because no retry shrinks an envelope.
	if len(value) > e.threshold {
		return fmt.Errorf("%w: %s: %d bytes", errEnvelopeSkeletonTooLarge, record.ID, len(value))
	}

	record.Payload = value

	return nil
}

// externalBlobKey is the storage key for one fact's externalized body. It
// derives from the fact's identity alone, so redelivery and republish
// converge on one object.
func externalBlobKey(record *Pending) string {
	return "eventlog/" + record.Domain + "/" + record.ID
}
