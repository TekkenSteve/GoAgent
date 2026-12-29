package control

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

// Environment lease states — the lifecycle an attempt's temporary execution
// isolation instance moves through. Ready is an accepted fact, not an
// assumption: it follows readiness evidence, never the provider merely
// existing.
const (
	// LeasePending marks a lease whose environment is being prepared.
	LeasePending = "pending"
	// LeaseReady marks a lease whose environment passed its acceptance
	// checks against the manifest the lease recorded.
	LeaseReady = "ready"
	// LeaseReleased marks a lease whose environment was reclaimed. Releasing
	// the environment does not undo external effects already committed —
	// §3.3 of the architecture document.
	LeaseReleased = "released"
)

// EvidenceKind records who vouches for a fact. A remote's own claim about
// itself is evidence, but never verification: the platform records it as
// self-reported and must not present it as proven (§3.1 — fixed revisions
// make references traceable, not outputs verified).
type EvidenceKind string

const (
	// EvidenceVerified: the platform ran the check and observed the outcome.
	EvidenceVerified EvidenceKind = "verified"
	// EvidenceSelfReported: the environment's provider asserted the fact;
	// recorded as an assertion, never treated as an observation.
	EvidenceSelfReported EvidenceKind = "self-reported"
)

// EnvironmentManifest is the joint version manifest (联合版本清单): every
// version-bearing input of an execution environment, pinned together so one
// reference identifies the whole preparation — image, template, golden
// snapshot, runtime, volume layout, preparation tooling, and the policy the
// environment runs under. A floating tag is a pointer to whatever it resolves
// to today; only a digest is a version, which is why the image pins by
// digest and the template pins UID and version together.
type EnvironmentManifest struct {
	// ImageDigest pins the environment image: "sha256:" followed by 64 hex
	// characters. Required — an unpinned image is not a version.
	ImageDigest string `json:"image_digest"`
	// ImageRepo is the human-readable repository the digest belongs to.
	// Informational; the digest is the pin.
	ImageRepo string `json:"image_repo,omitempty"`
	// TemplateUID and TemplateVersion pin the Substrate template together:
	// a UID without a version points at whatever the provider latest-built,
	// which is the same unpinnedness a floating tag has.
	TemplateUID     string `json:"template_uid,omitempty"`
	TemplateVersion string `json:"template_version,omitempty"`
	// GoldenTag names a pre-warmed snapshot path. Using it is a runtime
	// decision (the tag must be published before CreateActor); recording it
	// here pins which snapshot family the environment accepts.
	GoldenTag string `json:"golden_tag,omitempty"`
	// Runtime identifies the runtime inside the image (toolchain major,
	// language version) — the thing wakeup probes and checks run against.
	Runtime string `json:"runtime"`
	// VolumeLayout versions the volume layout: mounts that move between
	// layouts are not the same environment.
	VolumeLayout string `json:"volume_layout,omitempty"`
	// PreparationVersion pins the preparation and check tooling: the same
	// manifest with different check code is a different contract.
	PreparationVersion string `json:"preparation_version"`
	// PolicyRef references the policy the environment runs under (outbound
	// rules, capability grants). The reference is recorded, not inlined —
	// policy text lives in the policy system.
	PolicyRef string `json:"policy_ref"`
}

// Validate refuses what acceptance must refuse: unpinned images, half-pinned
// templates, and manifests missing the fields that make the reference
// traceable.
func (m *EnvironmentManifest) Validate() error {
	if m == nil {
		return fmt.Errorf("%w: environment manifest is required", agentoscore.ErrInvalidEnvironment)
	}

	if err := validateImageDigest(m.ImageDigest); err != nil {
		return err
	}

	if (m.TemplateUID == "") != (m.TemplateVersion == "") {
		return fmt.Errorf("%w: template must pin UID and version together", agentoscore.ErrInvalidEnvironment)
	}

	if m.Runtime == "" {
		return fmt.Errorf("%w: runtime is required", agentoscore.ErrInvalidEnvironment)
	}

	if m.PreparationVersion == "" {
		return fmt.Errorf("%w: preparation version is required", agentoscore.ErrInvalidEnvironment)
	}

	if m.PolicyRef == "" {
		return fmt.Errorf("%w: policy reference is required", agentoscore.ErrInvalidEnvironment)
	}

	return nil
}

// Fingerprint hashes a versioned JSON encoding of every manifest field.
// String escaping prevents field-boundary collisions. Invalid manifests have
// no fingerprint. Proofs issued against the earlier line-based encoding must
// be reissued; they are not silently trusted under this encoding.
func (m *EnvironmentManifest) Fingerprint() string {
	if err := m.Validate(); err != nil {
		return ""
	}

	encoded, err := json.Marshal(m)
	if err != nil {
		return ""
	}

	sum := sha256.Sum256(append([]byte("agentos/environment/2\n"), encoded...))

	return "sha256:" + hex.EncodeToString(sum[:])
}

// EnvironmentLease is an attempt's temporary execution isolation instance
// (§3.3 Sandbox lease): the durable association between one dispatch and the
// environment it runs in. The lease holds the provider reference, the actor
// identity the provider can verify (namespace/name plus the server-side UID,
// so a same-named recreated actor is a different resource), and the manifest
// fingerprint the environment was accepted against. Destroying the process
// is not revoking committed external effects — the lease records what ran,
// it does not undo it.
type EnvironmentLease struct {
	LeaseID string `json:"lease_id"`
	// AttemptID binds the lease to one dispatch attempt: a re-driven run
	// associates its environments attempt by attempt, never by guesswork.
	AttemptID         string     `json:"attempt_id"`
	Provider          BackendRef `json:"provider"`
	ActorRef          string     `json:"actor_ref,omitempty"`
	ServerUID         string     `json:"server_uid,omitempty"`
	ConfigFingerprint string     `json:"config_fingerprint"`
	State             string     `json:"state"`
}

// Validate refuses leases that cannot be reconciled later: missing
// identities, a lease without its manifest binding, and states outside the
// lifecycle.
func (l *EnvironmentLease) Validate() error {
	if l == nil {
		return fmt.Errorf("%w: environment lease is required", agentoscore.ErrInvalidEnvironment)
	}

	if l.LeaseID == "" {
		return fmt.Errorf("%w: lease id is required", agentoscore.ErrInvalidEnvironment)
	}

	if l.AttemptID == "" {
		return fmt.Errorf("%w: lease must name its attempt", agentoscore.ErrInvalidEnvironment)
	}

	if l.Provider.Kind == "" || l.Provider.Name == "" {
		return fmt.Errorf("%w: lease must name its provider", agentoscore.ErrInvalidEnvironment)
	}

	if err := validateFingerprint(l.ConfigFingerprint); err != nil {
		return err
	}

	switch l.State {
	case LeasePending, LeaseReady, LeaseReleased:
		return nil
	default:
		return fmt.Errorf("%w: lease state %q is not a lifecycle state", agentoscore.ErrInvalidEnvironment, l.State)
	}
}

// EnvironmentReadiness is the acceptance proof: what was checked, by whom,
// against which environment and manifest version. Golden snapshots and
// provider readiness endpoints are inputs to this record, never substitutes
// for it — a warmed image with no Git credentials fails a task that needs
// them, and only the checks' real outcomes can say which it is.
type EnvironmentReadiness struct {
	EnvironmentID     string           `json:"environment_id"`
	ConfigFingerprint string           `json:"config_fingerprint"`
	Evidence          EvidenceKind     `json:"evidence"`
	Checks            []ReadinessCheck `json:"checks"`
}

// ReadinessCheck is one named check with its observed outcome. A required
// check that did not run is a failure — "skipped" is not "passed".
type ReadinessCheck struct {
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Passed   bool   `json:"passed"`
	Detail   string `json:"detail,omitempty"`
}

// Validate refuses proofs that cannot mean what they claim: a verified
// readiness with a failed (or absent) required check is a contradiction, and
// a self-reported record never becomes verified by saying so.
func (r *EnvironmentReadiness) Validate() error {
	if r == nil {
		return fmt.Errorf("%w: environment readiness is required", agentoscore.ErrInvalidEnvironment)
	}

	if r.EnvironmentID == "" {
		return fmt.Errorf("%w: readiness must name its environment", agentoscore.ErrInvalidEnvironment)
	}

	if err := validateFingerprint(r.ConfigFingerprint); err != nil {
		return err
	}

	switch r.Evidence {
	case EvidenceVerified:
	case EvidenceSelfReported:
	default:
		return fmt.Errorf("%w: evidence kind %q is not known", agentoscore.ErrInvalidEnvironment, r.Evidence)
	}

	return validateReadinessChecks(r)
}

// validateReadinessChecks enforces the per-check shape rules: names are
// required and unique, and — because only observation may carry the verified
// claim — a verified record whose required checks did not all pass
// contradicts itself.
func validateReadinessChecks(r *EnvironmentReadiness) error {
	seen := make(map[string]bool, len(r.Checks))

	for i := range r.Checks {
		check := r.Checks[i]
		if check.Name == "" {
			return fmt.Errorf("%w: check name is required", agentoscore.ErrInvalidEnvironment)
		}

		if seen[check.Name] {
			return fmt.Errorf("%w: check %q recorded twice", agentoscore.ErrInvalidEnvironment, check.Name)
		}

		seen[check.Name] = true

		if r.Evidence == EvidenceVerified && check.Required && !check.Passed {
			return fmt.Errorf("%w: verified readiness with failed required check %q", agentoscore.ErrInvalidEnvironment, check.Name)
		}
	}

	return nil
}

// Ready requires valid, verified evidence and at least one passed required
// check. Self-reported assertions and empty check sets never admit execution.
// Providers must also match this proof to the expected environment, manifest,
// and required check definition; shape validation alone cannot establish trust.
func (r *EnvironmentReadiness) Ready() bool {
	if r.Validate() != nil || r.Evidence != EvidenceVerified {
		return false
	}

	for i := range r.Checks {
		if r.Checks[i].Required {
			return true
		}
	}

	return false
}

func validateImageDigest(digest string) error {
	if digest == "" {
		return fmt.Errorf("%w: image digest is required — a floating tag is not a version", agentoscore.ErrInvalidEnvironment)
	}

	algorithm, encoded, found := strings.Cut(digest, ":")
	if !found || algorithm != "sha256" || len(encoded) != sha256HexLen {
		return fmt.Errorf("%w: image digest %q is not sha256:<64 hex>", agentoscore.ErrInvalidEnvironment, digest)
	}

	for i := range encoded {
		if !isHexDigit(encoded[i]) {
			return fmt.Errorf("%w: image digest %q is not hex", agentoscore.ErrInvalidEnvironment, digest)
		}
	}

	return nil
}

func validateFingerprint(fingerprint string) error {
	if fingerprint == "" {
		return fmt.Errorf("%w: config fingerprint is required — proof must bind to a manifest version", agentoscore.ErrInvalidEnvironment)
	}

	// Fingerprints come from EnvironmentManifest.Fingerprint; anything else
	// is not a binding, it is a label.
	if validateImageDigest(fingerprint) != nil {
		return fmt.Errorf("%w: config fingerprint %q is not a manifest fingerprint", agentoscore.ErrInvalidEnvironment, fingerprint)
	}

	return nil
}

const sha256HexLen = 64

func isHexDigit(ch byte) bool {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')
}
