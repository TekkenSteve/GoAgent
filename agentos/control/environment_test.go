package control

import (
	"strings"
	"testing"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

// The environment contract: what acceptance refuses (unpinned manifests,
// unbindable leases, proofs that overclaim), and what a fingerprint
// guarantees (same manifest, same value; any pinned change, new value).

func validManifest() *EnvironmentManifest {
	return &EnvironmentManifest{
		ImageDigest:        "sha256:" + strings.Repeat("a1", 32),
		ImageRepo:          "registry.local/goagent/env",
		TemplateUID:        "tpl-goagent",
		TemplateVersion:    "2026.11.01",
		GoldenTag:          "warmed-v3",
		Runtime:            "node-22",
		VolumeLayout:       "v2",
		PreparationVersion: "prep-7",
		PolicyRef:          "policy/env-default@4",
	}
}

func TestEnvironmentManifestValidateAcceptsPinned(t *testing.T) {
	t.Parallel()

	if err := validManifest().Validate(); err != nil {
		t.Fatalf("pinned manifest rejected: %v", err)
	}
}

func TestEnvironmentManifestValidateRefusesUnpinned(t *testing.T) {
	t.Parallel()

	cases := map[string]func(m *EnvironmentManifest){
		"missing digest":     func(m *EnvironmentManifest) { m.ImageDigest = "" },
		"floating tag":       func(m *EnvironmentManifest) { m.ImageDigest = "latest" },
		"non-sha algorithm":  func(m *EnvironmentManifest) { m.ImageDigest = "sha512:" + strings.Repeat("a1", 32) },
		"short digest":       func(m *EnvironmentManifest) { m.ImageDigest = "sha256:abc" },
		"non-hex digest":     func(m *EnvironmentManifest) { m.ImageDigest = "sha256:" + strings.Repeat("zz", 32) },
		"template uid only":  func(m *EnvironmentManifest) { m.TemplateVersion = "" },
		"version only":       func(m *EnvironmentManifest) { m.TemplateUID = "" },
		"missing runtime":    func(m *EnvironmentManifest) { m.Runtime = "" },
		"missing prep":       func(m *EnvironmentManifest) { m.PreparationVersion = "" },
		"missing policy ref": func(m *EnvironmentManifest) { m.PolicyRef = "" },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			manifest := validManifest()
			mutate(manifest)

			if err := manifest.Validate(); err == nil || !strings.Contains(err.Error(), "invalid environment") {
				t.Fatalf("mutating %q accepted: %v", name, err)
			}
		})
	}
}

func TestEnvironmentManifestFingerprintIsCanonical(t *testing.T) {
	t.Parallel()

	base := validManifest()
	fingerprint := base.Fingerprint()

	// The same manifest built in a different field order fingerprints equal:
	// the encoding is canonical, not structural.
	rebuilt := &EnvironmentManifest{
		Runtime:            base.Runtime,
		PolicyRef:          base.PolicyRef,
		PreparationVersion: base.PreparationVersion,
		ImageRepo:          base.ImageRepo,
		ImageDigest:        base.ImageDigest,
		GoldenTag:          base.GoldenTag,
		VolumeLayout:       base.VolumeLayout,
		TemplateVersion:    base.TemplateVersion,
		TemplateUID:        base.TemplateUID,
	}

	if rebuilt.Fingerprint() != fingerprint {
		t.Fatal("same manifest, different fingerprint — the encoding is not canonical")
	}

	// Any pinned input changing changes the fingerprint.
	mutated := validManifest()
	mutated.PolicyRef = "policy/env-default@5"

	if mutated.Fingerprint() == fingerprint {
		t.Fatal("policy change did not change the fingerprint")
	}

	// Optional fields distinguish manifests: absent golden tag is a
	// different environment than a warmed one.
	withoutGolden := validManifest()
	withoutGolden.GoldenTag = ""

	if withoutGolden.Fingerprint() == fingerprint {
		t.Fatal("golden tag removal did not change the fingerprint")
	}

	if !strings.HasPrefix(fingerprint, "sha256:") {
		t.Fatalf("fingerprint = %q, want sha256-prefixed", fingerprint)
	}
}

func TestEnvironmentFingerprintSeparatesFieldBoundaries(t *testing.T) {
	t.Parallel()

	left := validManifest()
	right := validManifest()
	left.PreparationVersion = "prep\nruntime=other"
	left.Runtime = "runtime"
	right.PreparationVersion = "prep"
	right.Runtime = "other\nruntime=runtime"

	if left.Fingerprint() == right.Fingerprint() {
		t.Fatal("distinct field values produced the same fingerprint")
	}

	left.ImageDigest = "latest"
	if left.Fingerprint() != "" {
		t.Fatal("invalid manifest acquired a fingerprint")
	}
}

func TestEnvironmentReadyRejectsUntrustedOrEmptyEvidence(t *testing.T) {
	t.Parallel()

	cases := map[string]*EnvironmentReadiness{
		"empty":                 {Evidence: EvidenceVerified},
		"optional only":         {Evidence: EvidenceVerified, Checks: []ReadinessCheck{{Name: "optional", Passed: true}}},
		"self reported":         {Evidence: EvidenceSelfReported, Checks: []ReadinessCheck{{Name: "git", Required: true, Passed: true}}},
		"malformed fingerprint": {Evidence: EvidenceVerified, ConfigFingerprint: "sha256:invalid", Checks: []ReadinessCheck{{Name: "git", Required: true, Passed: true}}},
	}

	for name, proof := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			proof.EnvironmentID = "lease-1"
			if proof.ConfigFingerprint == "" {
				proof.ConfigFingerprint = validManifest().Fingerprint()
			}

			if proof.Ready() {
				t.Fatal("untrusted or empty evidence admitted execution")
			}
		})
	}
}

func TestEnvironmentLeaseValidate(t *testing.T) {
	t.Parallel()

	valid := func() *EnvironmentLease {
		return &EnvironmentLease{
			LeaseID:           "lease-1",
			AttemptID:         "run-1:a1",
			Provider:          BackendRef{Kind: BackendKindNative, Name: BackendNameGoAgentNative},
			ConfigFingerprint: validManifest().Fingerprint(),
			State:             LeasePending,
		}
	}

	if err := valid().Validate(); err != nil {
		t.Fatalf("valid lease rejected: %v", err)
	}

	missing := map[string]func(l *EnvironmentLease){
		"lease id":    func(l *EnvironmentLease) { l.LeaseID = "" },
		"attempt":     func(l *EnvironmentLease) { l.AttemptID = "" },
		"provider":    func(l *EnvironmentLease) { l.Provider = BackendRef{} },
		"fingerprint": func(l *EnvironmentLease) { l.ConfigFingerprint = "" },
		"state":       func(l *EnvironmentLease) { l.State = "exploded" },
	}

	for name, mutate := range missing {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lease := valid()
			mutate(lease)

			if err := lease.Validate(); err == nil {
				t.Fatalf("lease without %q accepted", name)
			}
		})
	}
}

func TestEnvironmentReadinessValidate(t *testing.T) {
	t.Parallel()

	fingerprint := validManifest().Fingerprint()

	ready := &EnvironmentReadiness{
		EnvironmentID:     "lease-1",
		ConfigFingerprint: fingerprint,
		Evidence:          EvidenceVerified,
		Checks: []ReadinessCheck{
			{Name: "git-auth", Required: true, Passed: true},
			{Name: "toolchain", Required: true, Passed: true},
			{Name: "mcp-optional", Required: false, Passed: false},
		},
	}

	if err := ready.Validate(); err != nil {
		t.Fatalf("verified readiness with passed required checks rejected: %v", err)
	}

	if !ready.Ready() {
		t.Fatal("all required checks passed, readiness not ready")
	}

	// A failed required check under a verified claim is a contradiction.
	contradiction := &EnvironmentReadiness{
		EnvironmentID:     "lease-1",
		ConfigFingerprint: fingerprint,
		Evidence:          EvidenceVerified,
		Checks:            []ReadinessCheck{{Name: "git-auth", Required: true, Passed: false}},
	}

	if err := contradiction.Validate(); err == nil {
		t.Fatal("verified readiness with a failed required check accepted")
	}

	if contradiction.Ready() {
		t.Fatal("failed required check answered ready")
	}

	// Self-reported records are valid evidence — as assertions.
	selfReported := &EnvironmentReadiness{
		EnvironmentID:     "lease-1",
		ConfigFingerprint: fingerprint,
		Evidence:          EvidenceSelfReported,
		Checks:            []ReadinessCheck{{Name: "provider-claims-all-good", Required: true, Passed: true}},
	}

	if err := selfReported.Validate(); err != nil {
		t.Fatalf("self-reported readiness rejected: %v", err)
	}

	if selfReported.Evidence == EvidenceVerified {
		t.Fatal("self-reported evidence claimed verified")
	}

	var absent *EnvironmentReadiness
	if absent.Ready() {
		t.Fatal("nil readiness answered ready")
	}

	if err := absent.Validate(); !strings.Contains(err.Error(), agentoscore.ErrInvalidEnvironment.Error()) {
		t.Fatalf("nil readiness error = %v, want the environment sentinel", err)
	}
}

func TestEnvironmentReadinessValidateRefusesIncoherentRecords(t *testing.T) {
	t.Parallel()

	fingerprint := validManifest().Fingerprint()

	invalid := map[string]func(r *EnvironmentReadiness){
		"environment":   func(r *EnvironmentReadiness) { r.EnvironmentID = "" },
		"fingerprint":   func(r *EnvironmentReadiness) { r.ConfigFingerprint = "not-a-fingerprint" },
		"evidence kind": func(r *EnvironmentReadiness) { r.Evidence = "trust-me" },
		"check name": func(r *EnvironmentReadiness) {
			r.Checks = []ReadinessCheck{{Required: true, Passed: true}}
		},
		"duplicate check": func(r *EnvironmentReadiness) {
			r.Checks = []ReadinessCheck{
				{Name: "git-auth", Required: true, Passed: true},
				{Name: "git-auth", Required: true, Passed: true},
			}
		},
	}

	for name, mutate := range invalid {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			record := &EnvironmentReadiness{
				EnvironmentID:     "lease-1",
				ConfigFingerprint: fingerprint,
				Evidence:          EvidenceVerified,
				Checks:            []ReadinessCheck{{Name: "git-auth", Required: true, Passed: true}},
			}
			mutate(record)

			if err := record.Validate(); err == nil {
				t.Fatalf("readiness with %q accepted", name)
			}
		})
	}
}
