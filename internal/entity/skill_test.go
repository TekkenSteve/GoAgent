package entity

import (
	"errors"
	"testing"
)

func TestMergeSkillCandidatesFourTierPrecedenceAndDeterministicRev(t *testing.T) {
	t.Parallel()

	candidates := []BoundSkillCandidate{
		{BindingScope: SkillScopeGlobal, TargetBackend: "*", SkillID: "s-global", Slug: "soc-triage", Version: "1.0.0", ContentSHA256: "sha256:aaa"},
		{BindingScope: SkillScopeAccount, TargetBackend: "*", SkillID: "s-acct", Slug: "soc-triage", Version: "1.1.0", ContentSHA256: "sha256:bbb"},
		{BindingScope: SkillScopeProject, TargetBackend: "python-soc", SkillID: "s-proj-spec", Slug: "soc-triage", Version: "1.2.0", ContentSHA256: "sha256:ccc"},
		{BindingScope: SkillScopeProject, TargetBackend: "*", SkillID: "s-proj-wild", Slug: "soc-triage", Version: "1.1.5", ContentSHA256: "sha256:bbb5"},
		{BindingScope: SkillScopeUser, TargetBackend: "*", SkillID: "s-user", Slug: "my-private", Version: "0.1.0", ContentSHA256: "sha256:ddd"},
	}

	m1 := MergeSkillCandidates("python-soc", candidates)
	if len(m1.Skills) != 2 {
		t.Fatalf("merged skills count = %d, want 2", len(m1.Skills))
	}

	if m1.Skills[0].Slug != "my-private" || m1.Skills[1].Slug != "soc-triage" || m1.Skills[1].Version != "1.2.0" {
		t.Fatalf("unexpected merged skills: %+v", m1.Skills)
	}

	// Changing input order produces identical deterministic ManifestRev.
	reversed := []BoundSkillCandidate{candidates[4], candidates[3], candidates[2], candidates[1], candidates[0]}
	m2 := MergeSkillCandidates("python-soc", reversed)

	if m1.ManifestRev != m2.ManifestRev {
		t.Fatalf("ManifestRev not deterministic: %s vs %s", m1.ManifestRev, m2.ManifestRev)
	}

	// Updating one skill version changes ManifestRev so next turn hot-syncs.
	candidates[2].Version = "1.3.0"
	candidates[2].ContentSHA256 = "sha256:eee"
	m3 := MergeSkillCandidates("python-soc", candidates)

	if m3.ManifestRev == m1.ManifestRev {
		t.Fatal("expected ManifestRev to advance after version update")
	}
}

func TestValidateScopeOwnersEnforcesFourTierRules(t *testing.T) {
	t.Parallel()

	if err := ValidateScopeOwners(SkillScopeGlobal, "", "", ""); err != nil {
		t.Fatalf("global valid: %v", err)
	}

	if err := ValidateScopeOwners(SkillScopeGlobal, "acct-1", "", ""); !errors.Is(err, ErrInvalidSkill) {
		t.Fatalf("global with account = %v, want ErrInvalidSkill", err)
	}

	if err := ValidateScopeOwners(SkillScopeProject, "acct-1", "", ""); !errors.Is(err, ErrInvalidSkill) {
		t.Fatalf("project without project_id = %v, want ErrInvalidSkill", err)
	}

	if err := ValidateScopeOwners(SkillScopeUser, "acct-1", "proj-1", "alice"); err != nil {
		t.Fatalf("user valid: %v", err)
	}
}
