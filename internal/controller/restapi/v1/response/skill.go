package response

import (
	"encoding/json"
	"time"
)

// AgentOSSkillPackage is the public REST view of one skill package.
type AgentOSSkillPackage struct {
	SkillID       string          `json:"skill_id"`
	Slug          string          `json:"slug"`
	Name          string          `json:"name"`
	Description   string          `json:"description,omitempty"`
	Scope         string          `json:"scope"`
	AccountID     string          `json:"account_id,omitempty"`
	ProjectID     string          `json:"project_id,omitempty"`
	OwnerUserID   string          `json:"owner_user_id,omitempty"`
	Source        string          `json:"source"`
	LatestVersion string          `json:"latest_version,omitempty"`
	Enabled       bool            `json:"enabled"`
	Metadata      json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// AgentOSSkillVersion is the public REST view of one immutable skill version.
type AgentOSSkillVersion struct {
	VersionID           string          `json:"version_id"`
	SkillID             string          `json:"skill_id"`
	Scope               string          `json:"scope"`
	Version             string          `json:"version"`
	ContentSHA256       string          `json:"content_sha256"`
	SizeBytes           int64           `json:"size_bytes"`
	Encrypted           bool            `json:"encrypted"`
	InstructionsSummary string          `json:"instructions_summary,omitempty"`
	ManifestJSON        json.RawMessage `json:"manifest_json,omitempty" swaggertype:"object"`
	PublishedBy         string          `json:"published_by,omitempty"`
	CreatedAt           time.Time       `json:"created_at"`
}

// AgentOSSkillReleaseReceipt is returned when publishing or importing a skill release.
type AgentOSSkillReleaseReceipt struct {
	Package AgentOSSkillPackage `json:"package"`
	Version AgentOSSkillVersion `json:"version"`
	Replay  bool                `json:"replay"`
}

// AgentOSSkillBinding is the public REST view of one skill-to-backend binding.
type AgentOSSkillBinding struct {
	BindingID       string    `json:"binding_id"`
	Scope           string    `json:"scope"`
	AccountID       string    `json:"account_id,omitempty"`
	ProjectID       string    `json:"project_id,omitempty"`
	OwnerUserID     string    `json:"owner_user_id,omitempty"`
	TargetBackend   string    `json:"target_backend"`
	SkillID         string    `json:"skill_id"`
	PinnedVersion   string    `json:"pinned_version,omitempty"`
	PreviousVersion string    `json:"previous_version,omitempty"`
	Enabled         bool      `json:"enabled"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// AgentOSResolvedSkill is one winning skill inside an effective turn manifest.
type AgentOSResolvedSkill struct {
	SkillID             string `json:"skill_id"`
	Slug                string `json:"slug"`
	Name                string `json:"name"`
	Version             string `json:"version"`
	ContentSHA256       string `json:"content_sha256"`
	Scope               string `json:"scope"`
	SizeBytes           int64  `json:"size_bytes"`
	BlobPath            string `json:"blob_path"`
	InstructionsSummary string `json:"instructions_summary,omitempty"`
}

// AgentOSResolvedSkillManifest is the deterministic 4-tier effective skill snapshot.
type AgentOSResolvedSkillManifest struct {
	ManifestRev   string                 `json:"manifest_rev"`
	TargetBackend string                 `json:"target_backend"`
	Skills        []AgentOSResolvedSkill `json:"skills"`
}
