package request

import "encoding/json"

// AgentOSPublishSkillRelease publishes a new immutable skill version via API or
// external ops-console webhook. Supply either tar_gz_b64 or skill_md.
type AgentOSPublishSkillRelease struct {
	SkillID             string          `json:"skill_id,omitempty"`
	Slug                string          `json:"slug" validate:"required"`
	Name                string          `json:"name,omitempty"`
	Description         string          `json:"description,omitempty"`
	Scope               string          `json:"scope" validate:"required"`
	ProjectID           string          `json:"project_id" validate:"required"`
	Source              string          `json:"source,omitempty"`
	Version             string          `json:"version" validate:"required"`
	TarGzB64            string          `json:"tar_gz_b64,omitempty"`
	SkillMD             string          `json:"skill_md,omitempty"`
	InstructionsSummary string          `json:"instructions_summary,omitempty"`
	ManifestJSON        json.RawMessage `json:"manifest_json,omitempty" swaggertype:"object"`
}

// AgentOSImportAgpkg imports an offline or signed/encrypted .agpkg v1 archive.
type AgentOSImportAgpkg struct {
	ProjectID  string `json:"project_id" validate:"required"`
	Scope      string `json:"scope,omitempty"`
	ArchiveB64 string `json:"archive_b64" validate:"required"`
}

// AgentOSUpsertSkillBinding binds a skill package to a scope and target backend
// ("*" matches every backend). Leaving pinned_version empty tracks latest_version.
type AgentOSUpsertSkillBinding struct {
	BindingID     string `json:"binding_id" validate:"required"`
	ProjectID     string `json:"project_id" validate:"required"`
	Scope         string `json:"scope" validate:"required"`
	TargetBackend string `json:"target_backend,omitempty"`
	SkillID       string `json:"skill_id" validate:"required"`
	PinnedVersion string `json:"pinned_version,omitempty"`
	Enabled       *bool  `json:"enabled,omitempty"`
}

// AgentOSRollbackSkillBinding rolls a binding back to its previous_version.
type AgentOSRollbackSkillBinding struct {
	ProjectID string `json:"project_id" validate:"required"`
}
