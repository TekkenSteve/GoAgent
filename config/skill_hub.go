package config

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

const _skillAES256KeyBytes = 32

// ErrInvalidSkillHubConfig reports malformed base64 or wrong-length Skill Hub import keys.
var ErrInvalidSkillHubConfig = errors.New("invalid skill hub import key config")

// SkillImportKeys holds decoded optional encryption/signature verification keys
// for POST /v1/agentos/catalog/skills/import (.agpkg).
type SkillImportKeys struct {
	DecryptKey       []byte
	VerifyPublicKey  ed25519.PublicKey
	RequireSignature bool
}

// SkillImportKeys decodes and validates the configured Skill Hub .agpkg import keys.
func (c *AgentOS) SkillImportKeys() (SkillImportKeys, error) {
	keys := SkillImportKeys{
		RequireSignature: c.SkillImportRequireSignature,
	}

	if raw := strings.TrimSpace(c.SkillImportDecryptKeyB64); raw != "" {
		decoded, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			return SkillImportKeys{}, fmt.Errorf("%w: decode AGENTOS_SKILL_IMPORT_DECRYPT_KEY_B64: %w", ErrInvalidSkillHubConfig, err)
		}

		if len(decoded) != _skillAES256KeyBytes {
			return SkillImportKeys{}, fmt.Errorf("%w: AGENTOS_SKILL_IMPORT_DECRYPT_KEY_B64 must decode to 32 bytes (got %d)", ErrInvalidSkillHubConfig, len(decoded))
		}

		keys.DecryptKey = decoded
	}

	if raw := strings.TrimSpace(c.SkillImportVerifyPubKeyB64); raw != "" {
		decoded, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			return SkillImportKeys{}, fmt.Errorf("%w: decode AGENTOS_SKILL_IMPORT_VERIFY_PUBKEY_B64: %w", ErrInvalidSkillHubConfig, err)
		}

		if len(decoded) != ed25519.PublicKeySize {
			return SkillImportKeys{}, fmt.Errorf("%w: AGENTOS_SKILL_IMPORT_VERIFY_PUBKEY_B64 must decode to %d bytes (got %d)", ErrInvalidSkillHubConfig, ed25519.PublicKeySize, len(decoded))
		}

		keys.VerifyPublicKey = ed25519.PublicKey(decoded)
	}

	if keys.RequireSignature && len(keys.VerifyPublicKey) == 0 {
		return SkillImportKeys{}, fmt.Errorf("%w: AGENTOS_SKILL_IMPORT_VERIFY_PUBKEY_B64 is required when AGENTOS_SKILL_IMPORT_REQUIRE_SIGNATURE=true", ErrInvalidSkillHubConfig)
	}

	return keys, nil
}
