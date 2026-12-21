package config

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"testing"
)

func TestSkillImportKeysDecodeAndValidate(t *testing.T) {
	t.Parallel()

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	cfg := AgentOS{
		SkillImportDecryptKeyB64:    base64.StdEncoding.EncodeToString(kek),
		SkillImportVerifyPubKeyB64:  base64.StdEncoding.EncodeToString(pub),
		SkillImportRequireSignature: true,
	}

	keys, err := cfg.SkillImportKeys()
	if err != nil {
		t.Fatalf("SkillImportKeys: %v", err)
	}

	if len(keys.DecryptKey) != 32 || len(keys.VerifyPublicKey) != ed25519.PublicKeySize || !keys.RequireSignature {
		t.Fatalf("unexpected decoded keys: %+v", keys)
	}

	badSig := AgentOS{SkillImportRequireSignature: true}
	if _, err := badSig.SkillImportKeys(); !errors.Is(err, ErrInvalidSkillHubConfig) {
		t.Fatalf("require signature without pubkey err = %v, want ErrInvalidSkillHubConfig", err)
	}

	badLen := AgentOS{SkillImportDecryptKeyB64: base64.StdEncoding.EncodeToString([]byte("short"))}
	if _, err := badLen.SkillImportKeys(); !errors.Is(err, ErrInvalidSkillHubConfig) {
		t.Fatalf("short decrypt key err = %v, want ErrInvalidSkillHubConfig", err)
	}
}
