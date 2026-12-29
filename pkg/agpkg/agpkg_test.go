package agpkg

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
)

func mustGenerateTestKeys(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey, []byte) {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	kek := make([]byte, _aes256KeyBytes)
	if _, err := rand.Read(kek); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	return pub, priv, kek
}

func TestPackAndUnpackEncryptedSignedSkillBundle(t *testing.T) {
	t.Parallel()

	pub, priv, kek := mustGenerateTestKeys(t)
	input := map[string][]byte{
		"SKILL.md":          []byte("---\nname: soc-triage\n---\nInvestigate lateral movement.\n"),
		"scripts/triage.py": []byte("print('ok')\n"),
	}

	archive, manifest, err := Pack(input, &PackOptions{
		Kind:           KindSkill,
		Slug:           "soc-triage",
		Version:        "1.2.0",
		ScopeHint:      "global",
		EncryptKey:     kek,
		EncryptKeyID:   "ops-kek-1",
		SignPrivateKey: priv,
		SignKeyID:      "pub-key-1",
		PublishedBy:    "ops-bot",
	})
	if err != nil {
		t.Fatalf("Pack: %v", err)
	}

	if manifest.Encryption.Algorithm != EncryptionAES256GCM || manifest.Signature.Algorithm != SignatureEd25519 {
		t.Fatalf("unexpected encryption/signature metadata: %+v", manifest)
	}

	gotManifest, _, files, err := Unpack(archive, &UnpackOptions{
		DecryptKey:       kek,
		VerifyPublicKey:  pub,
		RequireSignature: true,
	})
	if err != nil {
		t.Fatalf("Unpack: %v", err)
	}

	if gotManifest.ContentSHA256 != manifest.ContentSHA256 || !bytes.Equal(files["SKILL.md"], input["SKILL.md"]) {
		t.Fatalf("round-trip mismatch: manifest=%+v files=%v", gotManifest, files)
	}
}

func TestUnpackFailsClosedOnBadKeyOrMissingDecryptKey(t *testing.T) {
	t.Parallel()

	pub, priv, kek := mustGenerateTestKeys(t)
	otherPub, _, _ := mustGenerateTestKeys(t)

	archive, _, err := Pack(map[string][]byte{"SKILL.md": []byte("# triage")}, &PackOptions{
		Kind:           KindSkill,
		Slug:           "soc-triage",
		Version:        "1.0.0",
		EncryptKey:     kek,
		SignPrivateKey: priv,
	})
	if err != nil {
		t.Fatalf("Pack: %v", err)
	}

	if _, _, _, err := Unpack(archive, &UnpackOptions{DecryptKey: kek, VerifyPublicKey: otherPub}); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong pubkey error = %v, want ErrInvalidSignature", err)
	}

	if _, _, _, err := Unpack(archive, &UnpackOptions{VerifyPublicKey: pub}); !errors.Is(err, ErrDecryptionFailed) {
		t.Fatalf("missing decrypt key error = %v, want ErrDecryptionFailed", err)
	}
}

func TestPackRejectsMissingSkillMDAndDeterministicDigest(t *testing.T) {
	t.Parallel()

	if _, _, err := Pack(map[string][]byte{"README.md": []byte("hi")}, &PackOptions{
		Kind:    KindSkill,
		Slug:    "bad-skill",
		Version: "1.0.0",
	}); !errors.Is(err, ErrInvalidPackage) {
		t.Fatalf("missing SKILL.md error = %v, want ErrInvalidPackage", err)
	}

	files := map[string][]byte{
		"SKILL.md":  []byte("# skill"),
		"assets/a":  []byte("123"),
		"scripts/b": []byte("456"),
	}

	tar1, err := EncodeDeterministicTarGz(files)
	if err != nil {
		t.Fatalf("EncodeDeterministicTarGz 1: %v", err)
	}

	tar2, err := EncodeDeterministicTarGz(files)
	if err != nil {
		t.Fatalf("EncodeDeterministicTarGz 2: %v", err)
	}

	if SHA256Digest(tar1) != SHA256Digest(tar2) {
		t.Fatal("deterministic tar.gz digests diverged")
	}
}
