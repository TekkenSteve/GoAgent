// Package agpkg implements the cross-domain .agpkg v1 content distribution
// archive format documented in docs/architecture/content-distribution-contract.md.
//
// A .agpkg archive is a zip file containing:
//   - manifest.json: metadata, content SHA-256, optional encryption envelope, and optional Ed25519 signature.
//   - payload.tar.gz (or payload.tar.gz.enc when encrypted with AES-256-GCM).
//
// The same format serves GoAgent Skill Hub (kind="skill", agentskills/v1) and
// external business domains (presets, playbooks, Kardcraft packs, etc.).
package agpkg

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"
)

const (
	// SpecVersionV1 is the canonical .agpkg format version.
	SpecVersionV1 = "agpkg/v1"
	// KindSkill marks an Agent Skills package (must contain SKILL.md).
	KindSkill = "skill"
	// EncryptionNone indicates an unencrypted payload.tar.gz.
	EncryptionNone = "none"
	// EncryptionAES256GCM indicates AES-256-GCM envelope encryption.
	EncryptionAES256GCM = "aes-256-gcm"
	// SignatureEd25519 indicates Ed25519 manifest signing.
	SignatureEd25519 = "ed25519"

	_manifestFileName               = "manifest.json"
	_plainPayloadFileName           = "payload.tar.gz"
	_encryptedPayloadFileName       = "payload.tar.gz.enc"
	_aes256KeyBytes                 = 32
	_maxArchiveEntryBytes           = 32 << 20
	_defaultTarFileMode       int64 = 0o644
)

var (
	// ErrInvalidPackage reports a malformed or non-compliant .agpkg archive.
	ErrInvalidPackage = errors.New("agpkg: invalid package")
	// ErrInvalidSignature reports a missing or invalid Ed25519 signature.
	ErrInvalidSignature = errors.New("agpkg: invalid signature")
	// ErrDecryptionFailed reports a missing key or failed AES-256-GCM decryption.
	ErrDecryptionFailed = errors.New("agpkg: decryption failed")
	// ErrDigestMismatch reports a payload whose SHA-256 does not match manifest.json.
	ErrDigestMismatch = errors.New("agpkg: content digest mismatch")
)

// Compatibility describes runtime compatibility requirements for a bundle.
type Compatibility struct {
	SkillSpec        string   `json:"skill_spec,omitempty"`
	RequiredMCPTools []string `json:"required_mcp_tools,omitempty"`
}

// Encryption describes optional AES-256-GCM envelope encryption of payload.tar.gz.
type Encryption struct {
	Algorithm     string `json:"algorithm"`
	KeyID         string `json:"key_id,omitempty"`
	NonceB64      string `json:"nonce_b64,omitempty"`
	WrappedDEKB64 string `json:"wrapped_dek_b64,omitempty"`
	WrapNonceB64  string `json:"wrap_nonce_b64,omitempty"`
}

// Signature describes optional Ed25519 authenticity signing of the canonical manifest.
type Signature struct {
	Algorithm string `json:"algorithm,omitempty"`
	KeyID     string `json:"key_id,omitempty"`
	ValueB64  string `json:"value_b64,omitempty"`
}

// Manifest is the manifest.json document inside a .agpkg v1 archive.
type Manifest struct {
	SpecVersion   string        `json:"spec_version"`
	Kind          string        `json:"kind"`
	Slug          string        `json:"slug"`
	Version       string        `json:"version"`
	ScopeHint     string        `json:"scope_hint,omitempty"`
	ContentSHA256 string        `json:"content_sha256"`
	PayloadFile   string        `json:"payload_file"`
	Compatibility Compatibility `json:"compatibility,omitzero"`
	Encryption    Encryption    `json:"encryption,omitzero"`
	Signature     Signature     `json:"signature,omitzero"`
	PublishedBy   string        `json:"published_by,omitempty"`
	PublishedAt   time.Time     `json:"published_at,omitzero"`
}

// PackOptions configures .agpkg archive generation.
type PackOptions struct {
	Kind           string
	Slug           string
	Version        string
	ScopeHint      string
	Compatibility  Compatibility
	PublishedBy    string
	PublishedAt    time.Time
	EncryptKey     []byte // Optional 32-byte AES-256 KEK for envelope encryption.
	EncryptKeyID   string
	SignPrivateKey ed25519.PrivateKey // Optional Ed25519 private key for manifest signing.
	SignKeyID      string
}

// UnpackOptions configures .agpkg verification and decryption.
type UnpackOptions struct {
	DecryptKey       []byte            // Optional 32-byte AES-256 KEK to unwrap encrypted bundles.
	VerifyPublicKey  ed25519.PublicKey // Optional Ed25519 public key for signature verification.
	RequireSignature bool              // Fail closed if the archive is unsigned.
}

func preparePackOptions(files map[string][]byte, opts *PackOptions) (kind string, publishedAt time.Time, err error) {
	if opts == nil || strings.TrimSpace(opts.Slug) == "" || strings.TrimSpace(opts.Version) == "" {
		return "", time.Time{}, fmt.Errorf("%w: slug and version are required", ErrInvalidPackage)
	}

	kind = strings.TrimSpace(opts.Kind)
	if kind == "" {
		kind = KindSkill
	}

	if kind == KindSkill && !hasSkillMarkdown(files) {
		return "", time.Time{}, fmt.Errorf("%w: skill package must contain SKILL.md", ErrInvalidPackage)
	}

	publishedAt = opts.PublishedAt.UTC()
	if publishedAt.IsZero() {
		publishedAt = time.Now().UTC()
	}

	return kind, publishedAt, nil
}

// Pack builds a deterministic .agpkg v1 archive from files (relative paths -> bytes).
func Pack(files map[string][]byte, opts *PackOptions) ([]byte, Manifest, error) {
	kind, publishedAt, err := preparePackOptions(files, opts)
	if err != nil {
		return nil, Manifest{}, err
	}

	tarGz, err := EncodeDeterministicTarGz(files)
	if err != nil {
		return nil, Manifest{}, err
	}

	payloadBytes, payloadName, encMeta, err := maybeEncryptPayload(tarGz, opts.EncryptKey, opts.EncryptKeyID)
	if err != nil {
		return nil, Manifest{}, err
	}

	manifest := Manifest{
		SpecVersion:   SpecVersionV1,
		Kind:          kind,
		Slug:          strings.TrimSpace(opts.Slug),
		Version:       strings.TrimSpace(opts.Version),
		ScopeHint:     strings.TrimSpace(opts.ScopeHint),
		ContentSHA256: SHA256Digest(tarGz),
		PayloadFile:   payloadName,
		Compatibility: opts.Compatibility,
		Encryption:    encMeta,
		PublishedBy:   strings.TrimSpace(opts.PublishedBy),
		PublishedAt:   publishedAt,
	}

	if len(opts.SignPrivateKey) > 0 {
		sig, err := signManifest(&manifest, opts.SignPrivateKey, opts.SignKeyID)
		if err != nil {
			return nil, Manifest{}, err
		}

		manifest.Signature = sig
	}

	archiveBytes, err := buildZipArchive(&manifest, payloadName, payloadBytes)
	if err != nil {
		return nil, Manifest{}, err
	}

	return archiveBytes, manifest, nil
}

// Unpack validates, verifies signature, optionally decrypts, checks SHA-256,
// and extracts a .agpkg v1 archive.
func Unpack(archive []byte, opts *UnpackOptions) (manifest Manifest, plainTarGz []byte, files map[string][]byte, err error) {
	if opts == nil {
		opts = &UnpackOptions{}
	}

	manifest, payloadBytes, err := readZipArchive(archive)
	if err != nil {
		return Manifest{}, nil, nil, err
	}

	if err := verifyManifestSignature(&manifest, opts); err != nil {
		return Manifest{}, nil, nil, err
	}

	plainTarGz, err = maybeDecryptPayload(&manifest.Encryption, payloadBytes, opts.DecryptKey)
	if err != nil {
		return Manifest{}, nil, nil, err
	}

	if SHA256Digest(plainTarGz) != manifest.ContentSHA256 {
		return Manifest{}, nil, nil, fmt.Errorf("%w: expected %s", ErrDigestMismatch, manifest.ContentSHA256)
	}

	files, err = ExtractTarGz(plainTarGz)
	if err != nil {
		return Manifest{}, nil, nil, err
	}

	if manifest.Kind == KindSkill && !hasSkillMarkdown(files) {
		return Manifest{}, nil, nil, fmt.Errorf("%w: skill package missing SKILL.md", ErrInvalidPackage)
	}

	return manifest, plainTarGz, files, nil
}

// SHA256Digest returns a "sha256:<hex>" digest for data.
func SHA256Digest(data []byte) string {
	sum := sha256.Sum256(data)

	return "sha256:" + hex.EncodeToString(sum[:])
}

// EncodeDeterministicTarGz writes files in sorted path order with zeroed
// timestamps so identical skill trees always yield the exact same SHA-256.
func EncodeDeterministicTarGz(files map[string][]byte) ([]byte, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("%w: package has no files", ErrInvalidPackage)
	}

	names := make([]string, 0, len(files))
	for raw := range files {
		clean, err := CleanRelativePath(raw)
		if err != nil {
			return nil, err
		}

		names = append(names, clean)
	}

	slices.Sort(names)

	var buf bytes.Buffer

	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)

	for _, name := range names {
		data := findFileData(files, name)
		hdr := &tar.Header{
			Name:     name,
			Mode:     _defaultTarFileMode,
			Size:     int64(len(data)),
			Typeflag: tar.TypeReg,
		}

		if err := tw.WriteHeader(hdr); err != nil {
			return nil, fmt.Errorf("write tar header %s: %w", name, err)
		}

		if _, err := tw.Write(data); err != nil {
			return nil, fmt.Errorf("write tar entry %s: %w", name, err)
		}
	}

	if err := tw.Close(); err != nil {
		return nil, fmt.Errorf("close tar: %w", err)
	}

	if err := gzw.Close(); err != nil {
		return nil, fmt.Errorf("close gzip: %w", err)
	}

	return buf.Bytes(), nil
}

// ExtractTarGz safely unpacks a tar.gz stream into memory, blocking path traversal.
func ExtractTarGz(tarGz []byte) (map[string][]byte, error) {
	gzr, err := gzip.NewReader(bytes.NewReader(tarGz))
	if err != nil {
		return nil, fmt.Errorf("%w: open gzip: %w", ErrInvalidPackage, err)
	}

	defer func() { _ = gzr.Close() }()

	tr := tar.NewReader(gzr)
	files := make(map[string][]byte)

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return nil, fmt.Errorf("%w: read tar: %w", ErrInvalidPackage, err)
		}

		if hdr.Typeflag == tar.TypeDir {
			continue
		}

		if hdr.Typeflag != tar.TypeReg {
			return nil, fmt.Errorf("%w: unsupported tar entry type %d for %q", ErrInvalidPackage, hdr.Typeflag, hdr.Name)
		}

		clean, err := CleanRelativePath(hdr.Name)
		if err != nil {
			return nil, err
		}

		content, err := io.ReadAll(io.LimitReader(tr, _maxArchiveEntryBytes))
		if err != nil {
			return nil, fmt.Errorf("%w: read tar entry %s: %w", ErrInvalidPackage, clean, err)
		}

		files[clean] = content
	}

	return files, nil
}

// CleanRelativePath normalizes a package-relative path and rejects traversal or absolute paths.
func CleanRelativePath(raw string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if trimmed == "" || strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("%w: invalid relative path %q", ErrInvalidPackage, raw)
	}

	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: path traversal rejected %q", ErrInvalidPackage, raw)
	}

	return cleaned, nil
}

func hasSkillMarkdown(files map[string][]byte) bool {
	for raw := range files {
		clean, err := CleanRelativePath(raw)
		if err == nil && clean == "SKILL.md" {
			return true
		}
	}

	return false
}

func findFileData(files map[string][]byte, clean string) []byte {
	if data, ok := files[clean]; ok {
		return data
	}

	for raw, data := range files {
		if c, err := CleanRelativePath(raw); err == nil && c == clean {
			return data
		}
	}

	return nil
}

func maybeEncryptPayload(plain, kek []byte, keyID string) (out []byte, filename string, meta Encryption, err error) {
	if len(kek) == 0 {
		return plain, _plainPayloadFileName, Encryption{Algorithm: EncryptionNone}, nil
	}

	if len(kek) != _aes256KeyBytes {
		return nil, "", Encryption{}, fmt.Errorf("%w: AES-256 encryption key must be 32 bytes", ErrInvalidPackage)
	}

	dek := make([]byte, _aes256KeyBytes)
	if _, err := rand.Read(dek); err != nil {
		return nil, "", Encryption{}, fmt.Errorf("generate DEK: %w", err)
	}

	ciphertext, payloadNonce, err := sealAESGCM(dek, plain)
	if err != nil {
		return nil, "", Encryption{}, err
	}

	wrappedDEK, wrapNonce, err := sealAESGCM(kek, dek)
	if err != nil {
		return nil, "", Encryption{}, err
	}

	meta = Encryption{
		Algorithm:     EncryptionAES256GCM,
		KeyID:         strings.TrimSpace(keyID),
		NonceB64:      base64.StdEncoding.EncodeToString(payloadNonce),
		WrappedDEKB64: base64.StdEncoding.EncodeToString(wrappedDEK),
		WrapNonceB64:  base64.StdEncoding.EncodeToString(wrapNonce),
	}

	return ciphertext, _encryptedPayloadFileName, meta, nil
}

func maybeDecryptPayload(meta *Encryption, payload, kek []byte) ([]byte, error) {
	alg := strings.TrimSpace(meta.Algorithm)
	if alg == "" || alg == EncryptionNone {
		return payload, nil
	}

	if alg != EncryptionAES256GCM {
		return nil, fmt.Errorf("%w: unsupported algorithm %q", ErrDecryptionFailed, alg)
	}

	if len(kek) != _aes256KeyBytes {
		return nil, fmt.Errorf("%w: 32-byte decryption key is required", ErrDecryptionFailed)
	}

	wrappedDEK, err := base64.StdEncoding.DecodeString(meta.WrappedDEKB64)
	if err != nil {
		return nil, fmt.Errorf("%w: decode wrapped_dek_b64: %w", ErrDecryptionFailed, err)
	}

	wrapNonce, err := base64.StdEncoding.DecodeString(meta.WrapNonceB64)
	if err != nil {
		return nil, fmt.Errorf("%w: decode wrap_nonce_b64: %w", ErrDecryptionFailed, err)
	}

	payloadNonce, err := base64.StdEncoding.DecodeString(meta.NonceB64)
	if err != nil {
		return nil, fmt.Errorf("%w: decode nonce_b64: %w", ErrDecryptionFailed, err)
	}

	dek, err := openAESGCM(kek, wrapNonce, wrappedDEK)
	if err != nil {
		return nil, fmt.Errorf("%w: unwrap DEK: %w", ErrDecryptionFailed, err)
	}

	plain, err := openAESGCM(dek, payloadNonce, payload)
	if err != nil {
		return nil, fmt.Errorf("%w: decrypt payload: %w", ErrDecryptionFailed, err)
	}

	return plain, nil
}

func sealAESGCM(key, plaintext []byte) (ciphertext, nonce []byte, err error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, err
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, err
	}

	nonce = make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, err
	}

	return aead.Seal(nil, nonce, plaintext, nil), nonce, nil
}

func openAESGCM(key, nonce, ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	if len(nonce) != aead.NonceSize() {
		return nil, fmt.Errorf("%w: invalid nonce size", ErrDecryptionFailed)
	}

	return aead.Open(nil, nonce, ciphertext, nil)
}

func canonicalManifestBytes(manifest *Manifest) ([]byte, error) {
	cp := *manifest
	cp.Signature = Signature{}

	return json.Marshal(cp)
}

func signManifest(manifest *Manifest, priv ed25519.PrivateKey, keyID string) (Signature, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return Signature{}, fmt.Errorf("%w: invalid ed25519 private key", ErrInvalidSignature)
	}

	payload, err := canonicalManifestBytes(manifest)
	if err != nil {
		return Signature{}, err
	}

	sig := ed25519.Sign(priv, payload)

	return Signature{
		Algorithm: SignatureEd25519,
		KeyID:     strings.TrimSpace(keyID),
		ValueB64:  base64.StdEncoding.EncodeToString(sig),
	}, nil
}

func verifyManifestSignature(manifest *Manifest, opts *UnpackOptions) error {
	hasSig := strings.TrimSpace(manifest.Signature.ValueB64) != ""
	if !hasSig {
		if opts.RequireSignature || len(opts.VerifyPublicKey) > 0 {
			return fmt.Errorf("%w: manifest is unsigned", ErrInvalidSignature)
		}

		return nil
	}

	if len(opts.VerifyPublicKey) == 0 {
		return nil
	}

	if manifest.Signature.Algorithm != SignatureEd25519 {
		return fmt.Errorf("%w: unsupported signature algorithm %q", ErrInvalidSignature, manifest.Signature.Algorithm)
	}

	sigBytes, err := base64.StdEncoding.DecodeString(manifest.Signature.ValueB64)
	if err != nil {
		return fmt.Errorf("%w: decode signature: %w", ErrInvalidSignature, err)
	}

	payload, err := canonicalManifestBytes(manifest)
	if err != nil {
		return err
	}

	if !ed25519.Verify(opts.VerifyPublicKey, payload, sigBytes) {
		return fmt.Errorf("%w: ed25519 verification failed", ErrInvalidSignature)
	}

	return nil
}

func buildZipArchive(manifest *Manifest, payloadName string, payloadBytes []byte) ([]byte, error) {
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer

	zw := zip.NewWriter(&buf)

	if err := writeZipEntry(zw, _manifestFileName, manifestBytes); err != nil {
		return nil, err
	}

	if err := writeZipEntry(zw, payloadName, payloadBytes); err != nil {
		return nil, err
	}

	if err := zw.Close(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func writeZipEntry(zw *zip.Writer, name string, data []byte) error {
	w, err := zw.Create(name)
	if err != nil {
		return err
	}

	_, err = w.Write(data)

	return err
}

func readZipArchive(archive []byte) (Manifest, []byte, error) {
	zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return Manifest{}, nil, fmt.Errorf("%w: open zip: %w", ErrInvalidPackage, err)
	}

	entries := make(map[string][]byte, len(zr.File))
	for _, f := range zr.File {
		data, err := readZipFile(f)
		if err != nil {
			return Manifest{}, nil, err
		}

		entries[f.Name] = data
	}

	rawManifest, ok := entries[_manifestFileName]
	if !ok {
		return Manifest{}, nil, fmt.Errorf("%w: missing %s", ErrInvalidPackage, _manifestFileName)
	}

	var manifest Manifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		return Manifest{}, nil, fmt.Errorf("%w: decode manifest: %w", ErrInvalidPackage, err)
	}

	if manifest.SpecVersion != SpecVersionV1 {
		return Manifest{}, nil, fmt.Errorf("%w: unsupported spec_version %q", ErrInvalidPackage, manifest.SpecVersion)
	}

	payload, ok := entries[manifest.PayloadFile]
	if !ok {
		return Manifest{}, nil, fmt.Errorf("%w: missing payload file %q", ErrInvalidPackage, manifest.PayloadFile)
	}

	return manifest, payload, nil
}

func readZipFile(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, fmt.Errorf("%w: open zip entry %s: %w", ErrInvalidPackage, f.Name, err)
	}

	defer func() { _ = rc.Close() }()

	return io.ReadAll(io.LimitReader(rc, _maxArchiveEntryBytes))
}
