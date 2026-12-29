// Command agentos-pack creates, signs, encrypts, and verifies cross-domain
// .agpkg v1 content distribution bundles (GoAgent Skills, presets, playbooks,
// and external business-domain packs).
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
)

const (
	_aes256Bytes        = 32
	_outPerm            = 0o600
	_expectedArgsMinLen = 2
)

var (
	errUnknownSubcommand = errors.New("unknown subcommand")
	errMissingRequired   = errors.New("missing required flags")
)

func main() {
	if err := run(os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "agentos-pack: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < _expectedArgsMinLen {
		printUsage()

		return fmt.Errorf("%w: expected keygen, pack, or verify", errUnknownSubcommand)
	}

	switch args[1] {
	case "keygen":
		return runKeygen()
	case "pack":
		return runPack(args[2:])
	case "verify":
		return runVerify(args[2:])
	default:
		printUsage()

		return fmt.Errorf("%w: %q", errUnknownSubcommand, args[1])
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "Usage: agentos-pack <keygen|pack|verify> [flags]")
}

func runKeygen() error {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}

	kek := make([]byte, _aes256Bytes)
	if _, err := rand.Read(kek); err != nil {
		return err
	}

	fmt.Fprintf(os.Stdout, "AGENTOS_SKILL_IMPORT_DECRYPT_KEY_B64=%s\n", base64.StdEncoding.EncodeToString(kek))
	fmt.Fprintf(os.Stdout, "AGENTOS_SKILL_IMPORT_VERIFY_PUBKEY_B64=%s\n", base64.StdEncoding.EncodeToString(pub))
	fmt.Fprintf(os.Stdout, "AGENTOS_PACK_SIGN_PRIVKEY_B64=%s\n", base64.StdEncoding.EncodeToString(priv))

	return nil
}

func runPack(args []string) error {
	fsFlags := flag.NewFlagSet("pack", flag.ContinueOnError)
	srcDir := fsFlags.String("dir", "", "source directory containing SKILL.md / assets (required)")
	outFile := fsFlags.String("out", "", "output .agpkg file path (required)")
	kind := fsFlags.String("kind", agpkg.KindSkill, "package kind (skill|preset|playbook|<custom>)")
	slug := fsFlags.String("slug", "", "package slug (required)")
	version := fsFlags.String("version", "", "semantic version (required)")
	scopeHint := fsFlags.String("scope", "global", "scope hint (global|account|project|user)")
	publishedBy := fsFlags.String("by", "agentos-pack", "publisher identifier")
	encryptKeyB64 := fsFlags.String("encrypt-key-b64", "", "optional 32-byte AES-256 key (base64)")
	signKeyB64 := fsFlags.String("sign-key-b64", "", "optional Ed25519 private key (base64)")

	if err := fsFlags.Parse(args); err != nil {
		return err
	}

	if *srcDir == "" || *outFile == "" || *slug == "" || *version == "" {
		return fmt.Errorf("%w: -dir, -out, -slug, and -version are required", errMissingRequired)
	}

	files, err := readDirectoryFiles(*srcDir)
	if err != nil {
		return err
	}

	encKey, signKey, err := decodeKeyPair("encrypt key", *encryptKeyB64, "sign key", *signKeyB64)
	if err != nil {
		return err
	}

	opts := &agpkg.PackOptions{
		Kind:           *kind,
		Slug:           *slug,
		Version:        *version,
		ScopeHint:      *scopeHint,
		PublishedBy:    *publishedBy,
		EncryptKey:     encKey,
		SignPrivateKey: ed25519.PrivateKey(signKey),
	}

	archive, manifest, err := agpkg.Pack(files, opts)
	if err != nil {
		return err
	}

	if err := os.WriteFile(*outFile, archive, _outPerm); err != nil {
		return err
	}

	return printJSON(manifest)
}

func decodeKeyPair(labelA, rawA, labelB, rawB string) (keyA, keyB []byte, err error) {
	keyA, err = decodeOptionalB64(labelA, rawA)
	if err != nil {
		return nil, nil, err
	}

	keyB, err = decodeOptionalB64(labelB, rawB)
	if err != nil {
		return nil, nil, err
	}

	return keyA, keyB, nil
}

func runVerify(args []string) error {
	fsFlags := flag.NewFlagSet("verify", flag.ContinueOnError)
	inFile := fsFlags.String("file", "", "input .agpkg file path (required)")
	decryptKeyB64 := fsFlags.String("decrypt-key-b64", "", "optional 32-byte AES-256 key (base64)")
	verifyPubKeyB64 := fsFlags.String("verify-pubkey-b64", "", "optional Ed25519 public key (base64)")
	requireSig := fsFlags.Bool("require-signature", false, "reject unsigned bundles")

	if err := fsFlags.Parse(args); err != nil {
		return err
	}

	if *inFile == "" {
		return fmt.Errorf("%w: -file is required", errMissingRequired)
	}

	raw, err := os.ReadFile(*inFile)
	if err != nil {
		return err
	}

	decKey, err := decodeOptionalB64("decrypt key", *decryptKeyB64)
	if err != nil {
		return err
	}

	pubKey, err := decodeOptionalB64("verify pubkey", *verifyPubKeyB64)
	if err != nil {
		return err
	}

	manifest, _, _, err := agpkg.Unpack(raw, &agpkg.UnpackOptions{
		DecryptKey:       decKey,
		VerifyPublicKey:  ed25519.PublicKey(pubKey),
		RequireSignature: *requireSig,
	})
	if err != nil {
		return err
	}

	return printJSON(manifest)
}

func decodeOptionalB64(label, raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}

	decoded, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", label, err)
	}

	return decoded, nil
}

func readDirectoryFiles(rootPath string) (map[string][]byte, error) {
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, err
	}

	defer func() { _ = root.Close() }()

	files := make(map[string][]byte)
	rootFS := root.FS()

	err = fs.WalkDir(rootFS, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}

		data, err := root.ReadFile(p)
		if err != nil {
			return err
		}

		files[filepath.ToSlash(p)] = data

		return nil
	})

	return files, err
}

func printJSON(v any) error {
	encoded, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}

	fmt.Fprintln(os.Stdout, string(encoded))

	return nil
}
