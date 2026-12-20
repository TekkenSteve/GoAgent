// Package skillsync implements reusable, backend-side content-addressed skill
// synchronization with next-turn hot reload and 3-tier Copy-on-Write (CoW)
// materialization:
//
//   - Tier 1 (CoWWorkspaceAdapter): per-turn isolated scratch workspace built
//     over immutable read-only CAS blobs (with pluggable OverlayFS/Reflink
//     hook), so runtime writes never mutate shared blobs or bleed across turns.
//   - Tier 2 (AtomicSymlinkAdapter): unprivileged CAS + POSIX atomic rename()
//     symlink swap aligned with agentskills / vercel-labs/skills directories
//     (.agents/skills/<slug>), achieving O(1) zero-I/O cache hits when
//     manifest_rev is unchanged.
//   - Tier 3 (MemorySnapshotAdapter): immutable in-memory ETag snapshot cache
//     for HTTP/API/Prompt backends (Python/Go/LangGraph/AI SOC).
package skillsync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
)

const (
	_dirPerm          os.FileMode = 0o755
	_readOnlyFilePerm os.FileMode = 0o444
	_writableFilePerm os.FileMode = 0o644
)

var (
	// ErrInvalidManifest reports a missing manifest_rev or invalid skill digest.
	ErrInvalidManifest = errors.New("skillsync: invalid skill manifest")
	// ErrBlobFetcherRequired reports a cache miss with no configured BlobFetcher.
	ErrBlobFetcherRequired = errors.New("skillsync: blob fetcher is required on cache miss")
)

// ResolvedSkill describes one effective skill inside a turn's manifest.
type ResolvedSkill struct {
	Slug                string `json:"slug"`
	Version             string `json:"version"`
	ContentSHA256       string `json:"content_sha256"`
	Scope               string `json:"scope"`
	BlobPath            string `json:"blob_path,omitempty"`
	InstructionsSummary string `json:"instructions_summary,omitempty"`
}

// SkillManifest is the immutable snapshot of skills effective for a turn.
// ManifestRev is a deterministic SHA-256 over the sorted skill list.
type SkillManifest struct {
	ManifestRev string          `json:"manifest_rev"`
	Skills      []ResolvedSkill `json:"skills"`
}

// BlobFetcher downloads a raw tar.gz skill blob by its "sha256:<hex>" digest
// when the backend's local CAS store misses.
type BlobFetcher interface {
	FetchBlob(ctx context.Context, contentSHA256 string) ([]byte, error)
}

// BlobFetcherFunc adapts a function to BlobFetcher.
type BlobFetcherFunc func(ctx context.Context, contentSHA256 string) ([]byte, error)

// FetchBlob implements BlobFetcher.
func (f BlobFetcherFunc) FetchBlob(ctx context.Context, contentSHA256 string) ([]byte, error) {
	return f(ctx, contentSHA256)
}

// TurnView is the synchronized skill view handed to one conversation turn.
// Active turns stay pinned to their view while subsequent turns seamlessly
// transition to newer ManifestRev snapshots.
type TurnView struct {
	ManifestRev string
	RootDir     string                       // Populated for filesystem adapters (Tier 1 & Tier 2).
	FilesBySlug map[string]map[string][]byte // Populated for in-memory adapters (Tier 3).
	Fetched     int                          // Number of delta blobs downloaded during Sync (0 on cache hit).
	cleanupFn   func() error
}

// Release frees any per-turn CoW scratch resources when the turn finishes.
func (v *TurnView) Release() error {
	if v == nil || v.cleanupFn == nil {
		return nil
	}

	return v.cleanupFn()
}

// Adapter is the single clean extension point for synchronizing skills to any
// heterogeneous agent backend (DSH, Claude Code, Codex, LangGraph, Artex).
type Adapter interface {
	Sync(ctx context.Context, manifest *SkillManifest) (*TurnView, error)
}

// CASStore is a local read-only Content-Addressed Store holding unpacked skill
// directories under <root>/blobs/<sha256_hex>/.
type CASStore struct {
	root string
	mu   sync.Mutex
}

// NewCASStore creates or opens a local CAS store rooted at root.
func NewCASStore(root string) (*CASStore, error) {
	clean, err := filepath.Abs(strings.TrimSpace(root))
	if err != nil {
		return nil, fmt.Errorf("skillsync cas root: %w", err)
	}

	if err := os.MkdirAll(filepath.Join(clean, "blobs"), _dirPerm); err != nil {
		return nil, fmt.Errorf("skillsync mkdir blobs: %w", err)
	}

	return &CASStore{root: clean}, nil
}

// Root returns the absolute CAS store directory.
func (c *CASStore) Root() string {
	return c.root
}

// Ensure guarantees the unpacked read-only directory for contentSHA256 exists
// in the local CAS. Returns (blobDir, fetchedFromUpstream, error).
func (c *CASStore) Ensure(ctx context.Context, contentSHA256 string, fetcher BlobFetcher) (blobDir string, fetched bool, err error) {
	hexDigest, err := cleanDigestHex(contentSHA256)
	if err != nil {
		return "", false, err
	}

	targetDir := filepath.Join(c.root, "blobs", hexDigest)
	if isDir(targetDir) {
		return targetDir, false, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if isDir(targetDir) {
		return targetDir, false, nil
	}

	if err := c.fetchAndMaterialize(ctx, hexDigest, targetDir, fetcher); err != nil {
		return "", false, err
	}

	return targetDir, true, nil
}

func (c *CASStore) fetchAndMaterialize(ctx context.Context, hexDigest, targetDir string, fetcher BlobFetcher) error {
	if fetcher == nil {
		return ErrBlobFetcherRequired
	}

	fullDigest := "sha256:" + hexDigest

	rawTarGz, err := fetcher.FetchBlob(ctx, fullDigest)
	if err != nil {
		return fmt.Errorf("fetch blob %s: %w", fullDigest, err)
	}

	if agpkg.SHA256Digest(rawTarGz) != fullDigest {
		return fmt.Errorf("%w: blob digest mismatch for %s", agpkg.ErrDigestMismatch, fullDigest)
	}

	files, err := agpkg.ExtractTarGz(rawTarGz)
	if err != nil {
		return err
	}

	return materializeReadOnlyDir(targetDir, files)
}

func isDir(p string) bool {
	stat, err := os.Stat(p)

	return err == nil && stat.IsDir()
}

// AtomicSymlinkAdapter implements Tier 2 synchronization: unprivileged CAS +
// POSIX atomic symlink swap to <activeLink> -> <cas>/snapshots/<manifest_rev>.
// When manifest_rev matches the current snapshot, Sync performs zero disk/network I/O.
type AtomicSymlinkAdapter struct {
	cas        *CASStore
	fetcher    BlobFetcher
	activeLink string // e.g. "<workspace>/.agents/skills"
	mu         sync.Mutex
	currentRev string
}

// NewAtomicSymlinkAdapter creates a Tier 2 CAS + atomic symlink adapter.
func NewAtomicSymlinkAdapter(cas *CASStore, fetcher BlobFetcher, activeLink string) *AtomicSymlinkAdapter {
	return &AtomicSymlinkAdapter{
		cas:        cas,
		fetcher:    fetcher,
		activeLink: activeLink,
	}
}

// Sync ensures every skill blob is present in CAS, materializes the immutable
// snapshot directory for manifest.ManifestRev, and atomically swaps activeLink.
func (a *AtomicSymlinkAdapter) Sync(ctx context.Context, manifest *SkillManifest) (*TurnView, error) {
	if err := validateManifest(manifest); err != nil {
		return nil, err
	}

	revHex, err := cleanDigestHex(manifest.ManifestRev)
	if err != nil {
		return nil, err
	}

	snapshotDir := filepath.Join(a.cas.Root(), "snapshots", revHex)

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.currentRev == manifest.ManifestRev {
		if _, err := os.Stat(snapshotDir); err == nil {
			return &TurnView{
				ManifestRev: manifest.ManifestRev,
				RootDir:     snapshotDir,
				Fetched:     0,
			}, nil
		}
	}

	fetched, err := a.buildSnapshotDir(ctx, snapshotDir, manifest.Skills)
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(a.activeLink) != "" {
		if err := atomicSwapSymlink(a.activeLink, snapshotDir); err != nil {
			return nil, err
		}
	}

	a.currentRev = manifest.ManifestRev

	return &TurnView{
		ManifestRev: manifest.ManifestRev,
		RootDir:     snapshotDir,
		Fetched:     fetched,
	}, nil
}

func (a *AtomicSymlinkAdapter) buildSnapshotDir(ctx context.Context, snapshotDir string, skills []ResolvedSkill) (int, error) {
	if isDir(snapshotDir) {
		return 0, nil
	}

	if err := os.MkdirAll(filepath.Dir(snapshotDir), _dirPerm); err != nil {
		return 0, err
	}

	tmpDir, err := os.MkdirTemp(filepath.Dir(snapshotDir), "snap-*")
	if err != nil {
		return 0, err
	}

	fetched, err := a.linkSkillsIntoDir(ctx, tmpDir, skills)
	if err != nil {
		_ = os.RemoveAll(tmpDir)

		return 0, err
	}

	if err := commitDirAtomically(tmpDir, snapshotDir); err != nil {
		_ = os.RemoveAll(tmpDir)

		return 0, err
	}

	return fetched, nil
}

func (a *AtomicSymlinkAdapter) linkSkillsIntoDir(ctx context.Context, dstDir string, skills []ResolvedSkill) (int, error) {
	fetched := 0

	for _, skill := range skills {
		slug, err := agpkg.CleanRelativePath(skill.Slug)
		if err != nil {
			return 0, err
		}

		blobDir, wasFetched, err := a.cas.Ensure(ctx, skill.ContentSHA256, a.fetcher)
		if err != nil {
			return 0, err
		}

		if wasFetched {
			fetched++
		}

		linkPath := filepath.Join(dstDir, slug)
		if err := os.MkdirAll(filepath.Dir(linkPath), _dirPerm); err != nil {
			return 0, err
		}

		if err := os.Symlink(blobDir, linkPath); err != nil {
			return 0, fmt.Errorf("symlink skill %s: %w", slug, err)
		}
	}

	return fetched, nil
}

func commitDirAtomically(tmpDir, targetDir string) error {
	if err := os.Rename(tmpDir, targetDir); err != nil && !isDir(targetDir) {
		return err
	}

	return nil
}

// CoWLayerCloner materializes a read-only CAS blob directory into a per-turn
// writable destination (e.g. Linux OverlayFS mount, XFS/Btrfs/APFS reflink, or
// isolated file copy fallback).
type CoWLayerCloner func(srcBlobDir, dstSkillDir string) error

// CoWWorkspaceAdapter implements Tier 1 Copy-on-Write isolation: every turn
// gets its own isolated directory backed by shared read-only CAS blobs so
// runtime writes inside a turn never mutate shared skills or affect other turns.
type CoWWorkspaceAdapter struct {
	cas        *CASStore
	fetcher    BlobFetcher
	turnsRoot  string
	cloner     CoWLayerCloner
	releaseDir func(dir string) error
}

// NewCoWWorkspaceAdapter creates a Tier 1 per-turn CoW workspace adapter.
// Passing nil cloner uses an isolated writable copy fallback that works on any OS.
func NewCoWWorkspaceAdapter(cas *CASStore, fetcher BlobFetcher, turnsRoot string, cloner CoWLayerCloner) *CoWWorkspaceAdapter {
	if cloner == nil {
		cloner = copyDirWritable
	}

	return &CoWWorkspaceAdapter{
		cas:        cas,
		fetcher:    fetcher,
		turnsRoot:  turnsRoot,
		cloner:     cloner,
		releaseDir: os.RemoveAll,
	}
}

// Sync materializes an isolated writable CoW turn directory for manifest.
// Callers must invoke view.Release() when the turn completes.
func (w *CoWWorkspaceAdapter) Sync(ctx context.Context, manifest *SkillManifest) (*TurnView, error) {
	if err := validateManifest(manifest); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(w.turnsRoot, _dirPerm); err != nil {
		return nil, err
	}

	turnDir, err := os.MkdirTemp(w.turnsRoot, "turn-*")
	if err != nil {
		return nil, err
	}

	fetched := 0

	for _, skill := range manifest.Skills {
		slug, err := agpkg.CleanRelativePath(skill.Slug)
		if err != nil {
			_ = os.RemoveAll(turnDir)

			return nil, err
		}

		blobDir, wasFetched, err := w.cas.Ensure(ctx, skill.ContentSHA256, w.fetcher)
		if err != nil {
			_ = os.RemoveAll(turnDir)

			return nil, err
		}

		if wasFetched {
			fetched++
		}

		dstDir := filepath.Join(turnDir, slug)
		if err := w.cloner(blobDir, dstDir); err != nil {
			_ = os.RemoveAll(turnDir)

			return nil, fmt.Errorf("cow materialize %s: %w", slug, err)
		}
	}

	return &TurnView{
		ManifestRev: manifest.ManifestRev,
		RootDir:     turnDir,
		Fetched:     fetched,
		cleanupFn:   func() error { return w.releaseDir(turnDir) },
	}, nil
}

// MemorySnapshotAdapter implements Tier 3 synchronization for HTTP/API/Prompt
// backends: caches immutable skill file maps in memory keyed by manifest_rev
// and content_sha256, fetching only changed blobs on next-turn transitions.
type MemorySnapshotAdapter struct {
	fetcher   BlobFetcher
	mu        sync.RWMutex
	blobs     map[string]map[string][]byte // content_sha256 -> files
	snapshots map[string]map[string]map[string][]byte
}

// NewMemorySnapshotAdapter creates a Tier 3 in-memory ETag snapshot adapter.
func NewMemorySnapshotAdapter(fetcher BlobFetcher) *MemorySnapshotAdapter {
	return &MemorySnapshotAdapter{
		fetcher:   fetcher,
		blobs:     make(map[string]map[string][]byte),
		snapshots: make(map[string]map[string]map[string][]byte),
	}
}

// Sync returns an immutable in-memory snapshot for manifest.ManifestRev,
// downloading only blobs not yet present in the local memory cache.
func (m *MemorySnapshotAdapter) Sync(ctx context.Context, manifest *SkillManifest) (*TurnView, error) {
	if err := validateManifest(manifest); err != nil {
		return nil, err
	}

	m.mu.RLock()
	cached, ok := m.snapshots[manifest.ManifestRev]
	m.mu.RUnlock()

	if ok {
		return &TurnView{
			ManifestRev: manifest.ManifestRev,
			FilesBySlug: cached,
			Fetched:     0,
		}, nil
	}

	snapshot := make(map[string]map[string][]byte, len(manifest.Skills))
	fetched := 0

	for _, skill := range manifest.Skills {
		files, wasFetched, err := m.ensureBlob(ctx, skill.ContentSHA256)
		if err != nil {
			return nil, err
		}

		if wasFetched {
			fetched++
		}

		snapshot[skill.Slug] = files
	}

	m.mu.Lock()
	m.snapshots[manifest.ManifestRev] = snapshot
	m.mu.Unlock()

	return &TurnView{
		ManifestRev: manifest.ManifestRev,
		FilesBySlug: snapshot,
		Fetched:     fetched,
	}, nil
}

func (m *MemorySnapshotAdapter) ensureBlob(ctx context.Context, digest string) (files map[string][]byte, fetched bool, err error) {
	m.mu.RLock()
	cached, ok := m.blobs[digest]
	m.mu.RUnlock()

	if ok {
		return cached, false, nil
	}

	if m.fetcher == nil {
		return nil, false, ErrBlobFetcherRequired
	}

	raw, err := m.fetcher.FetchBlob(ctx, digest)
	if err != nil {
		return nil, false, err
	}

	if agpkg.SHA256Digest(raw) != digest {
		return nil, false, fmt.Errorf("%w: memory blob digest mismatch for %s", agpkg.ErrDigestMismatch, digest)
	}

	unpacked, err := agpkg.ExtractTarGz(raw)
	if err != nil {
		return nil, false, err
	}

	m.mu.Lock()
	m.blobs[digest] = unpacked
	m.mu.Unlock()

	return unpacked, true, nil
}

func validateManifest(manifest *SkillManifest) error {
	if manifest == nil || strings.TrimSpace(manifest.ManifestRev) == "" {
		return fmt.Errorf("%w: manifest_rev is required", ErrInvalidManifest)
	}

	return nil
}

func cleanDigestHex(digest string) (string, error) {
	trimmed := strings.TrimSpace(digest)
	hexPart := strings.TrimPrefix(trimmed, "sha256:")

	if hexPart == "" || strings.ContainsAny(hexPart, "/\\..") {
		return "", fmt.Errorf("%w: invalid sha256 digest %q", ErrInvalidManifest, digest)
	}

	return hexPart, nil
}

func materializeReadOnlyDir(targetDir string, files map[string][]byte) error {
	parent := filepath.Dir(targetDir)

	tmpDir, err := os.MkdirTemp(parent, "blob-*")
	if err != nil {
		return err
	}

	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	for rel, content := range files {
		clean, err := agpkg.CleanRelativePath(rel)
		if err != nil {
			return err
		}

		full := filepath.Join(tmpDir, filepath.FromSlash(clean))
		if err := os.MkdirAll(filepath.Dir(full), _dirPerm); err != nil {
			return err
		}

		if err := os.WriteFile(full, content, _readOnlyFilePerm); err != nil {
			return err
		}
	}

	if err := os.Rename(tmpDir, targetDir); err != nil {
		if stat, statErr := os.Stat(targetDir); statErr == nil && stat.IsDir() {
			return nil
		}

		return err
	}

	cleanupTmp = false

	return nil
}

func atomicSwapSymlink(linkPath, target string) error {
	if err := os.MkdirAll(filepath.Dir(linkPath), _dirPerm); err != nil {
		return err
	}

	tmpLink := fmt.Sprintf("%s.tmp.%d", linkPath, os.Getpid())
	_ = os.Remove(tmpLink)

	if err := os.Symlink(target, tmpLink); err != nil {
		return err
	}

	if err := os.Rename(tmpLink, linkPath); err != nil {
		_ = os.Remove(tmpLink)

		return err
	}

	return nil
}

func copyDirWritable(srcDir, dstDir string) error {
	return filepath.WalkDir(srcDir, func(srcPath string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, err := filepath.Rel(srcDir, srcPath)
		if err != nil {
			return err
		}

		dstPath := filepath.Join(dstDir, rel)
		if d.IsDir() {
			return os.MkdirAll(dstPath, _dirPerm)
		}

		return copySingleFile(srcPath, dstPath)
	})
}

func copySingleFile(srcPath, dstPath string) error {
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}

	defer func() { _ = in.Close() }()

	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, _writableFilePerm)
	if err != nil {
		return err
	}

	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()

	return errors.Join(copyErr, closeErr)
}
