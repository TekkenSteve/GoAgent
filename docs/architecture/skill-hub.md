# Skill Hub: Multi-Backend Content Distribution & Next-Turn CoW Sync

GoAgent's **Skill Hub** distributes `agentskills/v1` skill packages (`SKILL.md` + optional `scripts/`, `references/`, `assets/`) across heterogeneous external agent backends (DSH, Claude Code, Codex, Python LangGraph, AI SOC, Artex) without requiring a heavy external JVM registry or N×M custom download scripts.

- **Control Plane (`migrations/catalog/`)**: Stores `skill_packages`, immutable content-addressed `skill_versions`, and `skill_bindings` (zero FKs, zero `public.`, dynamic RLS allowing `global` reads and strictly isolating tenant writes).
- **Blob Storage**: Reuses GoAgent's existing `ArtifactStore` (`internal/adapter/artifact/`, Local or S3/MinIO) keyed by `skills/blobs/<sha256>.tar.gz`.
- **Authorization**: Integrates with **[OpenFGA](openfga-authz.md)** (`skill_package` in `deploy/openfga/model.fga`) for `global` / `account` / `project` / `user` visibility and write control.
- **External Ops & Upstream Registries**: External authoring consoles (Directus, NocoBase, GitOps CI) publish via **[Content Distribution Contract](content-distribution-contract.md)** (`.agpkg` v1 with AES-256-GCM encryption + Ed25519 signing); optional self-hosted portals such as **`iflytek/skillhub`** plug into `skill.UpstreamSkillRegistry` (`SkillRegistryPort`).

---

## 1. Four-Tier Layered Resolution & Deterministic `skill_manifest_rev`

For every turn, GoAgent merges active bindings matching `target_backend = '*' OR target_backend = <backend>` in ascending precedence (higher tier overrides identical `slug`; exact backend beats `*` within the same tier):

```text
global (official read-only) < account (tenant shared) < project (project/backend) < user (personal private)
```

The sorted winners are hashed into a deterministic `skill_manifest_rev` (`sha256:<hex>`):
- **Automatic Run Injection**: `POST /v1/agentos/runs` automatically injects `agentos.skills.manifest_rev` and `agentos.skills.manifest_json` into `RunSpec.Metadata`.
- **Zero-Overhead Next-Turn Checks**: Backends (or turn dispatchers) can also query `GET /v1/agentos/catalog/skills/manifest?project_id=...&backend_name=...` with `If-None-Match: <current_manifest_rev>` — receiving `304 Not Modified` when unchanged, or the new manifest immediately after any publish, binding update, or atomic rollback (`POST /v1/agentos/catalog/skills/bindings/{binding_id}/rollback`).
- **Delta Blob Downloads**: On a CAS cache miss, backends fetch only the changed `sha256` tarball from `GET /v1/agentos/catalog/skills/blobs/{sha256}` (`Cache-Control: immutable`).

---

## 2. Backend-Side 3-Tier Copy-on-Write Sync (`pkg/skillsync`)

Reusable Go backends (and pre-run sync helpers) import `github.com/TekkenSteve/GoAgent/pkg/skillsync`, which maintains a shared local Content-Addressed Store (`<root>/blobs/<sha256>/`, read-only files `0444`) and provides **3 built-in `SkillSyncAdapter` tiers** (plus an open interface for custom runtimes):

| Tier | Adapter | Mechanism | Best For |
| --- | --- | --- | --- |
| **Tier 1** | `CoWWorkspaceAdapter` | Per-turn isolated writable workspace over shared read-only CAS (pluggable OverlayFS/Reflink `CoWLayerCloner` + clean portable fallback); `view.Release()` destroys scratch on turn completion | DSH, Claude Code, Codex, Artex sandboxes where runtime edits must never mutate shared blobs or bleed across tenants |
| **Tier 2** | `AtomicSymlinkAdapter` | Immutable `<cas>/snapshots/<manifest_rev>/<slug>` + POSIX atomic `rename()` symlink swap to `.agents/skills` (aligned with `agentskills` / `vercel-labs/skills`); active turns stay pinned to `rev_1` while Turn 2 switches atomically to `rev_2` | Unprivileged K8s Pods & developer machines; O(1) zero-I/O hit when `manifest_rev` is unchanged |
| **Tier 3** | `MemorySnapshotAdapter` | Immutable in-memory `FilesBySlug` map keyed by `manifest_rev` with delta blob caching | Python/Go HTTP/API agents (LangGraph, OpenAI Agents SDK, AI SOC) |

---

## 3. REST API Summary

| Method & Path | Purpose |
| --- | --- |
| `POST /v1/agentos/catalog/skills/releases` | Publish an immutable release (`tar_gz_b64` or inline `skill_md`) from API or ops-console webhook. |
| `POST /v1/agentos/catalog/skills/import` | Verify Ed25519 signature, decrypt AES-256-GCM `.agpkg` archive, validate `SKILL.md`, and import into CAS. |
| `GET /v1/agentos/catalog/skills` | List visible skill packages across `global`, `account`, `project`, and `user` scopes. |
| `PUT /v1/agentos/catalog/skills/bindings` | Bind a skill (`latest` or `pinned_version`) to a scope & `target_backend`; records `previous_version`. |
| `POST /v1/agentos/catalog/skills/bindings/{binding_id}/rollback` | Atomically roll back a binding to `previous_version` for the next conversation turn. |
| `GET /v1/agentos/catalog/skills/manifest` | Resolve 4-tier effective manifest + `ETag` (`skill_manifest_rev`); supports `If-None-Match` → `304`. |
| `GET /v1/agentos/catalog/skills/blobs/{sha256}` | Download immutable `tar.gz` blob by SHA-256 on backend CAS cache miss. |
