# External Operations Console & Content Distribution Contract (`.agpkg` v1)

> **Architectural Boundary**: GoAgent **does not bundle** a content-authoring CMS or operations console in its repository or Docker Compose manifests. Teams that want a visual UI for editing Skills, Agent Presets, SOC Playbooks, or other business-domain packs (such as Kardcraft decks/presets) deploy and maintain their preferred operations platform independently and integrate with GoAgent through the stable contract documented below.

---

## 1. Supported External Operations & Distribution Platforms

Any external system capable of producing a `.agpkg` bundle and calling HTTPS webhooks/APIs can publish into GoAgent Skill Hub (and other business domains):

| Category | Recommended Open-Source Platforms | Best Fit |
| --- | --- | --- |
| **Headless Content & Multi-Domain Ops Hub** | **Directus** (recommended), **NocoBase** | Non-developer operations teams managing Skills alongside future presets/business packs with visual schemas, review flows, RBAC, and webhook publishing. |
| **Dedicated Enterprise Skill Registry** | **`iflytek/skillhub`** | Organizations wanting an out-of-the-box self-hosted enterprise Skill portal with namespaces, search, and Skill Suites; integrates via GoAgent's `SkillRegistryPort`. |
| **Engineering / GitOps Pipeline** | **Gitea**, **GitLab CI**, **GitHub Actions** | Developer-first teams managing `SKILL.md` and presets in Git, packaging and signing on Git tags. |

---

## 2. Cross-Domain Package Specification (`.agpkg` v1)

A `.agpkg` archive is a deterministic, immutable, optionally encrypted archive that works identically for GoAgent Skills and external business-domain packs:

```text
<slug>-<version>.agpkg (standard zip or tar archive)
├── manifest.json          # Unencrypted metadata, integrity digest, scope hint, and Ed25519 signature
└── payload.tar.gz[.enc]   # Content payload (plaintext tar.gz or AES-256-GCM encrypted)
```

### `manifest.json` Schema (v1)

```json
{
  "spec_version": "agpkg/v1",
  "kind": "skill",
  "slug": "soc-lateral-movement-triage",
  "version": "1.2.0",
  "scope_hint": "global",
  "content_sha256": "sha256:9a8f...",
  "payload_file": "payload.tar.gz.enc",
  "compatibility": {
    "skill_spec": "agentskills/v1",
    "required_mcp_tools": ["siem.query_logs", "edr.get_host"]
  },
  "encryption": {
    "algorithm": "aes-256-gcm",
    "key_id": "ops-dist-2026-q4",
    "nonce_b64": "...",
    "wrapped_dek_b64": "..."
  },
  "signature": {
    "algorithm": "ed25519",
    "key_id": "publisher-root-v1",
    "value_b64": "..."
  },
  "published_by": "ops-release-bot",
  "published_at": "2026-12-20T00:00:00Z"
}
```

- **`kind`**: `"skill"` for GoAgent Skill Hub (payload follows the open `agentskills/agentskills` directory convention: `SKILL.md` + optional `scripts/`, `references/`, `assets/`), or domain-owned values (`"preset"`, `"playbook"`, `"kardcraft_pack"`, etc.) for other host systems.
- **Encryption**: When `encryption.algorithm` is `"aes-256-gcm"`, the publisher encrypts `payload.tar.gz` with a random 256-bit DEK and wraps the DEK for the target tenant/environment key (`wrapped_dek_b64`). Plaintext internal bundles set `encryption.algorithm: "none"`.
- **Signature**: Ed25519 signature computed over canonicalized manifest fields (excluding `signature.value_b64`) + `content_sha256`. GoAgent rejects tampered or unsigned bundles when signature verification is enabled.

---

## 3. Control-Plane Ingestion & Distribution Contract (Target P3-3 APIs)

External ops platforms interact with GoAgent solely over authenticated HTTPS endpoints (authorized via [OpenFGA](openfga-authz.md)):

| Operation | Endpoint | Purpose |
| --- | --- | --- |
| **Online Publish (Webhook / API)** | `POST /v1/agentos/catalog/releases` | Registers a new immutable `(slug, version, content_sha256)` release from an external ops console (e.g., Directus Flow webhook or CI pipeline), verifies signature & digest, stores the content-addressed blob in GoAgent's artifact/S3 CAS, and emits a `skill.updated` pre-warm event. |
| **Offline Encrypted Import** | `POST /v1/agentos/catalog/import` | Accepts an uploaded `.agpkg` archive for air-gapped / private deployments; verifies Ed25519 signature, unwraps DEK / decrypts when configured, validates `agentskills` layout, and imports into CAS. |
| **Version Binding & Rollback** | `PUT /v1/agentos/catalog/bindings` / `POST /v1/agentos/catalog/bindings/{id}/rollback` | Atomically updates or rolls back the pinned version for a `global` / `account` / `project` / `user` binding, advancing `skill_manifest_rev` so the **next conversation turn** picks up the change without tearing active turns. |

---

## 4. Next-Turn Propagation & Copy-on-Write Guarantees

1. **Layered Visibility (OpenFGA-enforced)**: Effective skills for a backend turn are merged in ascending precedence `global → account → project → user` (same `slug` overrides lower layer), producing a deterministic `skill_manifest_rev`.
2. **Active-Turn Isolation**: In-flight turns stay pinned to their starting `skill_manifest_rev`; updated bindings take effect cleanly on the very next turn (`rev_1 → rev_2`).
3. **Copy-on-Write Materialization**: Backends cache immutable `blobs/<sha256>` locally and materialize turn views using OverlayFS/Reflink (Tier 1), CAS + atomic symlink swap via `vercel-labs/skills` conventions (Tier 2), or in-memory ETag snapshots (Tier 3) — preventing runtime edits or cross-tenant bleed.
