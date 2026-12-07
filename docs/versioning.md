# Versioning and public contracts

This document is the release policy for GoAgent. It exists so that products embedding the AgentOS
packages can decide, from a tag and a changelog entry, what an upgrade costs them.

## What is a public contract

GoAgent ships three kinds of public surface, with different stability promises:

| Surface | Where | Stability |
| --- | --- | --- |
| **Engine-neutral AgentOS packages** | `agentos/core`, `agentos/control`, `agentos/process`, `agentos/platform`, `agentos/conversation`, `agentos/stream`, `agentos/nexusapi`, and the `agentos` root package | The compatibility contract. Breaking changes require a minor version bump and a changelog entry explaining the migration. |
| **The default adapter** | `agentos/temporal` | Public and importable, but it tracks the engine: expect changes whenever Temporal or storage layout changes. Breaking changes still get a changelog entry. |
| **The HTTP API** | `/v1` REST, documented by `docs/swagger.json` | Additive within a minor version. Breaking changes require a new path prefix (`/v2`), not a silent edit. |
| **Stored state** | `migrations/` | Forward-only for deployed data: every migration has a down path for the drill, but downgrade of a deployed database is not a supported release path. |

Everything under `internal/`, `cmd/`, `pkg/`, and `examples/` is **not** a contract and may change
in any commit.

## Versions

- Tags follow [semver](https://semver.org/): `vMAJOR.MINOR.PATCH`.
- The repository is pre-1.0 (`v0.x`). During `v0.x`, **minor** versions may break the engine-neutral
  packages; every such break is called out in `CHANGELOG.md` under a `BREAKING` heading with the
   migration step. Patch versions never break anything.
- `v1.0.0` is the commitment that minor releases stop breaking the engine-neutral packages.

## The API-surface gate

The exported declarations of every public package are snapshotted under `docs/api-surface/`
(one text file per package, sorted, no comments):

```sh
make api-surface        # regenerate after an intended contract change
make check-api-surface  # fails when the snapshot no longer matches the packages
```

`make check-api-surface` runs in CI and in `make pre-commit`. A red gate means one of two things,
both requiring action:

1. you changed a public package intentionally — regenerate the snapshot and add a changelog entry
   (under *Unreleased*: `Added` / `Changed` / `BREAKING` / `Removed`);
2. you changed it accidentally — move the change under `internal/`, or reconsider.

The snapshot records signatures, not semantics: a change that keeps every signature but alters
behaviour still needs a changelog entry.

## Releasing

1. Ensure `CHANGELOG.md` has an *Unreleased* section describing everything since the last tag.
2. Move the *Unreleased* content under a new `## [vX.Y.Z] — YYYY-MM-DD` heading (Keep a Changelog
   style), and leave an empty *Unreleased* section on top.
3. Verify the tree is green: `make pre-commit`.
4. Tag and push:

   ```sh
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```

5. The tag is the release. There are no binaries to attach: consumers embed the Go packages or run
   the container image built from the tagged commit.

## History before v0.1.0

The repository developed without tags before this policy existed; that history is the alpha period
and is not a contract. Versioning starts at **v0.1.0**, which is the first state any consumer can
reasonably pin.
