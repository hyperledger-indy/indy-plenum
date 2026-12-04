# GitHub Actions Workflows

This document explains how the CI/CD workflows work for **indy-plenum** and how to do a release.

## Quick Reference

| Task | How |
|------|-----|
| Run tests on a PR | Open any PR — tests run automatically |
| Build Docker images on push | Push to `main` (the production image is built, tested, then pushed to GHCR) |
| Start a release | Push a tag matching `setRelease-v**` |
| See all workflow runs | Go to the **Actions** tab in GitHub |

---

## Workflows

### ci.yaml — Continuous Integration

**Triggers:** All PRs, pushes to `main`

**What it does:**
1. `build` — builds the base image (rocksdb, ursa, indy-sdk) and the
   production image on top of it, both with plain `docker build` in one job
   (no registry involved), then saves the production image and uploads it
   as a workflow artifact
2. `test` — calls `test.yaml`, which downloads that artifact in each test
   job and runs the suite against it with `docker run`
3. `publish` — only for same-repo events (push to `main`, or a PR whose head
   is this repo, not a fork); downloads the *same* artifact the test job
   just verified, tags it, and pushes it to GHCR (`ghcr.io/<owner>/indy-plenum`,
   plus `:latest` on push to `main`)
4. `statusCheck` — a trailing job that only exists to be the single status
   check `main`'s branch protection requires by that exact name. It's green
   as long as `vars`/`build`/`test` succeeded and `publish` either succeeded
   or was (intentionally) skipped.

Nothing is pushed to GHCR until after the tests for that exact image have
passed, and the build/test path is identical for every event — a fork's
`pull_request` run goes through the same `build` → `test` steps as a
same-repo push, it just skips `publish` (see **Forking** below).

Because nothing is shared via a registry, this doesn't use the GHA layer
cache: every run recompiles rocksdb/ursa/indy-sdk from scratch in `build`
(it's the slow part, typically 20+ minutes).

---

### release-start.yaml — Start Release

**Triggers:** Tag push matching `setRelease-v*`

**What it does:**
1. Parses version from the tag (e.g., `setRelease-v1.13.2` → `1.13.2`)
2. Runs `bump_version.sh` to update `plenum/__version__.json`
3. Creates a pull request with the version bump

---

### release-publish.yaml — Publish Release

**Triggers:** Push to `main` when `plenum/__version__.json` changes (i.e., when a version bump PR is merged)

**What it does:**
1. Parses version from the commit message
2. Builds and pushes Docker images (including `indy-plenum-base`) with
   version tags (e.g., `ghcr.io/<org>/indy-plenum:v1.13.2`)
3. Creates a GitHub Release with auto-generated release notes

This is the only workflow that publishes `indy-plenum-base` to GHCR — it's
a standalone build independent of `ci.yaml`.

---

### test.yaml — Test Suite (shared)

**Trigger:** Called by other workflows via `workflow_call`. Accepts
`artifact_name` as input — the name of a workflow artifact (produced by
`ci.yaml`'s `build` job via `docker save` + `actions/upload-artifact`)
containing the production image as a `docker load`-able tar.

**What it does, per job:**
- Downloads the artifact and `docker load`s it
- Runs the test command via `docker create` + `docker start -a` (so it goes
  through the image's `ENTRYPOINT`, same as `docker run`), then `docker cp`s
  the container's `/app` out so the JUnit XML reports it wrote are visible
  on the runner for `scacap/action-surefire-report`
- `plenum` module tests split into 8 parallel slices
- `common`, `crypto`, `ledger`, `state`, `storage`, `stp_core`, `stp_zmq`
  tests as separate parallel jobs

No job here ever needs registry access, so this runs identically whether
the triggering event could push to GHCR or not.

---

## How to Do a Release

### 1. Push a release tag

```bash
# Stable release:
git tag setRelease-v1.13.2
git push origin setRelease-v1.13.2

# Release candidate:
git tag setRelease-v1.13.2-rc1
git push origin setRelease-v1.13.2-rc1
```

### 2. Review the version bump PR

The `release-start.yaml` workflow creates a PR that bumps `plenum/__version__.json`. Review and merge it.

### 3. Release is published

When the PR merges, `release-publish.yaml` runs and:
- Builds and pushes Docker images tagged `v1.13.2` and `latest`
- Creates a GitHub Release

### 4. Verify

Check the **Actions** tab for the workflow run. Check the **Releases** tab for the new release.

---

## Docker Image Chain

```
Dockerfile.base
  FROM: ubuntu:22.04
  Installs: rocksdb, ursa, indy-sdk (compiled from source)

Dockerfile
  FROM: indy-plenum-base (built locally as indy-plenum-base:ci in ci.yaml)
  Installs: plenum source + test deps
```

Images pushed to `ghcr.io/<owner>/`:
- `indy-plenum-base` — native dependencies (rocksdb, ursa, indy-sdk);
  published only by `release-publish.yaml`
- `indy-plenum` — plenum Python package + test deps; published by
  `ci.yaml`'s `publish` job (same-repo events, after tests pass) and by
  `release-publish.yaml` (tagged releases)

---

## Forking

### What works automatically

- **ci.yaml** — `build` and `test` run the same way for every event,
  including a `pull_request` from your fork against this repo, since they
  never need registry access. `publish` runs (pushing to your fork's own
  GHCR, using `${{ github.repository_owner }}`) for `push`/`workflow_dispatch`
  events in your fork, or a PR whose head is your fork itself
- **release-start.yaml** — creates version bump PRs
- **release-publish.yaml** — builds and pushes tagged images

### What doesn't work: PRs opened from your fork against this repo

GitHub forces `GITHUB_TOKEN` to read-only and withholds all secrets for any
`pull_request` run whose head repository differs from the base repository —
this is a platform-level restriction, not something this repo's workflow
permissions can override. So a PR from your fork into
`hyperledger-indy/indy-plenum` can't push to this repo's GHCR; `ci.yaml`'s
`publish` job is skipped for that case, but `build` and the full `test`
matrix still run.

### Required secrets

| Secret | Purpose |
|--------|---------|
| `GITHUB_TOKEN` | Login to ghcr.io (automatic, same-repo events only) |
| `GITHUB_TOKEN` | Create PRs and releases (automatic) |

### Building locally

```bash
# Build the base image (takes a while — compiles Rust dependencies)
docker build -f Dockerfile.base -t indy-plenum-base:local .

# Build the production image
docker build -f Dockerfile --build-arg BASE_IMAGE=indy-plenum-base:local -t indy-plenum:local .

# Run tests
docker run --rm --shm-size=256m indy-plenum:local -m pytest -l -vv plenum
```

---

## Troubleshooting

### "Tests didn't run"

Check if your PR touches any `.py`, `Dockerfile*`, `.github/**`, or `bump_version.sh` files. If it only changes docs or markdown, tests are skipped.

### "Docker push fails with 403"

The `GITHUB_TOKEN` may not have `write:packages` permission. Go to Settings → Actions → General → Workflow permissions and ensure "Read and write permissions" is selected. If this is a PR from a fork, this is expected and not fixable — see **Forking** above.

### "Version bump PR wasn't created"

Ensure the tag matches `setRelease-v*` pattern (e.g., `setRelease-v1.13.2`).

### "Release wasn't created"

The `create-release` job uses `GITHUB_TOKEN` to create the GitHub Release. Ensure the token has sufficient permissions.
