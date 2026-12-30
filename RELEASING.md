# Releasing

How a Cairnflow release is cut. Only maintainers release.

## What a release contains

- Binaries `cairnflow`, `cairn-query-worker`, `cairn`, `cairn-ctl` for Linux (x86_64, aarch64;
  static musl) and macOS (aarch64), attached to a GitHub Release, each archive with `LICENSE`,
  `NOTICE` and `THIRD_PARTY_LICENSES`.
- A container image `ghcr.io/cairnflowdev/cairnflow:<tag>`, multi-arch (amd64 + arm64), with
  SBOM, SLSA build provenance, Cosign keyless signature, and `THIRD_PARTY_LICENSES` under
  `/usr/share/doc/cairnflow/`.
- The TypeScript SDK `@cairnflow/sdk` on npm (published via OIDC Trusted Publishing with provenance).
- The Python SDK `cairnflow` on PyPI (sdist and wheel, published via OIDC Trusted Publishing).
- The Rust SDK (`cairnflow-wire`, `cairnflow-core`, `cairnflow-macros`, `cairnflow`, `cairnflow-test`)
  on crates.io (published via OIDC Trusted Publishing in dependency order).
- The Go SDK through its tag `sdk/go/vX.Y.Z`: a Go module in a subdirectory is fetched by its
  tag, there is no registry.
- Release notes in `release-notes/vX.Y.Z.md`.

## Steps

0. **Dry run**, once before the first tag and after every change to the workflow: `gh workflow run
   release.yml` (from a branch whose name has no `/`, or from `main`) builds the binaries and
   uploads them as workflow artifacts, builds the image natively on both architectures, runs
   `scripts/release-smoke.sh --image` (Push + Pull + query worker) and Trivy — without a Release,
   without pushing tags to ghcr.io, and without publishing SDKs.
1. **Freeze**: no merges to `main` except the release commit.
2. **Ready** passes on the release commit: `scripts/check.sh` (full profile), and the nightly rows
   (failpoints, ambiguous-op faults, simulation with 64 seeds, end-to-end on S3) are green on it.
3. **Upgrade test**: the mixed-binary upgrade test against the previous release tag
   (`scripts/mixed-binary.sh`) passes. Skipped for the first release (no previous tag).
4. **Release notes**: move `release-notes/unreleased/*` into `release-notes/vX.Y.Z.md`; every
   breaking change has a migration note (see [`docs/compatibility.md`](docs/compatibility.md)).
   Update `CHANGELOG.md`.
5. **Versions**: run `node scripts/bump-version.ts X.Y.Z` (or `X.Y.Z-rc.N` for a release
   candidate). It updates and verifies all 14 synchronized files (`Cargo.toml`, `Cargo.lock`,
   `sdk/rust/Cargo.toml`, `sdk/rust/Cargo.lock`, `sdk/typescript/package.json`,
   `sdk/typescript/package-lock.json`, `sdk/python/pyproject.toml`,
   `sdk/python/src/cairnflow/__init__.py`, `sdk/go/README.md`, `deploy/helm/cairnflow/Chart.yaml`,
   `deploy/helm/cairnflow/values.yaml`, `README.md`, `docs/quickstart.md`, `docs/self-hosting.md`).
   Commit `chore: release vX.Y.Z`.
6. **Tag** `vX.Y.Z` (signed) and push the tag. The `release` workflow:
   - Checks version synchronization against the tag (`node scripts/bump-version.ts --check --tag`).
   - Builds the static binaries, generates `THIRD_PARTY_LICENSES`, builds the amd64/arm64 images,
     runs `scripts/release-smoke.sh --image` (Push + Pull + query worker) and Trivy **before**
     the approval gate, and pushes both architectures by digest with SBOM and SLSA provenance.
   - Waits for maintainer approval in the `release` environment.
7. **Approve & verify**: once approved in the `release` environment, the workflow joins the
   multi-arch image under `ghcr.io/cairnflowdev/cairnflow:vX.Y.Z` (and `:latest` for stable
   `vX.Y.Z`), signs it keyless with Cosign, attests image and tarball provenance, drafts the
   GitHub Release, and publishes `@cairnflow/sdk` (npm), `cairnflow` (PyPI), and `cairnflow-*`
   (crates.io) via OIDC Trusted Publishing.
   Download one archive per platform and run `scripts/release-smoke.sh --bin-dir <extracted archive>`
   if you want an extra local spot-check, then publish the draft GitHub Release.
8. **Go**: push the module's tag at the same commit:
   `git tag sdk/go/vX.Y.Z vX.Y.Z && git push origin sdk/go/vX.Y.Z`. It does not match `v*`, so it
   does not run the workflow again. Check that it resolves
   (`go list -m github.com/cairnflowdev/cairnflow/sdk/go@vX.Y.Z`).
9. Announce in Discussions.

## One-time crates.io Trusted Publishing bootstrap (`v1.0.0-rc.1`)

crates.io Trusted Publishing can only be attached to a crate after its first version exists on
crates.io. Before cutting `v1.0.0`, bootstrap the 5 Rust SDK crates with `v1.0.0-rc.1`:

1. Cut a local `v1.0.0-rc.1` version (`node scripts/bump-version.ts 1.0.0-rc.1`) and publish once
   manually with a short-lived crates.io token:
   `cd sdk/rust && cargo publish --workspace --exclude orderservice --locked`.
2. On crates.io, open **Settings → Trusted Publishing** for each of the 5 crates
   (`cairnflow-wire`, `cairnflow-core`, `cairnflow-macros`, `cairnflow`, `cairnflow-test`) and add
   the GitHub Actions publisher (`owner: cairnflowdev`, `repository: cairnflow`,
   `workflow: release.yml`, `environment: release`).
3. Revoke the temporary manual token. From `v1.0.0` onward, `publish-crates` runs exclusively via
   OIDC Trusted Publishing.

## Repository settings a release relies on

- An environment named `release` with required reviewers (Settings → Environments). Without
  reviewers the image and SDK publish jobs run as soon as a `v*` tag exists.
- A tag ruleset that lets only maintainers create `v*` tags.
- The `cairnflow` package on ghcr.io readable publicly so quickstart `docker run` works without login.
- OIDC Trusted Publishing configured for:
  - `@cairnflow/sdk` on npm (repository `cairnflowdev/cairnflow`, workflow `release.yml`, environment `release`)
  - `cairnflow` on PyPI (repository `cairnflowdev/cairnflow`, workflow `release.yml`, environment `release`)
  - `cairnflow-wire`, `cairnflow-core`, `cairnflow-macros`, `cairnflow`, `cairnflow-test` on crates.io
    (repository `cairnflowdev/cairnflow`, workflow `release.yml`, environment `release`).

## License dates

Each version's Business Source License converts to Apache-2.0 four years after that version is
first published (see [`LICENSE`](LICENSE)). The release date in `release-notes/vX.Y.Z.md` is the
date that counts; do not edit it later.

## Advisories

Before tagging, re-read `.cargo/audit.toml`: every ignored advisory must still have a correct
justification on the release date.
