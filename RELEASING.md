# Releasing

How a Cairnflow release is cut. Only maintainers release.

## What a release contains

- Binaries `cairnflow`, `cairn-query-worker`, `cairn`, `cairn-ctl` for Linux (x86_64, aarch64;
  static musl) and macOS (aarch64), attached to a GitHub Release, each archive with `LICENSE`,
  `NOTICE` and `THIRD_PARTY_LICENSES`.
- A container image `ghcr.io/cairnflowdev/cairnflow:<tag>`, multi-arch, with
  `THIRD_PARTY_LICENSES` under `/usr/share/doc/cairnflow/`.
- The TypeScript SDK `@cairnflow/sdk` on npm, published with provenance.
- The Python SDK `cairnflow` on PyPI (sdist and wheel).
- The Go SDK through its tag `sdk/go/vX.Y.Z`: a Go module in a subdirectory is fetched by its
  tag, there is no registry.
- Release notes in `release-notes/vX.Y.Z.md`.

## Steps

0. **Dry run**, once before the first tag and after every change to the workflow: `gh workflow run
   release.yml` (from a branch whose name has no `/`, or from `main`) builds the binaries and
   uploads them as workflow artifacts, builds the image and runs the quickstart against it with
   step 7's smoke test — without a Release and without a push to ghcr.io. A dry run goes through
   no approval: only a tag's `image` job runs in the `release` environment. Check one archive with
   the same smoke test.
1. **Freeze**: no merges to `main` except the release commit.
2. **Ready** passes on the release commit: `scripts/check.sh` (full profile), and the nightly rows
   (failpoints, ambiguous-op faults, simulation with 64 seeds, end-to-end on S3) are green on it.
3. **Upgrade test**: the mixed-binary upgrade test against the previous release tag
   (`scripts/mixed-binary.sh`) passes. Skipped for the first release (no previous tag).
4. **Release notes**: move `release-notes/unreleased/*` into `release-notes/vX.Y.Z.md`; every
   breaking change has a migration note (see [`docs/compatibility.md`](docs/compatibility.md)).
   Update `CHANGELOG.md`.
5. **Versions**: set `version` in the workspace `Cargo.toml`, in `sdk/typescript/package.json`
   (`X.Y.Z-beta.N`: `scripts/publish.ts` refuses anything else for now), and in
   `sdk/python/pyproject.toml` and `src/cairnflow/__init__.py` (`__version__`; the same version in
   PEP 440 form, `X.Y.ZbN` — `scripts/smoke_wheel.py` checks that the two match). The install
   commands of `README.md` and `docs/quickstart.md` name the tag and the archives: update them in
   the same commit. Commit `chore: release vX.Y.Z`.
6. **Tag** `vX.Y.Z` (signed) and push the tag. The `release` workflow builds the binaries, generates
   `THIRD_PARTY_LICENSES` (`scripts/third-party-licenses.sh`), builds the image on each
   architecture and pushes each by digest, and drafts the GitHub Release. The job that joins the
   two images under the tag waits for an approval in the `release` environment; until then nothing
   on `ghcr.io` carries the tag.
7. **Check the draft**: download one archive per platform, and pull the image; then run the
   quickstart of `README.md` against them mechanically:

   ```sh
   scripts/release-smoke.sh --bin-dir <extracted archive>
   scripts/release-smoke.sh --image ghcr.io/cairnflowdev/cairnflow:vX.Y.Z
   ```

   Without Docker on your machine, `gh workflow run image-smoke.yml -f image=ghcr.io/cairnflowdev/cairnflow:vX.Y.Z`
   runs the second command on a GitHub runner.

   It installs the npm package outside the repository, starts the runtime with auth on, registers,
   invokes, kills the node with `SIGKILL` in the middle of an invocation and checks that it
   completes with its side effect run once; for the image also the non-root user, the licenses and
   the console. Publish the release. A GitHub **pre-release** is not served by
   `releases/latest/download/…`: the install commands use `releases/download/<tag>/…`, which works
   for both.
8. **npm**: `cd sdk/typescript && npm run publish:beta` (a dry run by default; see the script),
   then again with `--yes` — outside CI it also needs `--no-provenance`. The person running it has
   done `npm login` to the `cairnflow` org (2FA).
9. **PyPI**: `cd sdk/python && uv build && uv publish`, with the maintainers' credentials for the
   `cairnflow` project (an API token, or a trusted publisher configured for the repository).
10. **Go**: push the module's tag at the same commit:
    `git tag sdk/go/vX.Y.Z vX.Y.Z && git push origin sdk/go/vX.Y.Z`. It does not match `v*`, so it
    does not run the workflow again. Check that it resolves
    (`go list -m github.com/cairnflowdev/cairnflow/sdk/go@vX.Y.Z`), then drop the `replace` advice
    from `sdk/go/README.md`.
11. Announce in Discussions.

## Repository settings a release relies on

- An environment named `release` with required reviewers (Settings → Environments). Without
  reviewers the image job pushes as soon as a `v*` tag exists.
- A tag ruleset that lets only maintainers create `v*` tags.
- The `cairnflow` package on ghcr.io readable by the users the quickstart is written for: the
  install command pulls it without a login.
- The names `@cairnflow/sdk` (npm) and `cairnflow` (PyPI) owned by the maintainers.

## License dates

Each version's Business Source License converts to Apache-2.0 four years after that version is
first published (see [`LICENSE`](LICENSE)). The release date in `release-notes/vX.Y.Z.md` is the
date that counts; do not edit it later.

## Advisories

Before tagging, re-read `.cargo/audit.toml`: every ignored advisory must still have a correct
justification on the release date.
