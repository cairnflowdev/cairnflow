// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Publishes `@cairnflow/sdk` to npm.
 *
 * **Dry run** by default (`npm publish --dry-run`): prints exactly the tarball that
 * would be published, sends nothing. Only `--yes` publishes for real. Checks before
 * publishing:
 *
 * 1. `version` is either stable (`X.Y.Z` → dist-tag `latest`) or a prerelease
 *    (`X.Y.Z-(alpha|beta|rc).N` → dist-tag `alpha`/`beta`/`rc`, never `latest`), and
 *    `publishConfig.access` is `"public"`.
 * 2. The `sdk/typescript` tree is clean in git (the release matches a commit).
 * 3. `tsc --noEmit` and the tarball smoke test (`scripts/smoke-pack.ts`, needs the
 *    `cairnflow` binary; `--skip-smoke` skips it when it already ran in the full check).
 * 4. Provenance: can only be produced in CI with OIDC (GitHub Actions, public repo).
 *    Outside CI you must say `--no-provenance` explicitly; otherwise it stops.
 *
 * `node scripts/publish.ts [--yes] [--skip-smoke] [--no-provenance]` (from `sdk/typescript`).
 */

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const sdkDir = resolve(fileURLToPath(new URL(".", import.meta.url)), "..");
const args = new Set(process.argv.slice(2));
const real = args.has("--yes");
const inCi = process.env.GITHUB_ACTIONS === "true";

function fail(msg: string): never {
  console.error(`publish: ${msg}`);
  process.exit(1);
}

const pkg = JSON.parse(readFileSync(join(sdkDir, "package.json"), "utf8")) as {
  name: string;
  version: string;
  license: string;
  publishConfig?: { access?: string; tag?: string };
};

const semverMatch = /^(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.\d+)?$/.exec(pkg.version);
if (!semverMatch) {
  fail(`version ${pkg.version} must be X.Y.Z or X.Y.Z-(alpha|beta|rc).N`);
}
const distTag = semverMatch[2] ?? "latest";

if (pkg.publishConfig?.access !== "public") {
  fail(`publishConfig.access must be "public", found ${JSON.stringify(pkg.publishConfig)}`);
}
if (pkg.publishConfig?.tag && pkg.publishConfig.tag !== distTag) {
  fail(`publishConfig.tag (${pkg.publishConfig.tag}) conflicts with inferred dist-tag (${distTag})`);
}
if (pkg.license !== "Apache-2.0") fail(`license must be Apache-2.0, found ${pkg.license}`);

const dirty = execFileSync("git", ["status", "--porcelain", "--", "."], { cwd: sdkDir, encoding: "utf8" }).trim();
if (dirty && real) fail(`sdk/typescript has uncommitted changes:\n${dirty}`);

if (!inCi && !args.has("--no-provenance")) {
  fail("provenance needs CI with OIDC (GitHub Actions on a public repo); pass --no-provenance to publish without it");
}

const run = (cmd: string, argv: string[]) => {
  console.log(`$ ${cmd} ${argv.join(" ")}`);
  execFileSync(cmd, argv, { cwd: sdkDir, stdio: "inherit" });
};
run(join(sdkDir, "node_modules", ".bin", "tsc"), ["--noEmit"]);
if (!args.has("--skip-smoke")) run(process.execPath, [join(sdkDir, "scripts", "smoke-pack.ts")]);

const publish = ["publish", "--access", "public", "--tag", distTag];
if (inCi) publish.push("--provenance");
if (!real) publish.push("--dry-run");
run("npm", publish);
console.log(
  real
    ? `published ${pkg.name}@${pkg.version} with dist-tag ${distTag}`
    : `dry run of ${pkg.name}@${pkg.version} (dist-tag ${distTag}) done — rerun with --yes to publish`,
);
