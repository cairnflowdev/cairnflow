#!/usr/bin/env node
// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * Keeps every versioned file in the repository synchronized to one semver string.
 *
 * Usage:
 *   node scripts/bump-version.ts --check            # fail if any of the 14 files drifted
 *   node scripts/bump-version.ts 1.0.0              # bump all 14 files to 1.0.0 (and PEP 440)
 *   node scripts/bump-version.ts 1.0.0-rc.1         # prerelease (PEP 440: 1.0.0rc1)
 *
 * Synchronized files (14):
 *   1.  Cargo.toml
 *   2.  Cargo.lock
 *   3.  sdk/rust/Cargo.toml
 *   4.  sdk/rust/Cargo.lock
 *   5.  sdk/typescript/package.json
 *   6.  sdk/typescript/package-lock.json
 *   7.  sdk/python/pyproject.toml
 *   8.  sdk/python/src/cairnflow/__init__.py
 *   9.  sdk/go/README.md
 *   10. deploy/helm/cairnflow/Chart.yaml
 *   11. deploy/helm/cairnflow/values.yaml
 *   12. README.md
 *   13. docs/quickstart.md
 *   14. docs/self-hosting.md
 */

import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const SEMVER_RE = /^(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(\d+))?$/;

function fail(msg: string): never {
  console.error(`bump-version: ${msg}`);
  process.exit(1);
}

function toPep440(semver: string): string {
  const m = SEMVER_RE.exec(semver);
  if (!m) fail(`invalid semver: ${semver} (expected X.Y.Z or X.Y.Z-(alpha|beta|rc).N)`);
  const [, base, pre, n] = m;
  if (!pre) return base;
  const tag = pre === "alpha" ? "a" : pre === "beta" ? "b" : "rc";
  return `${base}${tag}${n}`;
}

function readRel(rel: string): string {
  return readFileSync(join(ROOT, rel), "utf8");
}

function writeRel(rel: string, content: string): void {
  writeFileSync(join(ROOT, rel), content, "utf8");
}

function readWorkspaceVersion(tomlRel: string): string {
  const text = readRel(tomlRel);
  const m = /\[workspace\.package\][\s\S]*?^version\s*=\s*"([^"]+)"/m.exec(text);
  if (!m) fail(`could not find [workspace.package] version in ${tomlRel}`);
  return m[1];
}

function checkCargoLockVersion(lockRel: string, pkgName: string, expected: string, errors: string[]): void {
  const text = readRel(lockRel);
  const re = new RegExp(`\\[\\[package\\]\\]\\nname = "${pkgName}"\\nversion = "([^"]+)"`);
  const m = re.exec(text);
  if (!m) {
    errors.push(`${lockRel}: missing [[package]] entry for ${pkgName}`);
  } else if (m[1] !== expected) {
    errors.push(`${lockRel}: ${pkgName} is ${m[1]}, expected ${expected}`);
  }
}

function checkAll(expectedTag?: string): void {
  const version = readWorkspaceVersion("Cargo.toml");
  if (!SEMVER_RE.test(version)) {
    fail(`Cargo.toml version '${version}' is not valid semver`);
  }
  if (expectedTag) {
    const cleanTag = expectedTag.replace(/^v/, "");
    if (cleanTag !== version) {
      fail(`tag ${expectedTag} does not match Cargo.toml version ${version}`);
    }
  }
  const pep = toPep440(version);
  const tag = `v${version}`;
  const errors: string[] = [];

  // 2. Cargo.lock
  checkCargoLockVersion("Cargo.lock", "cairn-server", version, errors);

  // 3. sdk/rust/Cargo.toml
  const rustSdkVer = readWorkspaceVersion("sdk/rust/Cargo.toml");
  if (rustSdkVer !== version) {
    errors.push(`sdk/rust/Cargo.toml: [workspace.package] version is ${rustSdkVer}, expected ${version}`);
  }
  const rustSdkToml = readRel("sdk/rust/Cargo.toml");
  for (const m of rustSdkToml.matchAll(/^(cairnflow(?:-[a-z]+)?)\s*=\s*\{\s*version\s*=\s*"([^"]+)"/gm)) {
    if (m[2] !== version) {
      errors.push(`sdk/rust/Cargo.toml: ${m[1]} version is ${m[2]}, expected ${version}`);
    }
  }

  // 4. sdk/rust/Cargo.lock
  checkCargoLockVersion("sdk/rust/Cargo.lock", "cairnflow", version, errors);

  // 5. sdk/typescript/package.json
  const tsPkg = JSON.parse(readRel("sdk/typescript/package.json")) as { version: string };
  if (tsPkg.version !== version) {
    errors.push(`sdk/typescript/package.json: version is ${tsPkg.version}, expected ${version}`);
  }

  // 6. sdk/typescript/package-lock.json
  const tsLock = JSON.parse(readRel("sdk/typescript/package-lock.json")) as {
    version: string;
    packages?: Record<string, { version?: string }>;
  };
  if (tsLock.version !== version) {
    errors.push(`sdk/typescript/package-lock.json: top-level version is ${tsLock.version}, expected ${version}`);
  }
  if (tsLock.packages?.[""]?.version !== version) {
    errors.push(
      `sdk/typescript/package-lock.json: packages[""].version is ${tsLock.packages?.[""]?.version}, expected ${version}`,
    );
  }

  // 7. sdk/python/pyproject.toml
  const pyProject = readRel("sdk/python/pyproject.toml");
  const pyProjVer = /^version\s*=\s*"([^"]+)"/m.exec(pyProject)?.[1];
  if (pyProjVer !== pep) {
    errors.push(`sdk/python/pyproject.toml: version is ${pyProjVer}, expected ${pep}`);
  }

  // 8. sdk/python/src/cairnflow/__init__.py
  const pyInit = readRel("sdk/python/src/cairnflow/__init__.py");
  const pyInitVer = /^__version__\s*=\s*"([^"]+)"/m.exec(pyInit)?.[1];
  if (pyInitVer !== pep) {
    errors.push(`sdk/python/src/cairnflow/__init__.py: __version__ is ${pyInitVer}, expected ${pep}`);
  }

  // 9. sdk/go/README.md
  const goReadme = readRel("sdk/go/README.md");
  const goVers = [...goReadme.matchAll(/github\.com\/cairnflowdev\/cairnflow\/sdk\/go@(v\d+\.\d+\.\d+(?:-(?:alpha|beta|rc)\.\d+)?)/g)];
  if (goVers.length === 0) {
    errors.push(`sdk/go/README.md: no pinned module version @v... found`);
  }
  for (const m of goVers) {
    if (m[1] !== tag) {
      errors.push(`sdk/go/README.md: found ${m[1]}, expected ${tag}`);
    }
  }

  // 10. deploy/helm/cairnflow/Chart.yaml
  const chart = readRel("deploy/helm/cairnflow/Chart.yaml");
  const chartVer = /^version:\s*"?([^"\n]+)"?/m.exec(chart)?.[1]?.trim();
  if (chartVer !== version) {
    errors.push(`deploy/helm/cairnflow/Chart.yaml: version is ${chartVer}, expected ${version}`);
  }
  const appVer = /^appVersion:\s*"?([^"\n]+)"?/m.exec(chart)?.[1]?.trim();
  if (appVer !== version) {
    errors.push(`deploy/helm/cairnflow/Chart.yaml: appVersion is ${appVer}, expected ${version}`);
  }

  // 11. deploy/helm/cairnflow/values.yaml
  const values = readRel("deploy/helm/cairnflow/values.yaml");
  const imgTag = /^\s+tag:\s*([^\s#]+)/m.exec(values)?.[1];
  if (imgTag !== tag) {
    errors.push(`deploy/helm/cairnflow/values.yaml: image.tag is ${imgTag}, expected ${tag}`);
  }

  // 12–14. README.md, docs/quickstart.md, and docs/self-hosting.md
  for (const doc of ["README.md", "docs/quickstart.md", "docs/self-hosting.md"]) {
    const text = readRel(doc);
    const matches = [
      ...text.matchAll(
        /(?:cairnflow-|releases\/download\/|ghcr\.io\/cairnflowdev\/cairnflow:)(v\d+\.\d+\.\d+(?:-(?:alpha|beta|rc)\.\d+)?)/g,
      ),
    ];
    if (matches.length === 0) {
      errors.push(`${doc}: no release tag references found`);
    }
    for (const m of matches) {
      if (m[1] !== tag) {
        errors.push(`${doc}: found ${m[1]}, expected ${tag}`);
      }
    }
  }

  if (errors.length > 0) {
    console.error(`bump-version: version drift detected (Cargo.toml = ${version}, PEP 440 = ${pep}):`);
    for (const e of errors) console.error(`  - ${e}`);
    process.exit(1);
  }
  console.log(`bump-version: all 14 files match ${version} (PEP 440 ${pep}, tag ${tag})`);
}

function bumpAll(next: string): void {
  if (!SEMVER_RE.test(next)) {
    fail(`invalid target version '${next}' (expected X.Y.Z or X.Y.Z-(alpha|beta|rc).N)`);
  }
  const pep = toPep440(next);
  const tag = `v${next}`;
  const chartVer = next;

  // 1. Cargo.toml
  writeRel(
    "Cargo.toml",
    readRel("Cargo.toml").replace(
      /(\[workspace\.package\][\s\S]*?^version\s*=\s*")[^"]+(")/m,
      `$1${next}$2`,
    ),
  );

  // 3. sdk/rust/Cargo.toml
  writeRel(
    "sdk/rust/Cargo.toml",
    readRel("sdk/rust/Cargo.toml")
      .replace(/(\[workspace\.package\][\s\S]*?^version\s*=\s*")[^"]+(")/m, `$1${next}$2`)
      .replace(/(^cairnflow(?:-[a-z]+)?\s*=\s*\{\s*version\s*=\s*")[^"]+(")/gm, `$1${next}$2`),
  );

  // 5. sdk/typescript/package.json
  writeRel(
    "sdk/typescript/package.json",
    readRel("sdk/typescript/package.json").replace(/^(\s*"version":\s*")[^"]+(")/m, `$1${next}$2`),
  );

  // 6. sdk/typescript/package-lock.json
  const lockText = readRel("sdk/typescript/package-lock.json");
  const lockObj = JSON.parse(lockText) as {
    version: string;
    packages?: Record<string, { version?: string }>;
  };
  lockObj.version = next;
  if (lockObj.packages?.[""]) lockObj.packages[""].version = next;
  writeRel("sdk/typescript/package-lock.json", `${JSON.stringify(lockObj, null, 2)}\n`);

  // 7. sdk/python/pyproject.toml
  writeRel(
    "sdk/python/pyproject.toml",
    readRel("sdk/python/pyproject.toml").replace(/(^version\s*=\s*")[^"]+(")/m, `$1${pep}$2`),
  );

  // 8. sdk/python/src/cairnflow/__init__.py
  writeRel(
    "sdk/python/src/cairnflow/__init__.py",
    readRel("sdk/python/src/cairnflow/__init__.py").replace(
      /(^__version__\s*=\s*")[^"]+(")/m,
      `$1${pep}$2`,
    ),
  );

  // 9. sdk/go/README.md
  writeRel(
    "sdk/go/README.md",
    readRel("sdk/go/README.md").replace(
      /(github\.com\/cairnflowdev\/cairnflow\/sdk\/go@)v\d+\.\d+\.\d+(?:-(?:alpha|beta|rc)\.\d+)?/g,
      `$1${tag}`,
    ),
  );

  // 10. deploy/helm/cairnflow/Chart.yaml
  writeRel(
    "deploy/helm/cairnflow/Chart.yaml",
    readRel("deploy/helm/cairnflow/Chart.yaml")
      .replace(/(^version:\s*)\S+/m, `$1${chartVer}`)
      .replace(/(^appVersion:\s*")[^"]+(")/m, `$1${next}$2`),
  );

  // 11. deploy/helm/cairnflow/values.yaml
  writeRel(
    "deploy/helm/cairnflow/values.yaml",
    readRel("deploy/helm/cairnflow/values.yaml").replace(/(^\s+tag:\s*)\S+/m, `$1${tag}`),
  );

  // 12–14. README.md, docs/quickstart.md, and docs/self-hosting.md
  for (const doc of ["README.md", "docs/quickstart.md", "docs/self-hosting.md"]) {
    writeRel(
      doc,
      readRel(doc).replace(
        /(cairnflow-|releases\/download\/|ghcr\.io\/cairnflowdev\/cairnflow:)v\d+\.\d+\.\d+(?:-(?:alpha|beta|rc)\.\d+)?/g,
        `$1${tag}`,
      ),
    );
  }

  // 2 & 4. Refresh Cargo.lock files offline without touching external crates.
  execFileSync("cargo", ["update", "--workspace", "--offline"], { cwd: ROOT, stdio: "inherit" });
  execFileSync("cargo", ["update", "--workspace", "--offline"], {
    cwd: join(ROOT, "sdk", "rust"),
    stdio: "inherit",
  });

  checkAll();
}

const argv = process.argv.slice(2);
if (argv.includes("--check")) {
  const tagIdx = argv.indexOf("--tag");
  let expectedTag: string | undefined;
  if (tagIdx >= 0) {
    expectedTag = argv[tagIdx + 1];
    if (!expectedTag || expectedTag.startsWith("-")) {
      fail("--tag requires a value (e.g. --tag v1.0.0)");
    }
  }
  checkAll(expectedTag);
} else if (argv.length === 1 && !argv[0].startsWith("-")) {
  bumpAll(argv[0]);
} else {
  fail("usage: node scripts/bump-version.ts --check [--tag vX.Y.Z] | <version>");
}
