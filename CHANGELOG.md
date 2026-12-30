# Changelog

Release notes for each version live in [`release-notes/`](release-notes/); this
file lists the releases.

## Unreleased

Nothing yet. A change goes into [`release-notes/unreleased/`](release-notes/unreleased/)
and is merged into the next version's notes when it is released.

## 1.0.0-rc.1 — 2026-12-31

First Release Candidate for Cairnflow `v1.0.0`: range manifest envelope (`0xCF02` / gate 19), clock-skew-safe SlateDB GC, strict OS5 trash guards, SaaS auto memory-budget defaults, parallel multi-range `/query` isolation with Landlock+seccomp sandbox, pull-mode revisions and safe rolling deploy, 5 core production metrics, OIDC/Cosign/SBOM release pipeline, and 1.0 parity across TypeScript, Python, Go, and Rust SDKs. Notes:
[`release-notes/v1.0.0-rc.1.md`](release-notes/v1.0.0-rc.1.md).

## 0.1.0-beta.2 — 2026-12-14

Durable external signal and awakeable delivery under concurrent execution and throttling, plus reliability hardening across control endpoints (`/resume`, `/cancel`, `/send`), catalog-parked ordering, schedule admission and pagination, non-sticky L0 background throttling, queue backoff, GCRA settlement, refused-tenant flow control, replay budget isolation, and mid-BIDI billing. Notes:
[`release-notes/v0.1.0-beta.2.md`](release-notes/v0.1.0-beta.2.md).

## 0.1.0-beta.1 — 2026-12-13

Durable ingestion queues (including keyed debounce, singleton coalescing, DLQ/callbacks, and Console UI), native `gs://` support, `cairn dev`, browser-safe `cairnChatTransport`, `@cairnflow/sdk/proxy`, durable `cairnTools`, multi-node `connect({ urls })`, `--flag=value` CLI parsing, and scoped SQL warnings. Notes:
[`release-notes/v0.1.0-beta.1.md`](release-notes/v0.1.0-beta.1.md).

## 0.1.0-beta.0 — 2026-12-01

The first public release. Notes:
[`release-notes/v0.1.0-beta.0.md`](release-notes/v0.1.0-beta.0.md).
