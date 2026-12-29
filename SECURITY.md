# Security policy

## Reporting a vulnerability

Please report vulnerabilities **privately** through GitHub's
[private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability)
("Report a vulnerability" under the repository's **Security** tab). Do not open
a public issue, discussion or pull request for a security problem.

If you cannot use GitHub's private reporting, email security@cairnflow.dev instead.

Include what you can: affected version or commit, configuration (single node or
cluster, object store, `--profile saas` or not, authentication mode), steps to
reproduce, and the impact you expect.

## What to expect

- Acknowledgement within **3 business days**.
- A first assessment (confirmed or not, severity) within **10 business days**.
- A fix or mitigation for confirmed high-severity issues as fast as we can; we
  coordinate the disclosure date with you, normally within 90 days of the
  report.
- Credit in the advisory and release notes unless you prefer otherwise.

## Supported versions

Security fixes land on `main` and are backported to the current `1.x` release
line.

| Version | Supported |
|---|---|
| `1.x` (latest minor) | yes |
| `0.1.0-beta.2` | upgrade path to `1.0.0` (see [`docs/compatibility.md`](docs/compatibility.md)) |
| older `0.x` releases | no — upgrade |

## Scope

In scope: the engine (`cairnflow`, `cairn-query-worker`, `cairn`, `cairn-ctl`), the
web console, all four official SDKs (TypeScript, Python, Go, Rust), the container
image, and the deployment manifests in `deploy/`.

Before deploying for several mutually untrusted tenants, read
[`docs/self-hosting-security.md`](docs/self-hosting-security.md): several
protections are off by default when self-hosting and must be enabled with flags
(or `--profile saas`). Reports that a protection documented there as "off by
default" is off are not vulnerabilities, but we welcome suggestions to make the
defaults safer.
