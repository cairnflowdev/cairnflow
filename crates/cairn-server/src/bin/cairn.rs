// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! The `cairn` CLI — thin, calls the admin API over HTTP.
//!
//! Thin on purpose: every capability lives in the API so anyone can call it with
//! `curl`; the CLI only saves keystrokes and prints readably. No argument parsing
//! library — the same hand-written style as `main.rs`, and an eight-command CLI does
//! not need more yet.
//!
//! ```sh
//! cairn --server http://127.0.0.1:8080 services
//! cairn invoke OrderService submit --key customer-1 --input '{"dish":"pho"}'
//! cairn invocations --status running
//! cairn cancel 00016f0a...
//! ```

// The CLI runs outside the cluster, calling the admin API over a real network — it never
// runs in the simulation, so requests go out directly rather than through `egress`.
#![allow(
    clippy::disallowed_methods,
    reason = "CLI outside the cluster, never runs in the simulation"
)]

use serde_json::Value;

const DEFAULT_SERVER: &str = "http://127.0.0.1:8080";

fn usage() -> ! {
    eprintln!(
        "cairn [--server URL] [--token KEY] [--json] [--no-follow-leader] <command>\n\
         \n\
         Commands:\n\
         \x20 dev [--port 8080] [--host 127.0.0.1] start a local dev server + Console UI (/ui/)\n\
         \x20     [--data-dir .cairn-dev | --ephemeral]\n\
         \x20     [--sdk URL]... [--poll-ms 2000]  auto-discover and reload local SDK endpoints\n\
         \x20 register <uri>                       register an SDK deployment\n\
         \x20 deployments                          registered deployments (id, revision)\n\
         \x20 deployments rm <id>                  remove a deployment that is no longer a revision\n\
         \x20 workers [--all-nodes] [--pool P]     list connected pull-mode workers\n\
         \x20 revision <service> <id> [--expect ID] move a service's revision (rollback)\n\
         \x20 services                             callable services and handlers\n\
         \x20 invoke <service> <handler>           call a service\n\
         \x20        [--key K] [--input DATA]      DATA is the body; `-` reads stdin\n\
         \x20        [--send]                      fire-and-forget (/send); returns invocation id\n\
         \x20        [--scope S] [--limit-key L]   flow control; a limit key needs a scope\n\
         \x20 status <id>                          status of one invocation\n\
         \x20 journal <id>                         journal of an invocation\n\
         \x20 invocations [--status S] [--limit N] list invocations\n\
         \x20             [--all-nodes]            every node in the cluster (?scope=cluster)\n\
         \x20             [--cursor C] [--root]    keyset pages from the query layer (any\n\
         \x20             [--tag k=v] [--class L]  of these flags selects it; --cursor ''\n\
         \x20             [--service S]            is the first page)\n\
         \x20 sql <query>                          read-only SQL (POST /query), e.g.\n\
         \x20                                      \"SELECT class, sum(count) FROM\n\
         \x20                                      sys_invocation_counts GROUP BY class\"\n\
         \x20 stats [--window 5m|15m|1h]           per-handler summary: turns, outcomes,\n\
         \x20       [--tenant T] [--all-nodes]     failed attempts, p50/p99/max\n\
         \x20 capture <service> <handler>          capture the handler's next runs\n\
         \x20         [--tenant T] [--deployment D] [--count N] [--ttl SECONDS]\n\
         \x20 capture ls [--tenant T]              live capture requests + stored bundles\n\
         \x20 capture get <tenant> <id> [--out F]  download a capture bundle (default <id>.bundle)\n\
         \x20 replay --bundle <file>               replay a capture bundle locally, no cluster needed\n\
         \x20        [--endpoint URL]              SDK endpoint other than the one in the bundle\n\
         \x20 cancel <id>                          cancel an invocation\n\
         \x20 purge <id>                           purge a finished invocation\n\
         \x20 resume <id>                          resume a paused invocation\n\
         \x20 signal <id> <name|number> [--value JSON] wake an invocation from outside\n\
         \x20 resolve <svc> <key> <name> [--value J] resolve a promise from outside\n\
         \x20 reject <svc> <key> <name> <message>  reject a promise\n\
         \x20 promise <svc> <key> <name>           whether a promise has a result yet\n\
         \x20 workflow <svc> <key> [--attach]      a workflow's result; --attach waits for it\n\
         \x20          [--scope S]                 (no id needed: it is derived from svc+key)\n\
         \x20 cluster                              who leads which partition\n\
         \x20 ranges                               range table: version, key span, gen, intent\n\
         \x20 ranges split <id> [--at HEX16]       split a range (default: middle of its span)\n\
         \x20 ranges merge <left> <right>          merge two adjacent ranges\n\
         \x20 rules                                rule book (concurrency limits)\n\
         \x20 rules set <pattern>                  add or change a rule (merge)\n\
         \x20       [--concurrency N|unlimited]\n\
         \x20       [--description TXT] [--disabled|--enabled]\n\
         \x20 rules rm <pattern>                   remove a rule\n\
         \x20 limits                               usage/limit/available per tier\n\
         \x20 vqueues                              queues that have work\n\
         \x20 scheduler                            queue depth and what is blocking\n\
         \x20 queues [ls] [--scope S]              list durable ingestion queues\n\
         \x20 queues get <name> [--scope S]        show one queue (backlog, in-flight, errors)\n\
         \x20 queues put <name> --target S/H       create or replace a queue (unspecified options reset\n\
         \x20        [--rate N] [--burst N]        to defaults; --key K, --scope S, --rate-unit invocations|messages,\n\
         \x20        [--batch N] [--window MS]     --max-in-flight N, --max-backlog-bytes N, --limit-key L,\n\
         \x20        [--dlq Q] [--on-failure S/H[:K]] [--debounce-ms MS] [--debounce-max-wait-ms MS]\n\
         \x20        [--singleton skip|cancel] [--paused])\n\
         \x20 queues enqueue <name>                enqueue JSON (--data JSON|- or --file NDJSON|-,\n\
         \x20        [--scope S] [--key K]         --header K=V, --idempotency-key ID, --match-seq N)\n\
         \x20 queues pause|resume|rm <name> [--scope S] pause, resume, or delete a queue\n\
         \x20 queues debounce [ls|get|flush|rm] <name> [<key>] [--scope S]\n\
         \x20                                      inspect, force-flush, or discard pending debounce keys\n\
         \x20 queues advance <name> [--scope S]    skip a missing/corrupt chunk (dry-run by\n\
         \x20        --past-chunk SEQ [--apply]    default; pass --apply to commit)\n\
         \x20 schedules [ls] [--scope S]           list server-side schedules\n\
         \x20 schedules get <name> [--scope S]     show one schedule (next/recent fires, counters)\n\
         \x20 schedules put <name> --target S/H    create or replace a schedule (unspecified options reset\n\
         \x20        [--tz ZONE] [--key K]         to defaults; --cron EXPR | --every-ms N, --input JSON,\n\
         \x20        [--overlap skip|allow]        --jitter-ms MS, --limit-key L, --scope S, --paused)\n\
         \x20 schedules pause|resume|rm <name> [--scope S] pause, resume, or delete a schedule\n\
         \x20 schedules trigger <name> [--scope S] [--idempotency-key ID] fire a schedule once now\n\
         \x20 keys                                 the cluster's API keys (secrets not shown)\n\
         \x20 keys create <tenant> <role>          create a key; role: invoke | view | admin |\n\
         \x20                                      provision | cluster-admin (view and provision\n\
         \x20                                      need `cairn-ctl cluster enable-key-roles` once)\n\
         \x20 keys rm <id>                         delete a key\n\
         \x20 keys check <id>                      whether any node still accepts a key (after rm returns 202)\n\
         \n\
         --server defaults to CAIRNFLOW_SERVER, then {DEFAULT_SERVER}\n\
         --token API key (sent as `Authorization: Bearer`), defaults to CAIRNFLOW_TOKEN\n\
         --no-follow-leader disables automatic 503 leader redirects\n\
         --json prints the API's raw JSON instead of a table"
    );
    std::process::exit(2);
}

struct Cli {
    server: String,
    json: bool,
    follow_leader: bool,
    client: reqwest::Client,
    /// API key — every route except `/health` requires it when the cluster has auth on.
    token: Option<String>,
}

/// Validates a `leader` URL returned in a `503` response before forwarding the bearer token.
/// Requires exact `http`/`https` scheme equality with `origin`, printable ASCII host,
/// no userinfo, no path prefix (only `""` or `"/"`), and no query/fragment. Bare `host:port`
/// (with explicit port) is accepted only on `http://` origins.
fn safe_leader_url(origin: &str, candidate: &str) -> Option<String> {
    let orig = reqwest::Url::parse(origin.trim()).ok()?;
    if !matches!(orig.scheme(), "http" | "https") {
        return None;
    }
    let trimmed = candidate.trim();
    if trimmed.is_empty()
        || trimmed
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || b == b'\\')
    {
        return None;
    }
    let bare = !trimmed.contains("://");
    let raw = if bare {
        if orig.scheme() != "http"
            || trimmed.contains(['/', '?', '#', '@'])
            || trimmed.ends_with(':')
        {
            return None;
        }
        format!("http://{trimmed}")
    } else {
        trimmed.to_string()
    };
    let cand = reqwest::Url::parse(&raw).ok()?;
    let scheme = cand.scheme();
    if scheme != orig.scheme() {
        return None;
    }
    if bare && cand.port().is_none() {
        return None;
    }
    if !cand.username().is_empty() || cand.password().is_some() {
        return None;
    }
    if cand.query().is_some() || cand.fragment().is_some() {
        return None;
    }
    if !matches!(cand.path(), "" | "/") {
        return None;
    }
    let host = cand.host_str()?;
    let mut out = format!("{scheme}://{host}");
    if let Some(port) = cand.port() {
        out.push(':');
        out.push_str(&port.to_string());
    }
    Some(out)
}

#[derive(Debug)]
struct CliError(String);

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl<E: std::error::Error> From<E> for CliError {
    fn from(e: E) -> Self {
        Self(e.to_string())
    }
}

type Result<T> = std::result::Result<T, CliError>;

impl Cli {
    /// Attaches the API key if there is one.
    fn authed(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(t) => req.bearer_auth(t),
            None => req,
        }
    }

    /// Sends the request, **following the `leader` field of a `503`** — the API's
    /// machine-readable contract (see `ErrorBody`). Once is enough: if the new leader also
    /// returns 503 the cluster is electing, just tell the user the truth.
    async fn request_with_headers(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<(Vec<u8>, &str)>,
        headers: &[(&str, &str)],
    ) -> Result<(reqwest::StatusCode, String)> {
        let mut base = self.server.clone();
        for hop in 0..2 {
            let url = format!("{base}{path}");
            let mut req = self.authed(self.client.request(method.clone(), &url));
            for (k, v) in headers {
                req = req.header(*k, *v);
            }
            if let Some((b, content_type)) = &body {
                req = req
                    .header(reqwest::header::CONTENT_TYPE, *content_type)
                    .body(b.clone());
            }
            let resp = req.send().await?;
            let status = resp.status();
            let text = resp.text().await?;
            if self.follow_leader && status == reqwest::StatusCode::SERVICE_UNAVAILABLE && hop == 0
            {
                if let Some(leader) = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("leader")?.as_str().map(String::from))
                    .and_then(|cand| safe_leader_url(&self.server, &cand))
                {
                    base = leader;
                    continue;
                }
            }
            return Ok((status, text));
        }
        unreachable!("the loop above always returns on hop 1");
    }

    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<(Vec<u8>, &str)>,
    ) -> Result<(reqwest::StatusCode, String)> {
        self.request_with_headers(method, path, body, &[]).await
    }

    async fn get(&self, path: &str) -> Result<(reqwest::StatusCode, String)> {
        self.request(reqwest::Method::GET, path, None).await
    }

    /// POST an arbitrary body — for `/invoke` (the payload belongs to the service, not to us).
    async fn post(&self, path: &str, body: Vec<u8>) -> Result<(reqwest::StatusCode, String)> {
        self.request(
            reqwest::Method::POST,
            path,
            Some((body, "application/octet-stream")),
        )
        .await
    }

    /// POST JSON — for admin endpoints using the `Json` extractor (it requires the content type).
    async fn post_json(&self, path: &str, body: Vec<u8>) -> Result<(reqwest::StatusCode, String)> {
        self.request(
            reqwest::Method::POST,
            path,
            Some((body, "application/json")),
        )
        .await
    }

    async fn post_json_headers(
        &self,
        path: &str,
        body: Vec<u8>,
        headers: &[(&str, &str)],
    ) -> Result<(reqwest::StatusCode, String)> {
        self.request_with_headers(
            reqwest::Method::POST,
            path,
            Some((body, "application/json")),
            headers,
        )
        .await
    }

    async fn put_json(&self, path: &str, body: Vec<u8>) -> Result<(reqwest::StatusCode, String)> {
        self.request(reqwest::Method::PUT, path, Some((body, "application/json")))
            .await
    }

    async fn delete(&self, path: &str) -> Result<(reqwest::StatusCode, String)> {
        self.request(reqwest::Method::DELETE, path, None).await
    }
}

/// Prints the result: `--json` prints it verbatim; otherwise `render` turns it into a
/// table. HTTP errors (4xx/5xx) print the API's `error` to stderr and exit 1.
fn emit(
    cli: &Cli,
    status: reqwest::StatusCode,
    text: &str,
    render: impl Fn(&Value) -> String,
) -> Result<()> {
    if !status.is_success() {
        let msg = serde_json::from_str::<Value>(text)
            .ok()
            .and_then(|v| v.get("error")?.as_str().map(String::from))
            .unwrap_or_else(|| text.to_string());
        return Err(CliError(format!("{}: {msg}", status.as_u16())));
    }
    if cli.json {
        println!("{text}");
        return Ok(());
    }
    // `204` has no body.
    let v: Value = if text.trim().is_empty() {
        Value::Null
    } else {
        serde_json::from_str(text)?
    };
    println!("{}", render(&v));
    Ok(())
}

/// The number in a field, `0` if absent. In the same spirit as [`s`]: the diagnostic
/// table still prints when the API drops a field because it is empty.
fn n(v: &Value, key: &str) -> u64 {
    v.get(key).and_then(Value::as_u64).unwrap_or(0)
}

/// The "not yet certain" part of a key revocation: `pending` nodes, or sessions that
/// could not be listed (`listed: false`).
fn unconfirmed(v: &Value, id: &str) -> String {
    let nodes: Vec<&str> = v
        .get("pending")
        .and_then(Value::as_array)
        .map(|p| p.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut why = Vec::new();
    if !nodes.is_empty() {
        why.push(format!("NOT yet confirmed by: {}", nodes.join(", ")));
    }
    if v.get("listed").and_then(Value::as_bool) == Some(false) {
        why.push("could not LIST sessions, so the set of live nodes is unknown".to_string());
    }
    if why.is_empty() {
        why.push("not yet confirmed by every node".to_string());
    }
    format!(
        "{} (they pick it up within one key-registry refresh, or refuse authenticated requests while unsure the registry is fresh; check again: `cairn keys check {id}`)",
        why.join("; ")
    )
}

fn s<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("-")
}

// ─────────────────────────────────────────────────────────── table rendering

fn render_deployments(v: &Value) -> String {
    let rows = v.as_array().cloned().unwrap_or_default();
    if rows.is_empty() {
        return "(no deployments registered)".into();
    }
    rows.iter()
        .map(|d| {
            let services = d
                .get("services")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            // The transport shows right on the first line: if `BIDI_STREAM` is declared
            // in the manifest and h2c cannot pass the proxy, every invocation of this
            // deployment fails at the transport, and the on-call person's first question
            // is "which mode is it running in".
            let current = d
                .get("currentFor")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            format!(
                "{}  {}  (wire v{}, {})  {services}{}",
                s(d, "id"),
                s(d, "endpoint"),
                d.get("wireVersion").and_then(Value::as_u64).unwrap_or(0),
                d.get("protocolMode").and_then(Value::as_str).unwrap_or("?"),
                if current.is_empty() {
                    "  [not a revision of any service]".to_string()
                } else {
                    format!("  [revision: {current}]")
                },
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_services(v: &Value) -> String {
    let rows = v.as_array().cloned().unwrap_or_default();
    if rows.is_empty() {
        return "(no services yet: register a deployment first)".into();
    }
    rows.iter()
        .map(|svc| {
            let handlers = svc
                .get("handlers")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .map(|h| match h.get("ty").and_then(Value::as_str) {
                            Some(t) => format!("{} ({t})", s(h, "name")),
                            None => s(h, "name").to_string(),
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            format!(
                "{}  [{}]  @ {}\n  handlers: {handlers}",
                s(svc, "name"),
                s(svc, "ty"),
                s(svc, "deployment"),
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn filter_workers_json(raw: &str, pool_filter: Option<&str>) -> String {
    let Some(pool) = pool_filter else {
        return raw.to_string();
    };
    let Ok(mut v) = serde_json::from_str::<Value>(raw) else {
        return raw.to_string();
    };
    if let Some(arr) = v.get_mut("workers").and_then(Value::as_array_mut) {
        arr.retain(|w| s(w, "pool") == pool);
    }
    serde_json::to_string(&v).unwrap_or_else(|_| raw.to_string())
}

fn render_workers(v: &Value, pool_filter: Option<&str>) -> String {
    let rows: Vec<&Value> = v
        .get("workers")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter(|w| pool_filter.is_none_or(|p| s(w, "pool") == p))
                .collect()
        })
        .unwrap_or_default();
    let mut lines = Vec::new();
    if v.get("partial").and_then(Value::as_bool) == Some(true) {
        let missing = v
            .get("missing")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default();
        lines.push(format!(
            "warning: partial response; missing nodes: {missing}"
        ));
    }
    if rows.is_empty() {
        lines.push("(no pull workers connected)".into());
        return lines.join("\n");
    }
    for w in rows {
        let rev_part = w
            .get("revision")
            .and_then(Value::as_str)
            .filter(|r| !r.is_empty())
            .map(|r| format!("  rev={r}"))
            .unwrap_or_default();
        let warn = if w.get("attachedToNonCurrent").and_then(Value::as_bool) == Some(true) {
            "  [non-current]"
        } else {
            ""
        };
        lines.push(format!(
            "{}  {}  node={}  dep={}{}  inflight={}/{}{}",
            s(w, "pool"),
            s(w, "workerId"),
            s(w, "node"),
            s(w, "deploymentId"),
            rev_part,
            n(w, "inflight"),
            n(w, "maxConcurrency"),
            warn,
        ));
    }
    lines.join("\n")
}

fn render_invoke(v: &Value) -> String {
    let id = s(v, "id");
    match s(v, "status") {
        "completed" => format!("completed  {id}\n{}", s(v, "output")),
        "waiting" => {
            format!("waiting    {id}\n(waiting on a timer or call: see `cairn status {id}`)")
        }
        "accepted" | "pending" | "running" => {
            format!("{}  {id}", s(v, "status"))
        }
        other => format!(
            "{other}  {id}\ncode {}: {}",
            v.get("code").and_then(Value::as_u64).unwrap_or(0),
            s(v, "message")
        ),
    }
}

fn render_rules(v: &Value) -> String {
    let mut out = format!("rule book v{}", n(v, "version"));
    let rules = v
        .get("rules")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if rules.is_empty() {
        out.push_str("\n(no rules: nothing is limited)");
    }
    for r in &rules {
        out.push_str(&format!(
            "\n{:<24} {:>9}  L{}{}{}",
            s(r, "pattern"),
            s(r, "concurrency"),
            n(r, "level"),
            if r.get("disabled").and_then(Value::as_bool) == Some(true) {
                "  [disabled]"
            } else {
                ""
            },
            match s(r, "description") {
                "" => String::new(),
                d => format!("  — {d}"),
            }
        ));
    }
    // The warning about `*` is printed **right here**, not only in the docs: this is where
    // people just typed the command, and this is the misunderstanding that fails in the
    // most expensive direction.
    if let Some(w) = v.get("warning").and_then(Value::as_str) {
        out.push_str(&format!("\n\nwarning: {w}"));
    }
    out
}

fn render_limits(v: &Value) -> String {
    let rows = v.as_array().cloned().unwrap_or_default();
    if rows.is_empty() {
        return "(no counter is non-zero)".into();
    }
    rows.iter()
        .map(|r| {
            let limit = r
                .get("limit")
                .and_then(Value::as_u64)
                .map(|n| n.to_string())
                .unwrap_or_else(|| "∞".into());
            format!(
                "p{} {:<48} {}/{}{}",
                n(r, "partition"),
                s(r, "counter"),
                n(r, "used"),
                limit,
                match r.get("rule").and_then(Value::as_str) {
                    Some(rule) => format!("   (rule {rule})"),
                    None => String::new(),
                }
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_vqueues(v: &Value) -> String {
    let rows = v.as_array().cloned().unwrap_or_default();
    if rows.is_empty() {
        return "(no queue has work)".into();
    }
    rows.iter()
        .map(|q| {
            format!(
                "p{} {:<40} waiting {:<4} granted {:<6}{}",
                n(q, "partition"),
                s(q, "queue"),
                n(q, "waiting"),
                n(q, "granted"),
                match q.get("blockedOn").and_then(Value::as_str) {
                    Some(b) => format!(" blocked on {b}"),
                    None => String::new(),
                }
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_scheduler(v: &Value) -> String {
    let rows = v.as_array().cloned().unwrap_or_default();
    rows.iter()
        .map(|p| {
            let blocked = p
                .get("blocked")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .map(|b| format!("{}={}", s(b, "resource"), n(b, "count")))
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_default();
            format!(
                "partition {}\n  turns {}/{}  locks {}  queues {} (waiting {}, eligible {})\n  \
                 rules v{}  granted {}  blocked: {}",
                n(p, "partition"),
                n(p, "turnsInUse"),
                n(p, "maxTurns"),
                n(p, "locksHeld"),
                n(p, "queues"),
                n(p, "waiting"),
                n(p, "eligible"),
                n(p, "rulesVersion"),
                n(p, "granted"),
                if blocked.is_empty() {
                    "—".into()
                } else {
                    blocked
                },
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_status(v: &Value) -> String {
    let mut out = format!("{}  {}", s(v, "status"), s(v, "id"));
    if let Some(o) = v.get("output").and_then(Value::as_str) {
        out.push('\n');
        out.push_str(o);
    }
    out
}

fn render_journal(v: &Value) -> String {
    let rows = v.as_array().cloned().unwrap_or_default();
    rows.iter()
        .map(|e| {
            let name = e
                .get("name")
                .and_then(Value::as_str)
                .map(String::from)
                .unwrap_or_else(|| s(e, "ty").to_string());
            let payload = s(e, "payload");
            let short = if payload.len() > 64 {
                format!("{}… ({} bytes)", &payload[..64], payload.len() / 2)
            } else {
                payload.to_string()
            };
            format!(
                "{:>3}  {:<28} {short}",
                e.get("index").and_then(Value::as_u64).unwrap_or(0),
                name,
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A page of `GET /invocations?cursor=`.
fn render_page(v: &Value) -> String {
    let rows = v
        .get("invocations")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut out = if rows.is_empty() {
        "(no invocations)".to_string()
    } else {
        rows.iter()
            .map(|r| {
                let key = r
                    .get("key")
                    .and_then(Value::as_str)
                    .map(|k| format!(" key={k}"))
                    .unwrap_or_default();
                format!(
                    "{}  {:<9} {:<10} {}/{}{key}",
                    s(r, "id"),
                    s(r, "class"),
                    s(r, "status"),
                    s(r, "service"),
                    s(r, "handler"),
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    if v.get("partial").and_then(Value::as_bool).unwrap_or(false) {
        out.push_str(&format!("\n(PARTIAL: {})", v["warnings"]));
    }
    if let Some(c) = v.get("nextCursor").and_then(Value::as_str) {
        out.push_str(&format!("\n(next page: --cursor {c})"));
    }
    out
}

/// The result of `POST /query`: column names, then one line per row, cells separated by tabs.
fn render_sql(v: &Value) -> String {
    let cols: Vec<String> = v["columns"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|c| c["name"].as_str().unwrap_or_default().to_string())
        .collect();
    let mut out = vec![cols.join("\t")];
    for r in v["rows"].as_array().into_iter().flatten() {
        out.push(
            r.as_array()
                .into_iter()
                .flatten()
                .map(|c| match c {
                    Value::String(s) => s.clone(),
                    Value::Null => "NULL".into(),
                    other => other.to_string(),
                })
                .collect::<Vec<_>>()
                .join("\t"),
        );
    }
    if v["partial"].as_bool().unwrap_or(false) {
        out.push(format!("(PARTIAL: {})", v["warnings"]));
    }
    out.join("\n")
}

fn render_invocations(v: &Value) -> String {
    // `?scope=cluster` returns an object; local returns an array.
    let rows = v
        .as_array()
        .or_else(|| v.get("invocations").and_then(Value::as_array))
        .cloned()
        .unwrap_or_default();
    let mut note = String::new();
    if v.get("partial").and_then(Value::as_bool).unwrap_or(false) {
        note = format!(
            "\n(PARTIAL: nodes not answering: {}; ranges nobody covers: {})",
            v.get("missing").map(Value::to_string).unwrap_or_default(),
            v.get("missingRanges")
                .map(Value::to_string)
                .unwrap_or_default()
        );
    }
    if rows.is_empty() {
        return format!("(no invocations){note}");
    }
    let body = rows
        .iter()
        .map(|r| {
            let target = match (
                r.get("service").and_then(Value::as_str),
                r.get("handler").and_then(Value::as_str),
            ) {
                (Some(sv), Some(h)) => match r.get("key").and_then(Value::as_str) {
                    Some(k) => format!("{sv}/{h} key={k}"),
                    None => format!("{sv}/{h}"),
                },
                _ => "-".into(),
            };
            let attempt = match n(r, "attempt") {
                0 => String::new(),
                a => format!("  attempt {a}"),
            };
            let node = r
                .get("node")
                .and_then(Value::as_str)
                .map(|x| format!("  @{x}"))
                .unwrap_or_default();
            format!(
                "{}  p{:<3} {:<10} {target}  {}{attempt}{node}",
                s(r, "id"),
                r.get("partition").and_then(Value::as_u64).unwrap_or(0),
                s(r, "status"),
                s(r, "deployment"),
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("{body}{note}")
}

fn render_stats(v: &Value) -> String {
    let rows = v
        .get("handlers")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut out = format!(
        "{:<12} {:<28} {:<16} {:>6} {:>5} {:>5} {:>5} {:>6} {:>6} {:>8} {:>8} {:>8}",
        "node",
        "tenant/service/handler",
        "deployment",
        "turns",
        "done",
        "failed",
        "paused",
        "retry✗",
        "susp",
        "p50ms",
        "p99ms",
        "maxms"
    );
    for r in &rows {
        let f = |k: &str| r.get(k).and_then(Value::as_f64).unwrap_or(0.0);
        out.push_str(&format!(
            "\n{:<12} {:<28} {:<16} {:>6} {:>5} {:>5} {:>5} {:>6} {:>6} {:>8.1} {:>8.1} {:>8.1}",
            s(r, "node"),
            format!("{}/{}/{}", s(r, "tenant"), s(r, "service"), s(r, "handler")),
            s(r, "deployment"),
            n(r, "turns"),
            n(r, "completed"),
            n(r, "failed"),
            n(r, "paused"),
            n(r, "failedAttempts"),
            n(r, "suspensions"),
            f("p50Ms"),
            f("p99Ms"),
            f("maxMs"),
        ));
    }
    if rows.is_empty() {
        out.push_str("\n(no turns in this window)");
    }
    if v.get("partial").and_then(Value::as_bool).unwrap_or(false) {
        out.push_str(&format!(
            "\n(PARTIAL: nodes not answering: {})",
            v.get("missing").map(Value::to_string).unwrap_or_default()
        ));
    }
    out
}

fn render_captures(v: &Value) -> String {
    let specs = v
        .get("captures")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let bundles = v
        .get("bundles")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut out = format!("tenant {}", s(v, "tenant"));
    for c in &specs {
        out.push_str(&format!(
            "\n  {}  {}/{}  deployment={}  remaining {}  expires {}",
            s(c, "id"),
            s(c, "service"),
            s(c, "handler"),
            c.get("deployment").and_then(Value::as_str).unwrap_or("*"),
            n(c, "remaining"),
            n(c, "expiresMs"),
        ));
    }
    if specs.is_empty() {
        out.push_str("\n  (no live capture requests)");
    }
    out.push_str(&format!("\nbundles ({}):", bundles.len()));
    for b in &bundles {
        out.push_str(&format!("\n  {}", b.as_str().unwrap_or("-")));
    }
    out
}

fn render_replay(v: &Value) -> String {
    if v.get("matches").and_then(Value::as_bool).unwrap_or(false) {
        format!("match  {} commands  {}", n(v, "upto"), s(v, "id"))
    } else {
        format!(
            "MISMATCH at command {}  journal {}  new code {}  {}",
            v.get("mismatchAt")
                .map(Value::to_string)
                .unwrap_or_else(|| "-".into()),
            s(v, "expected"),
            s(v, "got"),
            s(v, "message"),
        )
    }
}

fn render_cancel(v: &Value) -> String {
    if v.get("cancelled").and_then(Value::as_bool).unwrap_or(false) {
        format!("cancelled  {}", s(v, "id"))
    } else {
        format!(
            "nothing changed: the invocation was already {}  {}",
            s(v, "status"),
            s(v, "id")
        )
    }
}

fn render_cluster(v: &Value) -> String {
    let mut out = format!(
        "{} partition",
        v.get("partitionCount").and_then(Value::as_u64).unwrap_or(0)
    );
    if let Some(parts) = v.get("partitions").and_then(Value::as_array) {
        for p in parts {
            let n = p.get("partition").and_then(Value::as_u64).unwrap_or(0);
            match p.get("leader").and_then(Value::as_str) {
                Some(l) => out.push_str(&format!(
                    "\n  p{n:<3} leader {l} @ {}  (term {})",
                    s(p, "address"),
                    p.get("term").and_then(Value::as_u64).unwrap_or(0)
                )),
                None => out.push_str(&format!("\n  p{n:<3} (no leader yet)")),
            }
        }
    }
    if let Some(readers) = v.get("readers").and_then(Value::as_array) {
        for r in readers {
            out.push_str(&format!(
                "\n  reader p{} durable={} manifest={} {}",
                r.get("partition").and_then(Value::as_u64).unwrap_or(0),
                r.get("durableSeq").and_then(Value::as_u64).unwrap_or(0),
                r.get("manifestSeq").and_then(Value::as_u64).unwrap_or(0),
                if r.get("healthy").and_then(Value::as_bool).unwrap_or(false) {
                    "healthy"
                } else {
                    "WEDGED"
                }
            ));
        }
    }
    out
}

/// The range table of `/cluster`: one line per range, in key order.
fn render_ranges(v: &Value) -> String {
    let mut out = format!(
        "range table version {}, next id {}",
        n(v, "version"),
        n(v, "nextRangeId")
    );
    let Some(ranges) = v.get("ranges").and_then(Value::as_array) else {
        out.push_str("\n  (the server returned no range table: is it older than step 2.5?)");
        return out;
    };
    out.push_str(&format!(
        "\n  {:<6} {:<33} {:<4} {:<28} leader",
        "range", "key span", "gen", "intent"
    ));
    for r in ranges {
        let intent = match r.get("intent") {
            Some(i) if s(i, "kind") == "splitting" => {
                format!("split@{}→{},{}", s(i, "at"), n(i, "left"), n(i, "right"))
            }
            Some(i) if s(i, "kind") == "merging" => {
                format!("merge+{}→{}", n(i, "with"), n(i, "into"))
            }
            _ => "-".into(),
        };
        let leader = match r.get("leader").and_then(Value::as_str) {
            Some(l) => format!("{l} @ {} (term {})", s(r, "address"), n(r, "term")),
            None => "(no leader yet)".into(),
        };
        out.push_str(&format!(
            "\n  {:<6} {}-{} {:<4} {:<28} {leader}",
            n(r, "range"),
            s(r, "start"),
            s(r, "end"),
            n(r, "gen"),
            intent
        ));
    }
    out
}

fn scope_prefix(scope: Option<&str>) -> String {
    match scope {
        Some(sc) => format!("/scope/{sc}"),
        None => String::new(),
    }
}

fn parse_target(spec: &str) -> Result<(String, String)> {
    let Some((svc, h)) = spec.split_once('/') else {
        return Err(CliError(format!(
            "--target must be Service/handler (got {spec:?})"
        )));
    };
    if svc.is_empty() || h.is_empty() || h.contains('/') {
        return Err(CliError(format!(
            "--target must be Service/handler (got {spec:?})"
        )));
    }
    Ok((svc.to_string(), h.to_string()))
}

fn parse_on_failure_target(spec: &str) -> Result<(String, String, Option<String>)> {
    let Some((svc, rest)) = spec.split_once('/') else {
        return Err(CliError(format!(
            "--on-failure must be Service/handler or Service/handler:key (got {spec:?})"
        )));
    };
    let (h, key) = match rest.split_once(':') {
        Some((h, k)) => (h, Some(k)),
        None => (rest, None),
    };
    if svc.is_empty() || h.is_empty() || h.contains('/') || matches!(key, Some(k) if k.is_empty()) {
        return Err(CliError(format!(
            "--on-failure must be Service/handler or Service/handler:key (got {spec:?})"
        )));
    }
    Ok((svc.to_string(), h.to_string(), key.map(String::from)))
}

fn parse_u64_flag(val: Option<String>, flag: &str) -> Result<Option<u64>> {
    val.map(|raw| {
        raw.parse::<u64>()
            .map_err(|_| CliError(format!("invalid {flag}: {raw}")))
    })
    .transpose()
}

fn parse_u32_flag(val: Option<String>, flag: &str) -> Result<Option<u32>> {
    val.map(|raw| {
        raw.parse::<u32>()
            .map_err(|_| CliError(format!("invalid {flag}: {raw}")))
    })
    .transpose()
}

fn take_repeated_flag(args: &mut Vec<String>, flag: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    while let Some(v) = take_flag(args, flag)? {
        out.push(v);
    }
    Ok(out)
}

fn parse_header_kv(raw: &str) -> Result<(String, String)> {
    let Some((k, v)) = raw.split_once('=') else {
        return Err(CliError(format!(
            "--header must be key=value (got {raw:?})"
        )));
    };
    if k.is_empty() {
        return Err(CliError(format!(
            "--header name cannot be empty (got {raw:?})"
        )));
    }
    Ok((k.to_string(), v.to_string()))
}

fn read_text_or_stdin(path: &str) -> Result<String> {
    if path == "-" {
        use std::io::Read;
        let mut buf = String::new();
        std::io::stdin().read_to_string(&mut buf)?;
        Ok(buf)
    } else {
        Ok(std::fs::read_to_string(path)?)
    }
}

fn parse_ndjson_bodies(raw: &str) -> Result<Vec<Value>> {
    let mut items = Vec::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let v: Value = serde_json::from_str(trimmed)
            .map_err(|e| CliError(format!("invalid JSON on line {}: {e}", idx + 1)))?;
        items.push(v);
    }
    if items.is_empty() {
        return Err(CliError("input contains no JSON messages".into()));
    }
    Ok(items)
}

fn render_queue_row(q: &Value) -> String {
    let name = s(q, "name");
    let scope = q
        .get("scope")
        .and_then(Value::as_str)
        .map(|sc| format!(" [{sc}]"))
        .unwrap_or_default();
    let target = q.get("target");
    let svc = target.map(|t| s(t, "service")).unwrap_or("-");
    let handler = target.map(|t| s(t, "handler")).unwrap_or("-");
    let key = target
        .and_then(|t| t.get("key"))
        .and_then(Value::as_str)
        .map(|k| format!("/{k}"))
        .unwrap_or_default();
    let rate = n(q, "ratePerSec");
    let batch = n(q, "batchSize").max(1);
    let max_if = n(q, "maxInFlight");
    let dlq = q
        .get("deadLetterQueue")
        .and_then(Value::as_str)
        .map(|d| format!("  dlq={d}"))
        .unwrap_or_default();
    let on_fail = q
        .get("onFailure")
        .map(|f| {
            let fs = s(f, "service");
            let fh = s(f, "handler");
            let fk = f
                .get("key")
                .and_then(Value::as_str)
                .map(|k| format!(":{k}"))
                .unwrap_or_default();
            format!("  on_failure={fs}/{fh}{fk}")
        })
        .unwrap_or_default();
    let deb_ms = n(q, "debounceMs");
    let deb = if deb_ms > 0 {
        let pend = n(q, "pendingDebounceKeys");
        format!("  debounce={deb_ms}ms(pending={pend})")
    } else {
        String::new()
    };
    let singleton = q
        .get("singletonMode")
        .and_then(Value::as_str)
        .map(|m| format!("  singleton={m}"))
        .unwrap_or_default();
    let state = if q.get("deleting").and_then(Value::as_bool) == Some(true) {
        "  [deleting]"
    } else if let Some(err) = q.get("lastError").and_then(Value::as_str) {
        return format!(
            "{name}{scope}  {svc}/{handler}{key}  rate={rate}/s batch={batch}  backlog={} ({} B)  in_flight={}{}{dlq}{on_fail}{deb}{singleton}  [ERROR: {err}]",
            n(q, "backlog"),
            n(q, "backlogBytes"),
            n(q, "inFlight"),
            if max_if > 0 { format!("/{max_if}") } else { String::new() },
        );
    } else if q.get("paused").and_then(Value::as_bool) == Some(true) {
        "  [paused]"
    } else {
        ""
    };
    format!(
        "{name}{scope}  {svc}/{handler}{key}  rate={rate}/s batch={batch}  backlog={} ({} B)  in_flight={}{}{dlq}{on_fail}{deb}{singleton}{state}",
        n(q, "backlog"),
        n(q, "backlogBytes"),
        n(q, "inFlight"),
        if max_if > 0 { format!("/{max_if}") } else { String::new() },
    )
}

fn render_debounce_row(e: &Value) -> String {
    let key = s(e, "key");
    let count = n(e, "coalescedCount");
    let due = n(e, "dueMs");
    let first = n(e, "firstSeenMs");
    let bytes = n(e, "encodedBytes");
    format!("{key}  coalesced={count}  due_ms={due}  first_seen_ms={first}  bytes={bytes}")
}

fn render_debounce_list(v: &Value) -> String {
    let rows = v
        .get("entries")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if rows.is_empty() {
        return "(no pending debounce keys)".into();
    }
    let mut lines: Vec<String> = rows.iter().map(render_debounce_row).collect();
    if let Some(cur) = v.get("nextCursor").and_then(Value::as_str) {
        lines.push(format!("next_cursor={cur}"));
    }
    lines.join("\n")
}

fn encode_path_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn render_queues(v: &Value) -> String {
    let rows = v
        .get("queues")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if rows.is_empty() {
        return "(no durable queues)".into();
    }
    let mut lines: Vec<String> = rows.iter().map(render_queue_row).collect();
    if v.get("partial").and_then(Value::as_bool) == Some(true) {
        lines.push("(partial: some ranges could not be reached)".into());
    }
    lines.join("\n")
}

fn render_schedule_row(sc: &Value) -> String {
    let name = s(sc, "name");
    let scope = sc
        .get("scope")
        .and_then(Value::as_str)
        .map(|x| format!(" [{x}]"))
        .unwrap_or_default();
    let target = sc.get("target");
    let svc = target.map(|t| s(t, "service")).unwrap_or("-");
    let handler = target.map(|t| s(t, "handler")).unwrap_or("-");
    let key = target
        .and_then(|t| t.get("key"))
        .and_then(Value::as_str)
        .map(|k| format!("/{k}"))
        .unwrap_or_default();
    let timing = if let Some(cron) = sc.get("cron").and_then(Value::as_str) {
        let tz = sc.get("timeZone").and_then(Value::as_str).unwrap_or("UTC");
        format!("cron={cron:?} ({tz})")
    } else {
        format!("every={}ms", n(sc, "everyMs"))
    };
    let paused = if sc.get("paused").and_then(Value::as_bool) == Some(true) {
        "  [paused]"
    } else {
        ""
    };
    format!(
        "{name}{scope}  {svc}/{handler}{key}  {timing}  fired={} missed={} skipped={}{paused}",
        n(sc, "fired"),
        n(sc, "missed"),
        n(sc, "skipped"),
    )
}

fn render_schedules(v: &Value) -> String {
    let rows = v
        .get("schedules")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if rows.is_empty() {
        return "(no schedules)".into();
    }
    let mut lines: Vec<String> = rows.iter().map(render_schedule_row).collect();
    if v.get("partial").and_then(Value::as_bool) == Some(true) {
        lines.push("(partial: some ranges could not be reached)".into());
    }
    lines.join("\n")
}

// ─────────────────────────────────────────────────────────── commands

/// Takes `--flag value` or `--flag=value` out of `args`, returning the value if present.
fn take_flag(args: &mut Vec<String>, flag: &str) -> Result<Option<String>> {
    if let Some(i) = args.iter().position(|a| {
        a == flag
            || a.strip_prefix(flag)
                .is_some_and(|rest| rest.starts_with('='))
    }) {
        if args[i] == flag {
            if i + 1 >= args.len() {
                return Err(CliError(format!("{flag} needs a value")));
            }
            let v = args.remove(i + 1);
            args.remove(i);
            return Ok(Some(v));
        }
        let arg = args.remove(i);
        let (_, val) = arg.split_once('=').expect("checked '=' above");
        return Ok(Some(val.to_string()));
    }
    Ok(None)
}

/// Resolves an optional subcommand for list-defaulting commands (`queues`, `schedules`).
/// When the first argument is absent or starts with `-` (e.g. `cairn queues --scope llm`),
/// defaults to `"ls"` without consuming the flag.
fn resolve_list_subcommand(args: &mut Vec<String>) -> String {
    match args.first().map(String::as_str) {
        None => "ls".into(),
        Some(s) if s.starts_with('-') => "ls".into(),
        Some(_) => args.remove(0),
    }
}

/// Parses a strict JSON flag (rejects malformed JSON instead of silently stringifying it).
fn parse_strict_json(raw: &str, flag: &str) -> Result<Value> {
    serde_json::from_str(raw).map_err(|e| CliError(format!("invalid JSON for {flag}: {e}")))
}

/// Reject any remaining unrecognized flag or unexpected positional argument.
fn reject_remaining(args: &[String]) -> Result<()> {
    if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
        return Err(CliError(format!("unknown flag: {flag}")));
    }
    if let Some(extra) = args.first() {
        return Err(CliError(format!("unexpected argument: {extra}")));
    }
    Ok(())
}

/// Take exactly one required positional name, rejecting unknown flags and extra arguments.
fn take_single_name(args: &mut Vec<String>) -> Result<String> {
    if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
        return Err(CliError(format!("unknown flag: {flag}")));
    }
    if args.is_empty() {
        usage();
    }
    if args.len() > 1 {
        return Err(CliError(format!("unexpected argument: {}", args[1])));
    }
    Ok(args.remove(0))
}

/// `--value` takes JSON. If it does not parse, it is taken as a **string** — someone
/// typing `--value approved` almost always wants a string, and making them type
/// `'"approved"'` just to get past the shell makes them pay for our implementation detail.
fn parse_json_flag(raw: &str) -> Result<Value> {
    Ok(serde_json::from_str(raw).unwrap_or_else(|_| Value::from(raw)))
}

fn take_switch(args: &mut Vec<String>, flag: &str) -> bool {
    if let Some(i) = args.iter().position(|a| a == flag) {
        args.remove(i);
        return true;
    }
    false
}

/// Parse flags for `cairn dev`.
fn parse_dev_options(args: &mut Vec<String>) -> Result<cairn_server::dev::DevOptions> {
    use cairn_server::dev::{DevOptions, DevStore, MIN_DEV_POLL_MS};

    let mut opts = DevOptions::default();
    if let Some(host) = take_flag(args, "--host")? {
        if host.trim().is_empty() {
            return Err(CliError("--host cannot be empty".into()));
        }
        opts.host = host;
    }
    if let Some(port_s) = take_flag(args, "--port")? {
        opts.port = port_s
            .parse::<u16>()
            .map_err(|_| CliError(format!("invalid --port {port_s:?}: expected 0..=65535")))?;
    }
    let data_dir = take_flag(args, "--data-dir")?;
    let ephemeral = take_switch(args, "--ephemeral");
    if data_dir.is_some() && ephemeral {
        return Err(CliError(
            "--data-dir and --ephemeral cannot be used together".into(),
        ));
    }
    if ephemeral {
        opts.store = DevStore::Ephemeral;
    } else if let Some(dir) = data_dir {
        if dir.trim().is_empty() {
            return Err(CliError("--data-dir cannot be empty".into()));
        }
        opts.store = DevStore::DataDir(std::path::PathBuf::from(dir));
    }
    while let Some(sdk) = take_flag(args, "--sdk")? {
        let trimmed = sdk.trim();
        if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
            return Err(CliError(format!(
                "invalid --sdk URL {sdk:?}: must start with http:// or https://"
            )));
        }
        opts.sdk_urls.push(trimmed.to_string());
    }
    if let Some(poll_s) = take_flag(args, "--poll-ms")? {
        let ms = poll_s
            .parse::<u64>()
            .map_err(|_| CliError(format!("invalid --poll-ms {poll_s:?}: expected integer")))?;
        if ms < MIN_DEV_POLL_MS {
            return Err(CliError(format!(
                "--poll-ms must be at least {MIN_DEV_POLL_MS}"
            )));
        }
        opts.poll_interval = std::time::Duration::from_millis(ms);
    }
    reject_remaining(args)?;
    Ok(opts)
}

async fn run() -> Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("--version" | "-V")) {
        println!("{}", cairn_server::version_line("cairn"));
        return Ok(());
    }
    let server = match take_flag(&mut args, "--server")? {
        Some(u) => u,
        None => std::env::var("CAIRNFLOW_SERVER").unwrap_or_else(|_| DEFAULT_SERVER.into()),
    };
    let json = take_switch(&mut args, "--json");
    let no_follow_leader = take_switch(&mut args, "--no-follow-leader");
    let token = match take_flag(&mut args, "--token")? {
        Some(t) => Some(t),
        None => std::env::var("CAIRNFLOW_TOKEN")
            .ok()
            .filter(|t| !t.is_empty()),
    };
    let cli = Cli {
        server: server.trim_end_matches('/').to_string(),
        json,
        follow_leader: !no_follow_leader,
        client: reqwest::Client::new(),
        token,
    };

    if args.is_empty() {
        usage();
    }
    let cmd = args.remove(0);
    match cmd.as_str() {
        "dev" => {
            let opts = parse_dev_options(&mut args)?;
            cairn_server::dev::run_dev(opts).await.map_err(CliError)
        }
        "register" => {
            let uri = args.first().cloned().unwrap_or_else(|| usage());
            let body = serde_json::to_vec(&serde_json::json!({ "uri": uri }))?;
            let (st, text) = cli.post_json("/deployments", body).await?;
            emit(&cli, st, &text, |v| {
                format!(
                    "registered {} ({})\nservices: {}",
                    s(v, "endpoint"),
                    s(v, "id"),
                    v.get("services")
                        .and_then(Value::as_array)
                        .map(|a| a
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(", "))
                        .unwrap_or_default()
                )
            })
        }
        "deployments" if args.first().map(String::as_str) == Some("rm") => {
            let id = args.get(1).cloned().unwrap_or_else(|| usage());
            let (st, text) = cli.delete(&format!("/deployments/{id}")).await?;
            emit(&cli, st, &text, |_| format!("removed {id}"))
        }
        "deployments" => {
            let (st, text) = cli.get("/deployments").await?;
            emit(&cli, st, &text, render_deployments)
        }
        "workers" => {
            let all_nodes = take_switch(&mut args, "--all-nodes");
            let pool = take_flag(&mut args, "--pool")?;
            reject_remaining(&args)?;
            let path = if all_nodes {
                "/workers?scope=cluster"
            } else {
                "/workers"
            };
            let (st, text) = cli.get(path).await?;
            let text = filter_workers_json(&text, pool.as_deref());
            emit(&cli, st, &text, |v| render_workers(v, pool.as_deref()))
        }
        "revision" => {
            if args.len() < 2 {
                usage();
            }
            let (service, id) = (args[0].clone(), args[1].clone());
            let expect = match args.get(2).map(String::as_str) {
                Some("--expect") => Some(args.get(3).cloned().unwrap_or_else(|| usage())),
                Some(_) => usage(),
                None => None,
            };
            let body =
                serde_json::to_vec(&serde_json::json!({ "deployment": id, "expect": expect }))?;
            let (st, text) = cli
                .put_json(&format!("/services/{service}/revision"), body)
                .await?;
            emit(&cli, st, &text, |_| format!("{service} → {id}"))
        }
        "services" => {
            let (st, text) = cli.get("/services").await?;
            emit(&cli, st, &text, render_services)
        }
        "invoke" => {
            if args.len() < 2 {
                usage();
            }
            let mut rest = args.split_off(2);
            let (service, handler) = (args[0].clone(), args[1].clone());
            let key = take_flag(&mut rest, "--key")?;
            let input = match take_flag(&mut rest, "--input")? {
                Some(v) if v == "-" => {
                    use std::io::Read;
                    let mut buf = Vec::new();
                    std::io::stdin().read_to_end(&mut buf)?;
                    buf
                }
                Some(v) => v.into_bytes(),
                None => Vec::new(),
            };
            let scope = take_flag(&mut rest, "--scope")?;
            let limit_key = take_flag(&mut rest, "--limit-key")?;
            let send = take_switch(&mut rest, "--send");
            reject_remaining(&rest)?;
            // Caught here instead of letting the ingress return `400`: the person typing
            // the command has the screen in front of them, and a round trip to learn they
            // forgot `--scope` is a wasted round trip.
            if limit_key.is_some() && scope.is_none() {
                return Err(CliError(
                    "--limit-key needs --scope: without a scope there is no \
                     counter to limit"
                        .into(),
                ));
            }
            let base = invoke_path(scope.as_deref(), &service, &handler, send);
            let mut qs = Vec::new();
            if let Some(k) = &key {
                qs.push(format!("key={}", encode_path_segment(k)));
            }
            if let Some(l) = &limit_key {
                qs.push(format!("limit-key={}", encode_path_segment(l)));
            }
            let path = if qs.is_empty() {
                base
            } else {
                format!("{base}?{}", qs.join("&"))
            };
            let (st, text) = cli.post(&path, input).await?;
            emit(&cli, st, &text, render_invoke)
        }
        "status" => {
            let id = args.first().cloned().unwrap_or_else(|| usage());
            let (st, text) = cli.get(&format!("/invocations/{id}")).await?;
            emit(&cli, st, &text, render_status)
        }
        "journal" => {
            let id = args.first().cloned().unwrap_or_else(|| usage());
            let (st, text) = cli.get(&format!("/invocations/{id}/journal")).await?;
            emit(&cli, st, &text, render_journal)
        }
        "sql" => {
            if args.is_empty() {
                usage();
            }
            let body = serde_json::json!({ "sql": args.join(" ") });
            let (st, text) = cli
                .post_json("/query", body.to_string().into_bytes())
                .await?;
            emit(&cli, st, &text, render_sql)
        }
        "invocations" => {
            // Keyset paging: any one of these flags means taking the query layer path.
            let cursor = take_flag(&mut args, "--cursor")?;
            let tag = take_flag(&mut args, "--tag")?;
            let class = take_flag(&mut args, "--class")?;
            let service = take_flag(&mut args, "--service")?;
            let root = take_switch(&mut args, "--root");
            if cursor.is_some() || tag.is_some() || class.is_some() || service.is_some() || root {
                let enc = |v: &str| {
                    v.bytes()
                        .map(|b| match b {
                            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                                (b as char).to_string()
                            }
                            _ => format!("%{b:02X}"),
                        })
                        .collect::<String>()
                };
                let mut qs = vec![format!("cursor={}", enc(cursor.as_deref().unwrap_or("")))];
                for (k, v) in [("tag", &tag), ("class", &class), ("service", &service)] {
                    if let Some(v) = v {
                        qs.push(format!("{k}={}", enc(v)));
                    }
                }
                if let Some(v) = take_flag(&mut args, "--limit")? {
                    qs.push(format!("limit={}", enc(&v)));
                }
                if root {
                    qs.push("root=true".into());
                }
                let (st, text) = cli.get(&format!("/invocations?{}", qs.join("&"))).await?;
                return emit(&cli, st, &text, render_page);
            }
            let status = take_flag(&mut args, "--status")?;
            let limit = take_flag(&mut args, "--limit")?;
            let all_nodes = take_switch(&mut args, "--all-nodes");
            let mut qs = Vec::new();
            if let Some(v) = &status {
                qs.push(format!("status={v}"));
            }
            if let Some(v) = &limit {
                qs.push(format!("limit={v}"));
            }
            // `--all-nodes`: the node asked fans out itself through the internal port,
            // and tells the truth when a node is missing (`partial`).
            if all_nodes {
                qs.push("scope=cluster".into());
            }
            let path = if qs.is_empty() {
                "/invocations".to_string()
            } else {
                format!("/invocations?{}", qs.join("&"))
            };
            let (st, text) = cli.get(&path).await?;
            emit(&cli, st, &text, render_invocations)
        }
        "stats" => {
            let window = take_flag(&mut args, "--window")?;
            let tenant = take_flag(&mut args, "--tenant")?;
            let mut qs = Vec::new();
            if let Some(w) = window {
                qs.push(format!("window={w}"));
            }
            if let Some(t) = tenant {
                qs.push(format!("tenant={t}"));
            }
            if take_switch(&mut args, "--all-nodes") {
                qs.push("scope=cluster".into());
            }
            let path = if qs.is_empty() {
                "/stats/handlers".to_string()
            } else {
                format!("/stats/handlers?{}", qs.join("&"))
            };
            let (st, text) = cli.get(&path).await?;
            emit(&cli, st, &text, render_stats)
        }
        "capture" => match args.first().map(String::as_str) {
            Some("ls") => {
                args.remove(0);
                let path = match take_flag(&mut args, "--tenant")? {
                    Some(t) => format!("/admin/capture?tenant={t}"),
                    None => "/admin/capture".into(),
                };
                let (st, text) = cli.get(&path).await?;
                emit(&cli, st, &text, render_captures)
            }
            Some("get") => {
                args.remove(0);
                let out = take_flag(&mut args, "--out")?;
                let (Some(tenant), Some(id)) = (args.first().cloned(), args.get(1).cloned()) else {
                    usage()
                };
                let url = format!("{}/admin/capture/{tenant}/{id}", cli.server);
                let resp = cli.authed(cli.client.get(&url)).send().await?;
                let st = resp.status();
                let bytes = resp.bytes().await?;
                if !st.is_success() {
                    return emit(&cli, st, &String::from_utf8_lossy(&bytes), |_| {
                        String::new()
                    });
                }
                let file = out.unwrap_or_else(|| format!("{id}.bundle"));
                std::fs::write(&file, &bytes)?;
                println!("wrote {file} ({} bytes)", bytes.len());
                Ok(())
            }
            Some(_) => {
                let tenant = take_flag(&mut args, "--tenant")?;
                let deployment = take_flag(&mut args, "--deployment")?;
                let count = take_flag(&mut args, "--count")?
                    .map(|c| c.parse::<u32>())
                    .transpose()
                    .map_err(|_| CliError("--count is not a number".into()))?;
                let ttl = take_flag(&mut args, "--ttl")?
                    .map(|c| c.parse::<u64>())
                    .transpose()
                    .map_err(|_| CliError("--ttl is not a number (seconds)".into()))?;
                let (Some(service), Some(handler)) = (args.first().cloned(), args.get(1).cloned())
                else {
                    usage()
                };
                let mut body = serde_json::json!({ "service": service, "handler": handler });
                if let Some(t) = tenant {
                    body["tenant"] = t.into();
                }
                if let Some(d) = deployment {
                    body["deployment"] = d.into();
                }
                if let Some(c) = count {
                    body["count"] = c.into();
                }
                if let Some(t) = ttl {
                    body["ttl"] = t.into();
                }
                let (st, text) = cli
                    .post_json("/admin/capture", serde_json::to_vec(&body)?)
                    .await?;
                emit(&cli, st, &text, |v| {
                    format!(
                        "capture set {}  {}/{}  remaining {}  expires {}",
                        s(v, "id"),
                        s(v, "service"),
                        s(v, "handler"),
                        n(v, "remaining"),
                        n(v, "expiresMs")
                    )
                })
            }
            None => usage(),
        },
        "replay" => {
            // No cluster needed: the bundle carries the journal + deployment.
            let file = take_flag(&mut args, "--bundle")?.unwrap_or_else(|| usage());
            let endpoint = take_flag(&mut args, "--endpoint")?;
            let raw = std::fs::read(&file)?;
            let bundle = cairn_server::capture::Bundle::decode(&raw).map_err(CliError)?;
            // The CLI runs on the operator's machine, calling their own SDK: a tenant client
            // without a policy (no redirects, no proxy env).
            let sdk = cairn_server::egress::TenantHttp::h1(Default::default());
            let report = cairn_server::replay::replay_bundle(&sdk, &bundle, endpoint.as_deref())
                .await
                .map_err(|e| CliError(e.to_string()))?;
            let v = serde_json::to_value(&report)?;
            if cli.json {
                println!("{v}");
            } else {
                println!(
                    "bundle {file}: invocation {} on {} ({}), status when captured {}",
                    report.id,
                    bundle.meta.deployment.id,
                    endpoint
                        .as_deref()
                        .unwrap_or(&bundle.meta.deployment.endpoint),
                    bundle.meta.status
                );
                println!("{}", render_replay(&v));
            }
            if !report.matches {
                std::process::exit(3);
            }
            Ok(())
        }
        "cancel" => {
            let id = args.first().cloned().unwrap_or_else(|| usage());
            let (st, text) = cli
                .post(&format!("/invocations/{id}/cancel"), Vec::new())
                .await?;
            emit(&cli, st, &text, render_cancel)
        }
        "purge" => {
            let id = args.first().cloned().unwrap_or_else(|| usage());
            let (st, text) = cli
                .post(&format!("/invocations/{id}/purge"), Vec::new())
                .await?;
            emit(&cli, st, &text, |v| {
                format!(
                    "purged  {}",
                    v.get("id").and_then(Value::as_str).unwrap_or("?")
                )
            })
        }
        "resume" => {
            let id = args.first().cloned().unwrap_or_else(|| usage());
            let (st, text) = cli
                .post(&format!("/invocations/{id}/resume"), Vec::new())
                .await?;
            emit(&cli, st, &text, |v| {
                format!(
                    "resumed  {}  → {}",
                    v.get("id").and_then(Value::as_str).unwrap_or("?"),
                    v.get("status").and_then(Value::as_str).unwrap_or("?")
                )
            })
        }
        // The four commands below are the door for **external systems**: approval forms,
        // webhooks, callbacks. Before them, waking a waiting workflow had to go round
        // through a `SHARED` handler written just for that.
        "signal" => {
            let value = take_flag(&mut args, "--value")?;
            let id = args.first().cloned().unwrap_or_else(|| usage());
            let name = args.get(1).cloned().unwrap_or_else(|| usage());
            let signal = match name.parse::<u32>() {
                Ok(n) => Value::from(n),
                Err(_) => Value::from(name),
            };
            let mut body = serde_json::Map::new();
            body.insert("signal".into(), signal);
            if let Some(v) = value {
                body.insert("value".into(), parse_json_flag(&v)?);
            }
            let (st, text) = cli
                .post_json(
                    &format!("/invocations/{id}/signal"),
                    serde_json::to_vec(&Value::Object(body)).expect("a JSON map always encodes"),
                )
                .await?;
            emit(&cli, st, &text, |v| {
                format!(
                    "sent  {}  → {}",
                    v.get("id").and_then(Value::as_str).unwrap_or("?"),
                    v.get("status").and_then(Value::as_str).unwrap_or("?")
                )
            })
        }
        "resolve" | "reject" => {
            let raw_value = take_flag(&mut args, "--value")?;
            let svc = args.first().cloned().unwrap_or_else(|| usage());
            let key = args.get(1).cloned().unwrap_or_else(|| usage());
            let name = args.get(2).cloned().unwrap_or_else(|| usage());
            let (path, body) = if cmd == "resolve" {
                let v = match raw_value {
                    Some(v) => parse_json_flag(&v)?,
                    None => Value::Null,
                };
                (format!("/promises/{svc}/{key}/{name}/resolve"), v)
            } else {
                let msg = args.get(3).cloned().unwrap_or_else(|| usage());
                let mut m = serde_json::Map::new();
                m.insert("message".into(), Value::from(msg));
                (
                    format!("/promises/{svc}/{key}/{name}/reject"),
                    Value::Object(m),
                )
            };
            let (st, text) = cli
                .post_json(
                    &path,
                    serde_json::to_vec(&body).expect("JSON always encodes"),
                )
                .await?;
            emit(&cli, st, &text, |v| {
                if v.get("completed").and_then(Value::as_bool) == Some(true) {
                    format!(
                        "completed, woke {} waiters",
                        v.get("woken").and_then(Value::as_u64).unwrap_or(0)
                    )
                } else {
                    "the promise already had a result: nothing changed".into()
                }
            })
        }
        "promise" => {
            let svc = args.first().cloned().unwrap_or_else(|| usage());
            let key = args.get(1).cloned().unwrap_or_else(|| usage());
            let name = args.get(2).cloned().unwrap_or_else(|| usage());
            let (st, text) = cli.get(&format!("/promises/{svc}/{key}/{name}")).await?;
            emit(&cli, st, &text, |v| {
                if v.get("completed").and_then(Value::as_bool) != Some(true) {
                    return "no result yet".into();
                }
                match (
                    v.get("value").and_then(Value::as_str),
                    v.get("failure").and_then(Value::as_str),
                ) {
                    (Some(x), _) => format!("resolved  {x}"),
                    (_, Some(f)) => format!("rejected  {f}"),
                    _ => "has a result".into(),
                }
            })
        }
        // Takes `(svc, key)` rather than `<id>`: the run id is deterministic from that
        // pair, so operators can look it up by what they *know* — nobody still holds the
        // id of a workflow that has been waiting for three days.
        "workflow" => {
            let svc = args.first().cloned().unwrap_or_else(|| usage());
            let key = args.get(1).cloned().unwrap_or_else(|| usage());
            let mut rest: Vec<String> = args[2..].to_vec();
            let scope = take_flag(&mut rest, "--scope")?;
            let attach = take_switch(&mut rest, "--attach");
            let base = match &scope {
                Some(s) => format!("/scope/{s}/workflow/{svc}/{key}"),
                None => format!("/workflow/{svc}/{key}"),
            };
            let (st, text) = if attach {
                cli.post(&format!("{base}/attach"), Vec::new()).await?
            } else {
                cli.get(&format!("{base}/output")).await?
            };
            emit(&cli, st, &text, render_status)
        }
        "rules" => {
            let sub = args.first().cloned().unwrap_or_else(|| "list".into());
            match sub.as_str() {
                "list" => {
                    let (st, text) = cli.get("/rules").await?;
                    emit(&cli, st, &text, render_rules)
                }
                "set" => {
                    if args.len() < 2 {
                        usage();
                    }
                    let pattern = args[1].clone();
                    let mut rest = args.split_off(2);
                    let concurrency = take_flag(&mut rest, "--concurrency")?;
                    let description = take_flag(&mut rest, "--description")?;
                    let disabled = take_switch(&mut rest, "--disabled");
                    let enabled = take_switch(&mut rest, "--enabled");
                    let mut body = serde_json::json!({ "pattern": pattern });
                    if let Some(c) = concurrency {
                        body["concurrency"] = match c.as_str() {
                            "unlimited" => Value::String("unlimited".into()),
                            n => Value::Number(
                                n.parse::<u64>()
                                    .map_err(|_| {
                                        CliError(
                                            "--concurrency must be a number or `unlimited`".into(),
                                        )
                                    })?
                                    .into(),
                            ),
                        };
                    }
                    if let Some(d) = description {
                        body["description"] = Value::String(d);
                    }
                    if disabled {
                        body["disabled"] = Value::Bool(true);
                    } else if enabled {
                        body["disabled"] = Value::Bool(false);
                    }
                    let (st, text) = cli.post_json("/rules", serde_json::to_vec(&body)?).await?;
                    emit(&cli, st, &text, render_rules)
                }
                "rm" => {
                    let pattern = args.get(1).cloned().unwrap_or_else(|| usage());
                    // `*` and `/` in the pattern must survive the URL path.
                    let enc = pattern.replace('*', "%2A").replace('/', "%2F");
                    let (st, text) = cli.delete(&format!("/rules/{enc}")).await?;
                    emit(&cli, st, &text, render_rules)
                }
                _ => usage(),
            }
        }
        "limits" => {
            let (st, text) = cli.get("/limits").await?;
            emit(&cli, st, &text, render_limits)
        }
        "vqueues" => {
            let (st, text) = cli.get("/vqueues").await?;
            emit(&cli, st, &text, render_vqueues)
        }
        "scheduler" => {
            let (st, text) = cli.get("/scheduler").await?;
            emit(&cli, st, &text, render_scheduler)
        }
        "queues" | "queue" => {
            let sub = resolve_list_subcommand(&mut args);
            match sub.as_str() {
                "ls" | "list" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    reject_remaining(&args)?;
                    let path = format!("{}/queues", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.get(&path).await?;
                    emit(&cli, st, &text, render_queues)
                }
                "get" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/queues/{name}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.get(&path).await?;
                    emit(&cli, st, &text, render_queue_row)
                }
                "put" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let target_spec = take_flag(&mut args, "--target")?.unwrap_or_else(|| usage());
                    let (service, handler) = parse_target(&target_spec)?;
                    let key = take_flag(&mut args, "--key")?;
                    let limit_key = take_flag(&mut args, "--limit-key")?;
                    let rate = parse_u32_flag(take_flag(&mut args, "--rate")?, "--rate")?;
                    let burst = parse_u32_flag(take_flag(&mut args, "--burst")?, "--burst")?;
                    let rate_unit = take_flag(&mut args, "--rate-unit")?;
                    let batch = parse_u32_flag(take_flag(&mut args, "--batch")?, "--batch")?;
                    let window = parse_u64_flag(take_flag(&mut args, "--window")?, "--window")?;
                    let max_in_flight = parse_u32_flag(
                        take_flag(&mut args, "--max-in-flight")?,
                        "--max-in-flight",
                    )?;
                    let max_backlog_bytes = parse_u64_flag(
                        take_flag(&mut args, "--max-backlog-bytes")?,
                        "--max-backlog-bytes",
                    )?;
                    let dlq = take_flag(&mut args, "--dlq")?;
                    let on_failure = take_flag(&mut args, "--on-failure")?
                        .map(|raw| parse_on_failure_target(&raw))
                        .transpose()?;
                    let debounce_ms =
                        parse_u64_flag(take_flag(&mut args, "--debounce-ms")?, "--debounce-ms")?;
                    let debounce_max_wait_ms = parse_u64_flag(
                        take_flag(&mut args, "--debounce-max-wait-ms")?,
                        "--debounce-max-wait-ms",
                    )?;
                    let singleton = take_flag(&mut args, "--singleton")?;
                    let paused = take_switch(&mut args, "--paused");
                    let name = take_single_name(&mut args)?;

                    let mut target = serde_json::json!({ "service": service, "handler": handler });
                    if let Some(k) = key {
                        target["key"] = Value::String(k);
                    }
                    let mut body = serde_json::json!({ "target": target });
                    if let Some(lk) = limit_key {
                        body["limitKey"] = Value::String(lk);
                    }
                    if let Some(r) = rate {
                        body["ratePerSec"] = r.into();
                    }
                    if let Some(b) = burst {
                        body["burst"] = b.into();
                    }
                    if let Some(ru) = rate_unit {
                        body["rateUnit"] = Value::String(ru);
                    }
                    if let Some(bs) = batch {
                        body["batchSize"] = bs.into();
                    }
                    if let Some(w) = window {
                        body["batchWindowMs"] = w.into();
                    }
                    if let Some(mif) = max_in_flight {
                        body["maxInFlight"] = mif.into();
                    }
                    if let Some(mbb) = max_backlog_bytes {
                        body["maxBacklogBytes"] = mbb.into();
                    }
                    if let Some(d) = dlq {
                        body["deadLetterQueue"] = Value::String(d);
                    }
                    if let Some((fs, fh, fk)) = on_failure {
                        let mut cb = serde_json::json!({ "service": fs, "handler": fh });
                        if let Some(k) = fk {
                            cb["key"] = Value::String(k);
                        }
                        body["onFailure"] = cb;
                    }
                    if let Some(dms) = debounce_ms {
                        body["debounceMs"] = dms.into();
                    }
                    if let Some(dmw) = debounce_max_wait_ms {
                        body["debounceMaxWaitMs"] = dmw.into();
                    }
                    if let Some(sm) = singleton {
                        body["singletonMode"] = Value::String(sm);
                    }
                    if paused {
                        body["paused"] = Value::Bool(true);
                    }
                    let path = format!("{}/queues/{name}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.put_json(&path, serde_json::to_vec(&body)?).await?;
                    emit(&cli, st, &text, render_queue_row)
                }
                "enqueue" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let data = take_flag(&mut args, "--data")?;
                    let file = take_flag(&mut args, "--file")?;
                    let key = take_flag(&mut args, "--key")?;
                    let raw_headers = take_repeated_flag(&mut args, "--header")?;
                    let idemp = take_flag(&mut args, "--idempotency-key")?;
                    let match_seq =
                        parse_u64_flag(take_flag(&mut args, "--match-seq")?, "--match-seq")?;
                    let name = take_single_name(&mut args)?;

                    let mut hdr_map = serde_json::Map::new();
                    for raw in raw_headers {
                        let (k, v) = parse_header_kv(&raw)?;
                        hdr_map.insert(k, Value::String(v));
                    }
                    let bodies: Vec<Value> = match (data, file) {
                        (Some(_), Some(_)) | (None, None) => {
                            return Err(CliError(
                                "specify exactly one of --data JSON|- or --file NDJSON|-".into(),
                            ));
                        }
                        (Some(d), None) => {
                            let raw = if d == "-" {
                                read_text_or_stdin("-")?
                            } else {
                                d
                            };
                            vec![parse_strict_json(&raw, "--data")?]
                        }
                        (None, Some(path)) => {
                            let raw = read_text_or_stdin(&path)?;
                            parse_ndjson_bodies(&raw)?
                        }
                    };
                    let path = format!("{}/queues/{name}/messages", scope_prefix(scope.as_deref()));
                    let total_items = bodies.len();
                    let total_batches = total_items.div_ceil(1000);
                    let mut enqueued_items = 0usize;
                    let mut batch_json_results: Vec<Value> = Vec::new();
                    for (batch_idx, chunk) in bodies.chunks(1000).enumerate() {
                        let messages: Vec<Value> = chunk
                            .iter()
                            .map(|b| {
                                let mut m = serde_json::Map::new();
                                m.insert("body".into(), b.clone());
                                if let Some(k) = &key {
                                    m.insert("key".into(), Value::String(k.clone()));
                                }
                                if !hdr_map.is_empty() {
                                    m.insert("headers".into(), Value::Object(hdr_map.clone()));
                                }
                                Value::Object(m)
                            })
                            .collect();
                        let mut payload = serde_json::json!({ "messages": messages });
                        if batch_idx == 0 {
                            if let Some(seq) = match_seq {
                                payload["matchSeq"] = seq.into();
                            }
                        }
                        let batch_idemp = idemp.as_ref().map(|k| {
                            if total_batches > 1 {
                                format!("{k}-{batch_idx}")
                            } else {
                                k.clone()
                            }
                        });
                        let hdrs: Vec<(&str, &str)> = batch_idemp
                            .as_deref()
                            .map(|k| vec![("idempotency-key", k)])
                            .unwrap_or_default();
                        let send_res = async {
                            let (st, text) = cli
                                .post_json_headers(&path, serde_json::to_vec(&payload)?, &hdrs)
                                .await?;
                            if cli.json && total_batches > 1 {
                                if !st.is_success() {
                                    let msg = serde_json::from_str::<Value>(&text)
                                        .ok()
                                        .and_then(|v| {
                                            v.get("error").and_then(Value::as_str).map(String::from)
                                        })
                                        .unwrap_or(text);
                                    return Err(CliError(format!("{}: {msg}", st.as_u16())));
                                }
                                let v: Value =
                                    serde_json::from_str(&text).unwrap_or(Value::String(text));
                                batch_json_results.push(v);
                                return Ok(());
                            }
                            emit(&cli, st, &text, |v| {
                                let dedup = if v.get("deduplicated").and_then(Value::as_bool)
                                    == Some(true)
                                {
                                    " (deduplicated)"
                                } else {
                                    ""
                                };
                                format!(
                                    "enqueued {name}  seq {}..{}  tail={}{dedup}",
                                    n(v, "startSeq"),
                                    n(v, "endSeq"),
                                    n(v, "tailSeq"),
                                )
                            })
                        }
                        .await;
                        if let Err(err) = send_res {
                            if total_batches > 1 {
                                return Err(CliError(format!(
                                    "batch {}/{total_batches} failed after {enqueued_items}/{total_items} messages enqueued: {}",
                                    batch_idx + 1,
                                    err.0,
                                )));
                            }
                            return Err(err);
                        }
                        enqueued_items += chunk.len();
                    }
                    if cli.json && total_batches > 1 {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&Value::Array(batch_json_results))?
                        );
                    }
                    Ok(())
                }
                "pause" | "resume" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/queues/{name}/{sub}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.post(&path, Vec::new()).await?;
                    emit(&cli, st, &text, render_queue_row)
                }
                "rm" | "delete" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/queues/{name}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.delete(&path).await?;
                    emit(&cli, st, &text, |v| {
                        if v.get("deleting").and_then(Value::as_bool) == Some(true) {
                            format!("deleting queue {name} (reclaiming chunks in background)")
                        } else {
                            format!("deleted queue {name}")
                        }
                    })
                }
                "debounce" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let limit = parse_u32_flag(take_flag(&mut args, "--limit")?, "--limit")?;
                    let cursor = take_flag(&mut args, "--cursor")?;
                    let dsub = match args.first().map(String::as_str) {
                        Some("ls" | "list" | "get" | "flush" | "rm" | "delete") => args.remove(0),
                        Some(_) => "ls".to_string(),
                        None => usage(),
                    };
                    if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
                        return Err(CliError(format!("unknown flag: {flag}")));
                    }
                    let prefix = scope_prefix(scope.as_deref());
                    match dsub.as_str() {
                        "ls" | "list" => {
                            let name = take_single_name(&mut args)?;
                            let mut qs = Vec::new();
                            if let Some(l) = limit {
                                qs.push(format!("limit={l}"));
                            }
                            if let Some(c) = cursor {
                                qs.push(format!("cursor={}", encode_path_segment(&c)));
                            }
                            let qstr = if qs.is_empty() {
                                String::new()
                            } else {
                                format!("?{}", qs.join("&"))
                            };
                            let path = format!("{prefix}/queues/{name}/debounce{qstr}");
                            let (st, text) = cli.get(&path).await?;
                            emit(&cli, st, &text, render_debounce_list)
                        }
                        "get" => {
                            if args.len() != 2 {
                                usage();
                            }
                            let name = args.remove(0);
                            let key = args.remove(0);
                            let path = format!(
                                "{prefix}/queues/{name}/debounce/{}",
                                encode_path_segment(&key)
                            );
                            let (st, text) = cli.get(&path).await?;
                            emit(&cli, st, &text, render_debounce_row)
                        }
                        "flush" => {
                            if args.len() != 2 {
                                usage();
                            }
                            let name = args.remove(0);
                            let key = args.remove(0);
                            let path = format!(
                                "{prefix}/queues/{name}/debounce/{}/flush",
                                encode_path_segment(&key)
                            );
                            let (st, text) = cli.post(&path, Vec::new()).await?;
                            emit(&cli, st, &text, |v| {
                                format!(
                                    "flushed {name} key={} due_ms={}",
                                    s(v, "key"),
                                    n(v, "dueMs")
                                )
                            })
                        }
                        "rm" | "delete" => {
                            if args.len() != 2 {
                                usage();
                            }
                            let name = args.remove(0);
                            let key = args.remove(0);
                            let path = format!(
                                "{prefix}/queues/{name}/debounce/{}",
                                encode_path_segment(&key)
                            );
                            let (st, text) = cli.delete(&path).await?;
                            if st.is_success() && text.is_empty() {
                                if cli.json {
                                    println!(
                                        "{}",
                                        serde_json::json!({ "deleted": true, "key": key })
                                    );
                                } else {
                                    println!("deleted debounce key {key} from {name}");
                                }
                                Ok(())
                            } else {
                                emit(&cli, st, &text, |_| {
                                    format!("deleted debounce key {key} from {name}")
                                })
                            }
                        }
                        _ => usage(),
                    }
                }
                "advance" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let past_chunk =
                        parse_u64_flag(take_flag(&mut args, "--past-chunk")?, "--past-chunk")?
                            .unwrap_or_else(|| usage());
                    let apply = take_switch(&mut args, "--apply");
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/queues/{name}/advance", scope_prefix(scope.as_deref()));
                    let body = serde_json::to_vec(&serde_json::json!({
                        "pastChunk": past_chunk,
                        "apply": apply,
                    }))?;
                    let (st, text) = cli.post_json(&path, body).await?;
                    emit(&cli, st, &text, |v| {
                        let applied = v["applied"].as_bool().unwrap_or(false);
                        let start = v["startSeq"].as_u64().unwrap_or(0);
                        let end = v["endSeq"].as_u64().unwrap_or(0);
                        let count = v["count"].as_u64().unwrap_or(0);
                        let next = v["nextCursorChunkStart"]
                            .as_u64()
                            .map_or_else(|| "none".to_string(), |n| n.to_string());
                        if applied {
                            format!(
                                "advanced queue {name:?} past chunk {start}..{end} ({count} items); next cursor chunk: {next} (queue stays paused until resumed)"
                            )
                        } else {
                            format!(
                                "dry-run: would advance queue {name:?} past chunk {start}..{end} ({count} items); next cursor chunk: {next} (re-run with --apply to commit)"
                            )
                        }
                    })
                }
                _ => usage(),
            }
        }
        "schedules" | "schedule" => {
            let sub = resolve_list_subcommand(&mut args);
            match sub.as_str() {
                "ls" | "list" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    reject_remaining(&args)?;
                    let path = format!("{}/schedules", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.get(&path).await?;
                    emit(&cli, st, &text, render_schedules)
                }
                "get" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/schedules/{name}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.get(&path).await?;
                    emit(&cli, st, &text, render_schedule_row)
                }
                "put" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let target_spec = take_flag(&mut args, "--target")?.unwrap_or_else(|| usage());
                    let (service, handler) = parse_target(&target_spec)?;
                    let cron = take_flag(&mut args, "--cron")?;
                    let every_ms =
                        parse_u64_flag(take_flag(&mut args, "--every-ms")?, "--every-ms")?;
                    let tz = take_flag(&mut args, "--tz")?;
                    let key = take_flag(&mut args, "--key")?;
                    let input = take_flag(&mut args, "--input")?;
                    let overlap = take_flag(&mut args, "--overlap")?;
                    let jitter_ms =
                        parse_u64_flag(take_flag(&mut args, "--jitter-ms")?, "--jitter-ms")?;
                    let limit_key = take_flag(&mut args, "--limit-key")?;
                    let paused = take_switch(&mut args, "--paused");
                    let name = take_single_name(&mut args)?;
                    if cron.is_some() == every_ms.is_some() {
                        return Err(CliError(
                            "specify exactly one of --cron EXPR or --every-ms N".into(),
                        ));
                    }
                    let mut target = serde_json::json!({ "service": service, "handler": handler });
                    if let Some(k) = key {
                        target["key"] = Value::String(k);
                    }
                    let mut body = serde_json::json!({ "target": target });
                    if let Some(c) = cron {
                        body["cron"] = Value::String(c);
                    }
                    if let Some(ms) = every_ms {
                        body["everyMs"] = ms.into();
                    }
                    if let Some(z) = tz {
                        body["timeZone"] = Value::String(z);
                    }
                    if let Some(raw_in) = input {
                        body["input"] = parse_strict_json(&raw_in, "--input")?;
                    }
                    if let Some(ov) = overlap {
                        body["overlap"] = Value::String(ov);
                    }
                    if let Some(j) = jitter_ms {
                        body["jitterMs"] = j.into();
                    }
                    if let Some(lk) = limit_key {
                        body["limitKey"] = Value::String(lk);
                    }
                    if paused {
                        body["paused"] = Value::Bool(true);
                    }
                    let path = format!("{}/schedules/{name}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.put_json(&path, serde_json::to_vec(&body)?).await?;
                    emit(&cli, st, &text, render_schedule_row)
                }
                "pause" | "resume" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/schedules/{name}/{sub}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.post(&path, Vec::new()).await?;
                    emit(&cli, st, &text, render_schedule_row)
                }
                "trigger" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let idemp = take_flag(&mut args, "--idempotency-key")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!(
                        "{}/schedules/{name}/trigger",
                        scope_prefix(scope.as_deref())
                    );
                    let hdrs: Vec<(&str, &str)> = idemp
                        .as_deref()
                        .map(|k| vec![("idempotency-key", k)])
                        .unwrap_or_default();
                    let (st, text) = cli.post_json_headers(&path, b"{}".to_vec(), &hdrs).await?;
                    emit(&cli, st, &text, |v| {
                        format!("triggered {name}  invocation {}", s(v, "id"))
                    })
                }
                "rm" | "delete" => {
                    let scope = take_flag(&mut args, "--scope")?;
                    let name = take_single_name(&mut args)?;
                    let path = format!("{}/schedules/{name}", scope_prefix(scope.as_deref()));
                    let (st, text) = cli.delete(&path).await?;
                    emit(&cli, st, &text, |_| format!("deleted schedule {name}"))
                }
                _ => usage(),
            }
        }
        "keys" => match args.first().map(String::as_str) {
            None => {
                let (st, text) = cli.get("/admin/keys").await?;
                emit(&cli, st, &text, |v| {
                    let rows = v.as_array().cloned().unwrap_or_default();
                    if rows.is_empty() {
                        return "(no keys besides the bootstrap key)".into();
                    }
                    rows.iter()
                        .map(|k| format!("{}  {}  {}", s(k, "id"), s(k, "tenant"), s(k, "role")))
                        .collect::<Vec<_>>()
                        .join("\n")
                })
            }
            Some("create") => {
                let (tenant, role) = match (args.get(1), args.get(2)) {
                    (Some(t), Some(r)) => (t.clone(), r.clone()),
                    _ => usage(),
                };
                let body =
                    serde_json::to_vec(&serde_json::json!({ "tenant": tenant, "role": role }))?;
                let (st, text) = cli.post_json("/admin/keys", body).await?;
                emit(&cli, st, &text, |v| {
                    format!(
                        "key {} ({} / {})\nsecret (shown ONCE, store it now):\n{}",
                        s(v, "id"),
                        s(v, "tenant"),
                        s(v, "role"),
                        s(v, "secret")
                    )
                })
            }
            Some("rm") => {
                let id = args.get(1).cloned().unwrap_or_else(|| usage());
                let (st, text) = cli.delete(&format!("/admin/keys/{id}")).await?;
                // `202`: written, but the nodes in `pending` have not confirmed they
                // applied it, or the sessions could not be listed (`listed: false`) —
                // report it clearly, exit 0.
                emit(&cli, st, &text, |v| {
                    if st == reqwest::StatusCode::ACCEPTED {
                        format!("deleted key {id}; {}", unconfirmed(v, &id))
                    } else {
                        format!("deleted key {id}")
                    }
                })
            }
            // Asking again after a `202` or an `rm` with an unclear outcome:
            // `GET /admin/keys/{id}/revocation`.
            Some("check") => {
                let id = args.get(1).cloned().unwrap_or_else(|| usage());
                let (st, text) = cli.get(&format!("/admin/keys/{id}/revocation")).await?;
                emit(&cli, st, &text, |v| {
                    if v.get("revoked").and_then(Value::as_bool) != Some(true) {
                        format!(
                            "key {id} is still in the registry: not revoked (`cairn keys rm {id}`)"
                        )
                    } else if v.get("confirmed").and_then(Value::as_bool) == Some(true) {
                        format!("key {id} is no longer accepted by any live node")
                    } else {
                        format!("key {id} is out of the registry; {}", unconfirmed(v, &id))
                    }
                })
            }
            Some(_) => usage(),
        },
        "cluster" => {
            let (st, text) = cli.get("/cluster").await?;
            emit(&cli, st, &text, render_cluster)
        }
        "ranges" => match args.first().map(String::as_str) {
            None => {
                let (st, text) = cli.get("/cluster").await?;
                emit(&cli, st, &text, render_ranges)
            }
            Some("split") => {
                let at = take_flag(&mut args, "--at")?;
                let id = args.get(1).cloned().unwrap_or_else(|| usage());
                let query = at.map(|a| format!("?at={a}")).unwrap_or_default();
                let (st, text) = cli
                    .post(&format!("/ranges/{id}/split{query}"), Vec::new())
                    .await?;
                emit(&cli, st, &text, render_ranges)
            }
            Some("merge") => {
                let (Some(left), Some(right)) = (args.get(1), args.get(2)) else {
                    usage()
                };
                let (st, text) = cli
                    .post(
                        &format!("/ranges/merge?left={left}&right={right}"),
                        Vec::new(),
                    )
                    .await?;
                emit(&cli, st, &text, render_ranges)
            }
            Some(_) => usage(),
        },
        _ => usage(),
    }
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("cairn: {e}");
        std::process::exit(1);
    }
}

/// Builds the HTTP path for `cairn invoke` (with or without `--send` and `--scope`).
fn invoke_path(scope: Option<&str>, service: &str, handler: &str, send: bool) -> String {
    let suffix = if send { "/send" } else { "" };
    let svc = encode_path_segment(service);
    let h = encode_path_segment(handler);
    match scope {
        Some(sc) => format!(
            "/scope/{}/invoke/{svc}/{h}{suffix}",
            encode_path_segment(sc)
        ),
        None => format!("/invoke/{svc}/{h}{suffix}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_target_accepts_service_slash_handler() {
        assert_eq!(
            parse_target("Enricher/process").unwrap(),
            ("Enricher".to_string(), "process".to_string())
        );
        assert!(parse_target("Enricher").is_err());
        assert!(parse_target("Enricher/").is_err());
        assert!(parse_target("/process").is_err());
        assert!(parse_target("A/B/C").is_err());
    }

    #[test]
    fn parse_ndjson_bodies_reads_multiple_lines_and_rejects_empty() {
        let items = parse_ndjson_bodies("{\"a\":1}\n\n{\"a\":2}\n").unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["a"], 1);
        assert_eq!(items[1]["a"], 2);
        assert!(parse_ndjson_bodies("   \n\n").is_err());
        assert!(parse_ndjson_bodies("{bad json").is_err());
    }

    #[test]
    fn render_queue_and_schedule_rows_are_readable() {
        let q = serde_json::json!({
            "name": "enrich-docs",
            "scope": "llm",
            "target": { "service": "Enricher", "handler": "process" },
            "ratePerSec": 20,
            "batchSize": 10,
            "backlog": 42,
            "backlogBytes": 4096,
            "inFlight": 3,
            "maxInFlight": 8,
            "paused": false,
            "deleting": false
        });
        let rendered = render_queue_row(&q);
        assert!(rendered.contains("enrich-docs [llm]"));
        assert!(rendered.contains("Enricher/process"));
        assert!(rendered.contains("backlog=42 (4096 B)"));
        assert!(rendered.contains("in_flight=3/8"));

        let sc = serde_json::json!({
            "name": "nightly",
            "target": { "service": "Report", "handler": "build" },
            "cron": "0 2 * * *",
            "timeZone": "UTC",
            "fired": 5,
            "missed": 0,
            "skipped": 1,
            "paused": true
        });
        let rendered_sc = render_schedule_row(&sc);
        assert!(rendered_sc.contains("nightly"));
        assert!(rendered_sc.contains("Report/build"));
        assert!(rendered_sc.contains("[paused]"));
    }

    #[test]
    fn take_single_name_rejects_unknown_flags_and_extra_args() {
        let mut typo = vec!["--max-infligt".into(), "5".into(), "orders".into()];
        let err = take_single_name(&mut typo).unwrap_err();
        assert!(err.0.contains("unknown flag: --max-infligt"), "{}", err.0);

        let mut extra = vec!["orders".into(), "extra".into()];
        let err = take_single_name(&mut extra).unwrap_err();
        assert!(err.0.contains("unexpected argument: extra"), "{}", err.0);

        let mut ok = vec!["orders".into()];
        assert_eq!(take_single_name(&mut ok).unwrap(), "orders");
        assert!(reject_remaining(&[]).is_ok());
        assert!(reject_remaining(&["--bad".into()]).is_err());
        assert!(reject_remaining(&["extra".into()]).is_err());
    }

    #[test]
    fn resolve_list_subcommand_preserves_flags_and_supports_flag_equals_syntax() {
        let mut scoped_list = vec!["--scope".into(), "llm".into()];
        assert_eq!(resolve_list_subcommand(&mut scoped_list), "ls");
        assert_eq!(
            take_flag(&mut scoped_list, "--scope").unwrap(),
            Some("llm".into())
        );
        assert!(reject_remaining(&scoped_list).is_ok());

        let mut eq_flag = vec!["--scope=llm".into(), "orders".into()];
        assert_eq!(resolve_list_subcommand(&mut eq_flag), "ls");
        assert_eq!(
            take_flag(&mut eq_flag, "--scope").unwrap(),
            Some("llm".into())
        );
        assert_eq!(take_single_name(&mut eq_flag).unwrap(), "orders");

        let mut explicit_get = vec!["get".into(), "orders".into()];
        assert_eq!(resolve_list_subcommand(&mut explicit_get), "get");
        assert_eq!(take_single_name(&mut explicit_get).unwrap(), "orders");
    }

    #[test]
    fn parse_strict_json_rejects_malformed_payloads() {
        assert_eq!(
            parse_strict_json(r#"{"ok":true}"#, "--data").unwrap()["ok"],
            true
        );
        let err = parse_strict_json("{bad json", "--data").unwrap_err();
        assert!(err.0.contains("invalid JSON for --data"), "{}", err.0);
    }

    #[test]
    fn parse_on_failure_target_and_render_dlq_fields() {
        assert_eq!(
            parse_on_failure_target("Alerts/onFailed").unwrap(),
            ("Alerts".into(), "onFailed".into(), None)
        );
        assert_eq!(
            parse_on_failure_target("Alerts/onFailed:tenant:1").unwrap(),
            ("Alerts".into(), "onFailed".into(), Some("tenant:1".into()))
        );
        assert!(parse_on_failure_target("Alerts").is_err());
        assert!(parse_on_failure_target("Alerts/").is_err());
        assert!(parse_on_failure_target("Alerts/onFailed:").is_err());
        assert!(parse_on_failure_target("Alerts/a/b").is_err());

        let q = serde_json::json!({
            "name": "orders",
            "target": { "service": "Orders", "handler": "process" },
            "ratePerSec": 10,
            "batchSize": 1,
            "backlog": 0,
            "backlogBytes": 0,
            "inFlight": 0,
            "maxInFlight": 0,
            "deadLetterQueue": "orders-dlq",
            "onFailure": { "service": "Alerts", "handler": "onFailed", "key": "ops" },
            "paused": false,
            "deleting": false
        });
        let rendered = render_queue_row(&q);
        assert!(rendered.contains("dlq=orders-dlq"), "{rendered}");
        assert!(
            rendered.contains("on_failure=Alerts/onFailed:ops"),
            "{rendered}"
        );
    }

    #[test]
    fn parse_dev_options_handles_defaults_flags_and_rejects_conflicts() {
        use cairn_server::dev::{
            DevStore, DEFAULT_DEV_DATA_DIR, DEFAULT_DEV_HOST, DEFAULT_DEV_POLL_MS, DEFAULT_DEV_PORT,
        };

        let mut empty = Vec::new();
        let def = parse_dev_options(&mut empty).unwrap();
        assert_eq!(def.host, DEFAULT_DEV_HOST);
        assert_eq!(def.port, DEFAULT_DEV_PORT);
        assert_eq!(
            def.store,
            DevStore::DataDir(std::path::PathBuf::from(DEFAULT_DEV_DATA_DIR))
        );
        assert!(def.sdk_urls.is_empty());
        assert_eq!(def.poll_interval.as_millis() as u64, DEFAULT_DEV_POLL_MS);

        let mut custom = vec![
            "--host=0.0.0.0".into(),
            "--port".into(),
            "9090".into(),
            "--ephemeral".into(),
            "--sdk".into(),
            "http://127.0.0.1:9080".into(),
            "--sdk=http://localhost:9081".into(),
            "--poll-ms".into(),
            "500".into(),
        ];
        let parsed = parse_dev_options(&mut custom).unwrap();
        assert_eq!(parsed.host, "0.0.0.0");
        assert_eq!(parsed.port, 9090);
        assert_eq!(parsed.store, DevStore::Ephemeral);
        assert_eq!(
            parsed.sdk_urls,
            vec!["http://127.0.0.1:9080", "http://localhost:9081"]
        );
        assert_eq!(parsed.poll_interval.as_millis(), 500);

        let mut conflict = vec!["--data-dir".into(), "./tmp".into(), "--ephemeral".into()];
        let err = parse_dev_options(&mut conflict).unwrap_err();
        assert!(err.0.contains("cannot be used together"), "{}", err.0);

        let mut bad_sdk = vec!["--sdk".into(), "localhost:9080".into()];
        let err = parse_dev_options(&mut bad_sdk).unwrap_err();
        assert!(err.0.contains("must start with http://"), "{}", err.0);

        let mut bad_poll = vec!["--poll-ms".into(), "10".into()];
        let err = parse_dev_options(&mut bad_poll).unwrap_err();
        assert!(err.0.contains("at least 100"), "{}", err.0);

        let mut typo = vec!["--ephemral".into()];
        let err = parse_dev_options(&mut typo).unwrap_err();
        assert!(err.0.contains("unknown flag: --ephemral"), "{}", err.0);
    }

    #[test]
    fn safe_leader_url_blocks_downgrade_userinfo_and_query() {
        assert_eq!(
            safe_leader_url(
                "https://node-a.example:8080",
                "https://node-b.example:8080/"
            ),
            Some("https://node-b.example:8080".into())
        );
        assert_eq!(
            safe_leader_url("http://127.0.0.1:8080", "http://127.0.0.1:8082"),
            Some("http://127.0.0.1:8082".into())
        );
        // Must block HTTPS -> HTTP downgrade to prevent bearer token exfiltration.
        assert_eq!(
            safe_leader_url("https://node-a.example", "http://evil.example"),
            None
        );
        assert_eq!(
            safe_leader_url("http://node-a.example", "https://user:pass@node-b.example"),
            None
        );
        assert_eq!(
            safe_leader_url("http://node-a.example", "http://node-b.example?x=1"),
            None
        );
        assert_eq!(
            safe_leader_url("http://node-a.example", "file:///etc/passwd"),
            None
        );
        // Must reject non-empty path prefixes so redirects cannot smuggle paths.
        assert_eq!(
            safe_leader_url("http://node-a.example", "http://node-b.example/evil/prefix"),
            None
        );
    }

    #[test]
    fn filter_workers_json_applies_pool_filter() {
        let raw = r#"{"scope":"local","partial":false,"missing":[],"workers":[{"pool":"orders","workerId":"w-1"},{"pool":"billing","workerId":"w-2"}]}"#;
        let filtered: serde_json::Value =
            serde_json::from_str(&filter_workers_json(raw, Some("orders"))).unwrap();
        let arr = filtered["workers"].as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["workerId"], "w-1");
    }

    #[test]
    fn render_workers_formats_rows_and_pool_filter() {
        let payload = serde_json::json!({
            "scope": "cluster",
            "partial": false,
            "missing": [],
            "workers": [
                {
                    "workerId": "w-1",
                    "node": "n1",
                    "pool": "orders",
                    "deploymentId": "dep_1",
                    "revision": "sha-123",
                    "inflight": 2,
                    "maxConcurrency": 100,
                    "attachedToNonCurrent": false
                },
                {
                    "workerId": "w-2",
                    "node": "n2",
                    "pool": "billing",
                    "deploymentId": "dep_2",
                    "inflight": 0,
                    "maxConcurrency": 50,
                    "attachedToNonCurrent": true
                }
            ]
        });
        let all = render_workers(&payload, None);
        assert!(
            all.contains("orders  w-1  node=n1  dep=dep_1  rev=sha-123  inflight=2/100"),
            "{all}"
        );
        assert!(
            all.contains("billing  w-2  node=n2  dep=dep_2  inflight=0/50  [non-current]"),
            "{all}"
        );

        let only_orders = render_workers(&payload, Some("orders"));
        assert!(only_orders.contains("orders  w-1"));
        assert!(!only_orders.contains("billing"));
    }

    #[test]
    fn invoke_path_uses_trailing_send_suffix() {
        assert_eq!(
            invoke_path(None, "Orders", "submit", false),
            "/invoke/Orders/submit"
        );
        assert_eq!(
            invoke_path(None, "Orders", "submit", true),
            "/invoke/Orders/submit/send"
        );
        assert_eq!(
            invoke_path(Some("acme"), "Orders", "submit", false),
            "/scope/acme/invoke/Orders/submit"
        );
        assert_eq!(
            invoke_path(Some("acme"), "Orders", "submit", true),
            "/scope/acme/invoke/Orders/submit/send"
        );
        assert_eq!(
            invoke_path(Some("a/b"), "My Svc", "h#1", false),
            "/scope/a%2Fb/invoke/My%20Svc/h%231"
        );
    }
}
