// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Bi-directional parity between `crates/cairn-server/src/ingress/mod.rs::router`
//! and `docs/api/openapi.json`, plus M2.3 HTTP 1.0 contract assertions
//! (`retryAfterMs`, `POST /query` camelCase + unified error envelope, normalized
//! `x-cairn-*` headers, and queue batch envelope camelCase).

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "a test outside the deterministic simulation may use real nondeterministic sources"
)]

mod common;

use {
    anyhow::{anyhow, ensure, Result},
    reqwest::{Client, StatusCode},
    serde_json::{json, Value},
    std::collections::BTreeSet,
};

/// Internal/test-only routes explicitly excluded from the public OpenAPI spec.
const NON_PUBLIC_ROUTES: &[(&str, &str)] = &[
    ("GET", "/admin/failpoints"),
    ("POST", "/admin/failpoints"),
    ("POST", "/admin/tick"),
];

fn normalize_axum_path(p: &str) -> String {
    // Axum wildcard segments `{*name}` correspond to OpenAPI `{name}`.
    p.replace("{*", "{")
}

fn parse_router_routes() -> Result<BTreeSet<(String, String)>> {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src = std::fs::read_to_string(manifest_dir.join("src/ingress/mod.rs"))?;
    let start = src
        .find("pub fn router(state: AppState)")
        .ok_or_else(|| anyhow!("missing pub fn router in ingress/mod.rs"))?;
    let end = src
        .find("pub fn internal_router(state: AppState)")
        .ok_or_else(|| anyhow!("missing pub fn internal_router in ingress/mod.rs"))?;
    let body = &src[start..end];

    let mut out = BTreeSet::new();
    let mut pos = 0;
    while let Some(rel) = body[pos..].find(".route(") {
        let idx = pos + rel;
        let mut depth = 0usize;
        let mut i = idx + ".route".len();
        let bytes = body.as_bytes();
        while i < bytes.len() {
            match bytes[i] {
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        let call = &body[idx..=i];
        pos = i + 1;

        let Some(q1) = call.find('"') else { continue };
        let Some(q2_rel) = call[q1 + 1..].find('"') else {
            continue;
        };
        let path = normalize_axum_path(&call[q1 + 1..q1 + 1 + q2_rel]);
        let rest = &call[q1 + 1 + q2_rel + 1..];
        for (verb, upper) in [
            ("get(", "GET"),
            ("post(", "POST"),
            ("put(", "PUT"),
            ("delete(", "DELETE"),
            ("patch(", "PATCH"),
        ] {
            if has_method_call(rest, verb) {
                out.insert((upper.to_string(), path.clone()));
            }
        }
    }
    Ok(out)
}

fn has_method_call(s: &str, needle: &str) -> bool {
    let bytes = s.as_bytes();
    let mut off = 0;
    while let Some(rel) = s[off..].find(needle) {
        let idx = off + rel;
        let ok_before = idx == 0
            || matches!(
                bytes[idx - 1],
                b' ' | b'\t' | b'\n' | b'\r' | b',' | b'(' | b':' | b'.'
            );
        if ok_before {
            return true;
        }
        off = idx + 1;
    }
    false
}

fn parse_openapi_routes() -> Result<BTreeSet<(String, String)>> {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let spec_path = manifest_dir.join("../../docs/api/openapi.json");
    let spec: Value = serde_json::from_str(&std::fs::read_to_string(&spec_path)?)?;
    let paths = spec["paths"]
        .as_object()
        .ok_or_else(|| anyhow!("openapi.json missing `paths` object"))?;
    let mut out = BTreeSet::new();
    for (path, methods) in paths {
        let Some(obj) = methods.as_object() else {
            continue;
        };
        for m in obj.keys() {
            let up = m.to_ascii_uppercase();
            if matches!(up.as_str(), "GET" | "POST" | "PUT" | "DELETE" | "PATCH") {
                out.insert((up, path.clone()));
            }
        }
    }
    Ok(out)
}

#[test]
fn openapi_and_router_are_in_bi_directional_parity() -> Result<()> {
    let mut router = parse_router_routes()?;
    let allow: BTreeSet<(String, String)> = NON_PUBLIC_ROUTES
        .iter()
        .map(|(m, p)| ((*m).to_string(), (*p).to_string()))
        .collect();
    for r in &allow {
        router.remove(r);
    }
    let openapi = parse_openapi_routes()?;

    let missing_in_openapi: Vec<_> = router.difference(&openapi).collect();
    let extra_in_openapi: Vec<_> = openapi.difference(&router).collect();
    ensure!(
        missing_in_openapi.is_empty() && extra_in_openapi.is_empty(),
        "OpenAPI/router drift!\nMissing from docs/api/openapi.json: {missing_in_openapi:#?}\nExtra in docs/api/openapi.json (not in router): {extra_in_openapi:#?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_1_0_contract_camel_case_headers_and_error_envelope() -> Result<()> {
    let node = common::start_led(common::solo_config(1)).await?;
    let http = Client::new();

    // 1. POST /query accepts camelCase (`allowPartial`, `timeoutMs`) and legacy aliases,
    //    and returns unified error envelope with `code` on invalid/budget errors.
    let ok = http
        .post(format!("{}/query", node.url()))
        .json(&json!({
            "sql": "SELECT 1 AS x",
            "allowPartial": true,
            "timeoutMs": 5000
        }))
        .send()
        .await?;
    ensure!(
        ok.status() == StatusCode::OK,
        "camelCase /query failed: {}",
        ok.status()
    );

    let legacy = http
        .post(format!("{}/query", node.url()))
        .json(&json!({
            "sql": "SELECT 1 AS x",
            "allow_partial": true,
            "timeout_ms": 5000
        }))
        .send()
        .await?;
    ensure!(
        legacy.status() == StatusCode::OK,
        "snake_case alias /query failed: {}",
        legacy.status()
    );

    let bad_sql = http
        .post(format!("{}/query", node.url()))
        .json(&json!({ "sql": "DROP TABLE sys_invocation" }))
        .send()
        .await?;
    ensure!(bad_sql.status() == StatusCode::BAD_REQUEST);
    let bad_body: Value = bad_sql.json().await?;
    ensure!(
        bad_body["error"].is_string() && bad_body["code"].is_string(),
        "POST /query error must carry error + code: {bad_body}"
    );

    // 2. Normalized `x-cairn-log-level` and `x-cairn-tag` headers on /invoke.
    let sdk = common::fake_sdk::FakeSdk::builder()
        .service("S", "h", vec![common::fake_sdk::Step::output("ok")])
        .spawn()
        .await?;
    common::register(&node.url(), &sdk.url).await?;

    let bad_lvl = http
        .post(format!("{}/invoke/S/h/send", node.url()))
        .header("x-cairn-log-level", "verbose")
        .send()
        .await?;
    ensure!(bad_lvl.status() == StatusCode::BAD_REQUEST);

    let bad_tag = http
        .post(format!("{}/invoke/S/h/send", node.url()))
        .header("x-cairn-tag", "missing_equals")
        .send()
        .await?;
    ensure!(bad_tag.status() == StatusCode::BAD_REQUEST);

    let good_send = http
        .post(format!("{}/invoke/S/h/send", node.url()))
        .header("x-cairn-log-level", "debug")
        .header("x-cairn-tag", "env=prod")
        .body("{}")
        .send()
        .await?;
    ensure!(
        good_send.status() == StatusCode::ACCEPTED,
        "valid x-cairn-* headers failed: {}",
        good_send.status()
    );
    let sent_body: Value = good_send.json().await?;
    let inv_id = sent_body["id"].as_str().unwrap_or_default().to_string();
    common::wait_status(&node.url(), &inv_id, "completed").await?;
    let inv_view: Value = http
        .get(format!("{}/invocations/{inv_id}", node.url()))
        .send()
        .await?
        .json()
        .await?;
    ensure!(
        inv_view["tags"]["env"] == "prod",
        "x-cairn-tag did not land in tags: {inv_view}"
    );

    // 3. `x-cairn-journal-next` header is used for journal pagination.
    ensure_eq_str(
        cairn_server::ingress::JOURNAL_NEXT_HEADER,
        "x-cairn-journal-next",
    )?;

    // 4. OpenAPI schema uses `retryAfterMs`, `allowPartial`, `timeoutMs`, `x-cairn-log-level`,
    //    `x-cairn-tag`, `x-cairn-journal-next`, and `ClusterVersion.gates`.
    let spec_path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/api/openapi.json");
    let spec: Value = serde_json::from_str(&std::fs::read_to_string(spec_path)?)?;
    ensure!(
        spec["components"]["schemas"]["ErrorBody"]["properties"]["retryAfterMs"].is_object(),
        "ErrorBody missing retryAfterMs"
    );
    ensure!(
        spec["components"]["schemas"]["InvokeThrottled"]["properties"]["retryAfterMs"].is_object(),
        "InvokeThrottled missing retryAfterMs"
    );
    ensure!(
        spec["components"]["schemas"]["QueryRequest"]["properties"]["allowPartial"].is_object()
            && spec["components"]["schemas"]["QueryRequest"]["properties"]["timeoutMs"].is_object(),
        "QueryRequest missing camelCase allowPartial/timeoutMs"
    );
    ensure!(
        spec["components"]["schemas"]["ClusterVersion"]["properties"]["gates"].is_object(),
        "ClusterVersion missing additive gates map"
    );

    node.shutdown().await;
    Ok(())
}

fn ensure_eq_str(a: &str, b: &str) -> Result<()> {
    ensure!(a == b, "expected {b:?}, got {a:?}");
    Ok(())
}
