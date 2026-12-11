// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Integration tests for `cairn dev` (`cairn_server::dev`): embedded single-node
//! startup (ephemeral + local data dir, Console UI enabled) and SDK
//! auto-discovery watcher lifecycle.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "integration test outside deterministic simulation"
)]

use {
    anyhow::{anyhow, ensure, Result},
    axum::{
        http::{header, StatusCode},
        response::IntoResponse,
        routing::get,
        Router,
    },
    cairn_server::{
        dev::{build_node_config, DevOptions, DevStore, SdkWatcher, WatchEvent},
        discovery::DISCOVERY_V1,
        node,
    },
    serde_json::{json, Value},
    std::sync::{Arc, Mutex},
};

fn manifest_json(handlers: &[&str]) -> String {
    let list: Vec<Value> = handlers.iter().map(|h| json!({ "name": h })).collect();
    json!({
        "protocolMode": "REQUEST_RESPONSE",
        "minProtocolVersion": 1,
        "maxProtocolVersion": 6,
        "services": [{
            "name": "Demo",
            "ty": "SERVICE",
            "handlers": list
        }]
    })
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dev_node_starts_with_ephemeral_store_and_console_ui() -> Result<()> {
    let opts = DevOptions {
        port: 0,
        store: DevStore::Ephemeral,
        ..Default::default()
    };
    let (cfg, label) = build_node_config(&opts).map_err(|e| anyhow!("{e}"))?;
    ensure!(label.contains("ephemeral"), "unexpected label: {label}");

    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let base = running.url();
    let client = reqwest::Client::new();

    let health = client.get(format!("{base}/health")).send().await?;
    ensure!(
        health.status() == StatusCode::OK,
        "expected /health 200, got {}",
        health.status()
    );

    // `/ui/config.json` is served whenever the UI layer is enabled, even in
    // builds without pre-compiled `ui/dist` assets.
    let ui_cfg = client.get(format!("{base}/ui/config.json")).send().await?;
    ensure!(
        ui_cfg.status() == StatusCode::OK,
        "expected /ui/config.json 200, got {}",
        ui_cfg.status()
    );

    let whoami = client
        .get(format!("{base}/auth/whoami"))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    ensure!(
        whoami.get("envLabel").and_then(Value::as_str) == Some("dev"),
        "expected dev envLabel in /auth/whoami, got {whoami}"
    );

    // Open local auth: /services works without an API key.
    let svcs = client.get(format!("{base}/services")).send().await?;
    ensure!(
        svcs.status() == StatusCode::OK,
        "expected /services 200 without auth, got {}",
        svcs.status()
    );

    running.shutdown().await;
    Ok(())
}

struct TempDirGuard(std::path::PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dev_node_creates_local_data_dir_automatically() -> Result<()> {
    let uniq = format!(
        "cairn-dev-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let root = TempDirGuard(std::env::temp_dir().join(uniq));
    let target = root.0.join("nested").join(".cairn-dev");
    ensure!(!target.exists(), "target dir should not exist before start");

    let opts = DevOptions {
        port: 0,
        store: DevStore::DataDir(target.clone()),
        ..Default::default()
    };
    let (cfg, label) = build_node_config(&opts).map_err(|e| anyhow!("{e}"))?;
    ensure!(target.is_dir(), "build_node_config must create data dir");
    ensure!(
        label.ends_with(".cairn-dev"),
        "unexpected store label: {label}"
    );

    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let health = reqwest::Client::new()
        .get(format!("{}/health", running.url()))
        .send()
        .await?;
    ensure!(health.status() == StatusCode::OK);
    running.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_watcher_registers_dedupes_handles_offline_and_reloads_on_change() -> Result<()> {
    let opts = DevOptions {
        port: 0,
        store: DevStore::Ephemeral,
        ..Default::default()
    };
    let (cfg, _) = build_node_config(&opts).map_err(|e| anyhow!("{e}"))?;
    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let node_url = running.url();

    // Fake local SDK endpoint whose /discover response can be toggled at runtime.
    let state: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let app = Router::new().route(
        "/discover",
        get({
            let state = state.clone();
            move || {
                let state = state.clone();
                async move {
                    match state.lock().unwrap().clone() {
                        Some(body) => {
                            (StatusCode::OK, [(header::CONTENT_TYPE, DISCOVERY_V1)], body)
                                .into_response()
                        }
                        None => (StatusCode::SERVICE_UNAVAILABLE, "starting").into_response(),
                    }
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let sdk_url = format!("http://{}", listener.local_addr()?);
    let sdk_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut watcher = SdkWatcher::new(node_url.clone(), vec![sdk_url.clone()]);

    // 1. Offline SDK -> emits Offline once.
    let evs = watcher.poll_once().await;
    ensure!(
        matches!(evs.as_slice(), [WatchEvent::Offline { .. }]),
        "expected single Offline event, got {evs:?}"
    );

    // 2. Still offline -> no duplicate spam.
    let evs = watcher.poll_once().await;
    ensure!(evs.is_empty(), "expected no duplicate Offline, got {evs:?}");

    // 3. SDK comes online with manifest v1 (Demo/ping) -> registers.
    *state.lock().unwrap() = Some(manifest_json(&["ping"]));
    let evs = watcher.poll_once().await;
    ensure!(
        matches!(
            evs.as_slice(),
            [WatchEvent::Registered {
                updated: false,
                services,
                ..
            }] if services == &vec!["Demo".to_string()]
        ),
        "expected initial Registered event, got {evs:?}"
    );

    // Verify the node actually registered Demo/ping.
    let client = reqwest::Client::new();
    let svcs: Value = client
        .get(format!("{node_url}/services"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let handlers_v1 = handler_names(&svcs, "Demo");
    ensure!(
        handlers_v1 == vec!["ping"],
        "expected [ping], got {handlers_v1:?}"
    );

    // 4. Manifest unchanged -> no redundant re-registration.
    let evs = watcher.poll_once().await;
    ensure!(
        evs.is_empty(),
        "expected no event when manifest unchanged, got {evs:?}"
    );

    // 5. SDK hot-reloads with manifest v2 (Demo/ping + Demo/pong) -> auto-reloads.
    *state.lock().unwrap() = Some(manifest_json(&["ping", "pong"]));
    let evs = watcher.poll_once().await;
    ensure!(
        matches!(
            evs.as_slice(),
            [WatchEvent::Registered {
                updated: true,
                services,
                ..
            }] if services == &vec!["Demo".to_string()]
        ),
        "expected reloaded Registered event, got {evs:?}"
    );

    let svcs: Value = client
        .get(format!("{node_url}/services"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut handlers_v2 = handler_names(&svcs, "Demo");
    handlers_v2.sort();
    ensure!(
        handlers_v2 == vec!["ping", "pong"],
        "expected [ping, pong], got {handlers_v2:?}"
    );

    sdk_task.abort();
    running.shutdown().await;
    Ok(())
}

fn handler_names(services: &Value, svc_name: &str) -> Vec<String> {
    services
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s.get("name").and_then(Value::as_str) == Some(svc_name))
        .and_then(|s| s.get("handlers").and_then(Value::as_array))
        .map(|arr| {
            arr.iter()
                .filter_map(|h| h.get("name").and_then(Value::as_str).map(String::from))
                .collect()
        })
        .unwrap_or_default()
}
