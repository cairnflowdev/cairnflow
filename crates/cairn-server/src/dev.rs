// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Local development server (`cairn dev`) and SDK auto-discovery watcher.
//!
//! Runs a single-node Cairnflow server in-process with the embedded Web Console
//! enabled, open local authentication, fast timer ticks, and an optional
//! background watcher that polls `--sdk` endpoints on `/discover` and
//! registers new deployment revisions automatically whenever a manifest appears
//! or changes.

#![allow(
    clippy::disallowed_methods,
    reason = "local dev runner outside the deterministic simulation"
)]

use {
    crate::{
        discovery::DISCOVERY_V1,
        node::{self, NodeConfig, NodeMode},
    },
    cairn_store::{ObjectStores, StoreLocation},
    serde_json::Value,
    sha2::{Digest, Sha256},
    std::{collections::BTreeMap, path::PathBuf, time::Duration},
    tokio::sync::watch,
};

pub const DEFAULT_DEV_HOST: &str = "127.0.0.1";
pub const DEFAULT_DEV_PORT: u16 = 8080;
pub const DEFAULT_DEV_DATA_DIR: &str = ".cairn-dev";
pub const DEFAULT_DEV_POLL_MS: u64 = 2_000;
pub const MIN_DEV_POLL_MS: u64 = 100;

const DISCOVER_POLL_TIMEOUT: Duration = Duration::from_secs(2);
const REGISTER_TIMEOUT: Duration = Duration::from_secs(10);
const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Backing store choice for `cairn dev`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DevStore {
    /// Persist state in a local directory (`file://<abs-path>`).
    DataDir(PathBuf),
    /// Keep all state in memory and discard it on exit (`memory://cairn-dev`).
    Ephemeral,
}

/// Configuration for `cairn dev`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevOptions {
    pub host: String,
    pub port: u16,
    pub store: DevStore,
    pub sdk_urls: Vec<String>,
    pub poll_interval: Duration,
}

impl Default for DevOptions {
    fn default() -> Self {
        Self {
            host: DEFAULT_DEV_HOST.to_string(),
            port: DEFAULT_DEV_PORT,
            store: DevStore::DataDir(PathBuf::from(DEFAULT_DEV_DATA_DIR)),
            sdk_urls: Vec::new(),
            poll_interval: Duration::from_millis(DEFAULT_DEV_POLL_MS),
        }
    }
}

/// Build the embedded [`NodeConfig`] and a human-readable store description for
/// `cairn dev`.
pub fn build_node_config(opts: &DevOptions) -> Result<(NodeConfig, String), String> {
    let (uri, label) = match &opts.store {
        DevStore::Ephemeral => (
            "memory://cairn-dev".to_string(),
            "ephemeral (in-memory)".to_string(),
        ),
        DevStore::DataDir(dir) => {
            let abs = if dir.is_absolute() {
                dir.clone()
            } else {
                std::env::current_dir()
                    .map_err(|e| format!("cannot read working directory: {e}"))?
                    .join(dir)
            };
            std::fs::create_dir_all(&abs)
                .map_err(|e| format!("cannot create data directory {}: {e}", abs.display()))?;
            let display = abs.display().to_string();
            (format!("file://{display}"), display)
        }
    };

    let main = StoreLocation::parse(&uri).map_err(|e| format!("invalid store {uri}: {e}"))?;
    let stores = ObjectStores::single(main);

    let mut cfg = NodeConfig::new(stores, NodeMode::single(1));
    cfg.host = opts.host.clone();
    cfg.port = opts.port;
    // Let the OS pick the internal port so `cairn dev` does not collide with an
    // app listening on `port + 1` (e.g. 8081).
    cfg.internal_port = 0;
    cfg.auth = crate::auth::AuthConfig::default();
    cfg.tick_interval = Some(Duration::from_millis(100));
    cfg.node_wal.window = Duration::from_millis(5);
    cfg.ui = crate::ui::UiConfig {
        enabled: true,
        env_label: Some("dev".into()),
        ..Default::default()
    };

    Ok((cfg, label))
}

/// State transition emitted by [`SdkWatcher::poll_once`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    Registered {
        sdk_url: String,
        deployment_id: String,
        services: Vec<String>,
        updated: bool,
    },
    Offline {
        sdk_url: String,
        reason: String,
    },
    RegisterFailed {
        sdk_url: String,
        status: u16,
        body: String,
    },
}

impl WatchEvent {
    /// Human-readable English status line for `cairn dev`.
    pub fn format_line(&self) -> String {
        match self {
            Self::Registered {
                sdk_url,
                deployment_id,
                services,
                updated,
            } => {
                let verb = if *updated { "reloaded" } else { "registered" };
                let svc_list = if services.is_empty() {
                    "(no services)".to_string()
                } else {
                    services.join(", ")
                };
                format!("[dev] {verb} {sdk_url} ({deployment_id}): {svc_list}")
            }
            Self::Offline { sdk_url, reason } => {
                format!("[dev] waiting for SDK at {sdk_url} ({reason})")
            }
            Self::RegisterFailed {
                sdk_url,
                status,
                body,
            } => {
                format!("[dev] failed to register {sdk_url} (HTTP {status}): {body}")
            }
        }
    }
}

#[derive(Default)]
struct SdkState {
    last_hash: Option<[u8; 32]>,
    reported_offline: bool,
    last_error: Option<(u16, String)>,
}

/// Polls local SDK endpoints on `/discover` and registers new deployment
/// revisions on the local Cairnflow node whenever an endpoint comes online or
/// its manifest changes.
pub struct SdkWatcher {
    node_url: String,
    client: reqwest::Client,
    targets: BTreeMap<String, SdkState>,
}

impl SdkWatcher {
    pub fn new(node_url: impl Into<String>, sdk_urls: Vec<String>) -> Self {
        let mut targets = BTreeMap::new();
        for url in sdk_urls {
            let trimmed = url.trim().trim_end_matches('/').to_string();
            if !trimmed.is_empty() {
                targets.insert(trimmed, SdkState::default());
            }
        }
        Self {
            node_url: node_url.into().trim_end_matches('/').to_string(),
            client: reqwest::Client::new(),
            targets,
        }
    }

    /// Run one discovery poll pass over all configured SDK endpoints.
    pub async fn poll_once(&mut self) -> Vec<WatchEvent> {
        let mut events = Vec::new();
        let urls: Vec<String> = self.targets.keys().cloned().collect();

        for sdk_url in urls {
            let discover_url = format!("{sdk_url}/discover");
            let fetch = self
                .client
                .get(&discover_url)
                .header(reqwest::header::ACCEPT, DISCOVERY_V1)
                .timeout(DISCOVER_POLL_TIMEOUT)
                .send()
                .await;

            let resp = match fetch {
                Ok(r) => r,
                Err(e) => {
                    let st = self.targets.get_mut(&sdk_url).expect("target exists");
                    if !st.reported_offline {
                        st.reported_offline = true;
                        events.push(WatchEvent::Offline {
                            sdk_url,
                            reason: e.to_string(),
                        });
                    }
                    continue;
                }
            };

            if !resp.status().is_success() {
                let status = resp.status();
                let st = self.targets.get_mut(&sdk_url).expect("target exists");
                if !st.reported_offline {
                    st.reported_offline = true;
                    events.push(WatchEvent::Offline {
                        sdk_url,
                        reason: format!("GET /discover returned HTTP {}", status.as_u16()),
                    });
                }
                continue;
            }

            let body = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    let st = self.targets.get_mut(&sdk_url).expect("target exists");
                    if !st.reported_offline {
                        st.reported_offline = true;
                        events.push(WatchEvent::Offline {
                            sdk_url,
                            reason: e.to_string(),
                        });
                    }
                    continue;
                }
            };

            let hash: [u8; 32] = Sha256::digest(&body).into();
            let st = self.targets.get_mut(&sdk_url).expect("target exists");
            st.reported_offline = false;

            if st.last_hash == Some(hash) {
                continue;
            }

            let updated = st.last_hash.is_some();
            let reg_url = format!("{}/deployments", self.node_url);
            let reg = self
                .client
                .post(&reg_url)
                .timeout(REGISTER_TIMEOUT)
                .json(&serde_json::json!({ "uri": sdk_url }))
                .send()
                .await;

            match reg {
                Ok(r) if r.status().is_success() => {
                    let text = r.text().await.unwrap_or_default();
                    let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                    let deployment_id = parsed
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string();
                    let services = parsed
                        .get("services")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(String::from)
                                .collect()
                        })
                        .unwrap_or_default();

                    st.last_hash = Some(hash);
                    st.last_error = None;
                    events.push(WatchEvent::Registered {
                        sdk_url,
                        deployment_id,
                        services,
                        updated,
                    });
                }
                Ok(r) => {
                    let code = r.status().as_u16();
                    let body = r.text().await.unwrap_or_default();
                    let key = (code, body.clone());
                    if st.last_error.as_ref() != Some(&key) {
                        st.last_error = Some(key);
                        events.push(WatchEvent::RegisterFailed {
                            sdk_url,
                            status: code,
                            body,
                        });
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    let key = (0, msg.clone());
                    if st.last_error.as_ref() != Some(&key) {
                        st.last_error = Some(key);
                        events.push(WatchEvent::RegisterFailed {
                            sdk_url,
                            status: 0,
                            body: msg,
                        });
                    }
                }
            }
        }

        events
    }
}

/// Watches `GET /workers` on the local dev node and emits human-readable
/// `[dev] worker connected` / `[dev] worker disconnected` lines on transitions.
pub struct WorkerWatcher {
    workers_url: String,
    client: reqwest::Client,
    /// `worker_id -> (pool, revision)`
    online: BTreeMap<String, (String, Option<String>)>,
}

impl WorkerWatcher {
    pub fn new(node_url: impl Into<String>) -> Self {
        let base = node_url.into().trim_end_matches('/').to_string();
        Self {
            workers_url: format!("{base}/workers"),
            client: reqwest::Client::new(),
            online: BTreeMap::new(),
        }
    }

    /// Computes `[dev] worker connected/disconnected` log lines for a fresh snapshot.
    pub fn apply_snapshot(
        &mut self,
        next: BTreeMap<String, (String, Option<String>)>,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        for (id, (pool, rev)) in &next {
            if !self.online.contains_key(id) {
                let rev_suffix = rev
                    .as_deref()
                    .filter(|r| !r.is_empty())
                    .map(|r| format!(" revision={r}"))
                    .unwrap_or_default();
                lines.push(format!(
                    "[dev] worker connected: pool={pool} id={id}{rev_suffix}"
                ));
            }
        }
        for (id, (pool, _)) in &self.online {
            if !next.contains_key(id) {
                lines.push(format!("[dev] worker disconnected: pool={pool} id={id}"));
            }
        }
        self.online = next;
        lines
    }

    pub async fn poll_once(&mut self) -> Vec<String> {
        let Ok(resp) = self
            .client
            .get(&self.workers_url)
            .timeout(DISCOVER_POLL_TIMEOUT)
            .send()
            .await
        else {
            return Vec::new();
        };
        if !resp.status().is_success() {
            return Vec::new();
        }
        let Ok(val) = resp.json::<Value>().await else {
            return Vec::new();
        };
        let mut next = BTreeMap::new();
        if let Some(arr) = val.get("workers").and_then(Value::as_array) {
            for w in arr {
                let Some(id) = w.get("workerId").and_then(Value::as_str) else {
                    continue;
                };
                let pool = w
                    .get("pool")
                    .and_then(Value::as_str)
                    .unwrap_or("default")
                    .to_string();
                let rev = w.get("revision").and_then(Value::as_str).map(String::from);
                next.insert(id.to_string(), (pool, rev));
            }
        }
        self.apply_snapshot(next)
    }
}

/// Start the local development node, optionally run the SDK auto-discovery
/// watcher, and shut down cleanly on Ctrl+C (or SIGTERM on Unix).
pub async fn run_dev(opts: DevOptions) -> Result<(), String> {
    let (cfg, store_label) = build_node_config(&opts)?;
    let running = node::start(cfg)
        .await
        .map_err(|e| format!("failed to start dev node: {e}"))?;

    let base_url = running.url();
    println!("cairn dev running");
    println!("  API:     {base_url}");
    println!("  Console: {base_url}/ui/");
    println!("  Store:   {store_label}");
    if !opts.sdk_urls.is_empty() {
        println!(
            "  SDKs:    watching {} (every {} ms)",
            opts.sdk_urls.join(", "),
            opts.poll_interval.as_millis()
        );
    }
    println!("Press Ctrl+C to stop.");

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let mut worker_stop_rx = stop_tx.subscribe();
    let worker_handle = {
        let mut ww = WorkerWatcher::new(base_url.clone());
        tokio::spawn(async move {
            loop {
                for line in ww.poll_once().await {
                    println!("{line}");
                }
                tokio::select! {
                    _ = worker_stop_rx.changed() => break,
                    _ = tokio::time::sleep(WORKER_POLL_INTERVAL) => {}
                }
            }
        })
    };
    let watcher_handle = if opts.sdk_urls.is_empty() {
        None
    } else {
        let mut watcher = SdkWatcher::new(base_url.clone(), opts.sdk_urls.clone());
        let poll_interval = opts.poll_interval;
        Some(tokio::spawn(async move {
            loop {
                for ev in watcher.poll_once().await {
                    println!("{}", ev.format_line());
                }
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        }))
    };

    wait_for_shutdown_signal().await;
    println!("\n[dev] shutting down...");
    let _ = stop_tx.send(true);
    let _ = worker_handle.await;
    if let Some(handle) = watcher_handle {
        let _ = handle.await;
    }
    running.shutdown().await;
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = term {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_watcher_reports_connected_and_disconnected() {
        let mut ww = WorkerWatcher::new("http://127.0.0.1:8080");
        let mut snap1 = BTreeMap::new();
        snap1.insert(
            "w-1".to_string(),
            ("orders".to_string(), Some("sha-abc".to_string())),
        );
        let ev1 = ww.apply_snapshot(snap1.clone());
        assert_eq!(
            ev1,
            vec!["[dev] worker connected: pool=orders id=w-1 revision=sha-abc"]
        );
        assert!(ww.apply_snapshot(snap1).is_empty());
        let ev2 = ww.apply_snapshot(BTreeMap::new());
        assert_eq!(ev2, vec!["[dev] worker disconnected: pool=orders id=w-1"]);
    }
}
