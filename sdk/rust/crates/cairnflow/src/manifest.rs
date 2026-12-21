// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Discovery manifest v1 (`application/vnd.cairnflow.endpointmanifest.v1+json`,
//! docs/protocol-v1.md §3).

use std::time::Duration;

use serde_json::{Map, Value};

use crate::service::{HandlerOptions, ServiceDef};

pub const DISCOVERY_V1: &str = "application/vnd.cairnflow.endpointmanifest.v1+json";
pub const INVOCATION_V1: &str = "application/vnd.cairnflow.invocation.v1";

pub const MIN_PROTOCOL_VERSION: u32 = 1;
pub const MAX_PROTOCOL_VERSION: u32 = 6;
pub const REPLAY_DELTA_VERSION: u32 = 5;

const DEFAULT_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Debug, Default)]
pub struct ManifestOptions {
    pub bidi: bool,
    pub max_protocol_version: u32,
    pub request_identity: bool,
    pub compression: bool,
    pub replay_cache: bool,
}

/// Builds the discovery manifest JSON bytes matching TS, Python, and Go SDKs.
pub fn manifest_json(opts: &ManifestOptions, services: &[ServiceDef]) -> Vec<u8> {
    let max_wire = if opts.max_protocol_version == 0 {
        MAX_PROTOCOL_VERSION
    } else {
        opts.max_protocol_version
    };

    let mut root = Map::new();
    root.insert(
        "protocolMode".into(),
        Value::String(if opts.bidi {
            "BIDI_STREAM".into()
        } else {
            "REQUEST_RESPONSE".into()
        }),
    );
    root.insert(
        "minProtocolVersion".into(),
        Value::from(MIN_PROTOCOL_VERSION),
    );
    root.insert("maxProtocolVersion".into(), Value::from(max_wire));
    if opts.request_identity {
        root.insert("requestIdentity".into(), Value::String("v1".into()));
    }
    if opts.compression {
        root.insert("requestCompression".into(), Value::String("gzip".into()));
    }
    if opts.replay_cache && max_wire >= REPLAY_DELTA_VERSION {
        root.insert("replayCache".into(), Value::Bool(true));
    }

    let svc_list: Vec<Value> = services
        .iter()
        .map(|s| {
            let mut so = Map::new();
            so.insert("name".into(), Value::String(s.name.clone()));
            so.insert("ty".into(), Value::String(s.kind.as_manifest_str().into()));
            let inactivity = s
                .options
                .inactivity_timeout
                .filter(|d| !d.is_zero())
                .unwrap_or(DEFAULT_INACTIVITY_TIMEOUT);
            so.insert(
                "inactivityTimeout".into(),
                Value::from(inactivity.as_millis() as u64),
            );
            write_contract(&mut so, &s.options, true);

            let handlers: Vec<Value> = s
                .handlers
                .iter()
                .map(|h| {
                    let mut ho = Map::new();
                    ho.insert("name".into(), Value::String(h.name.clone()));
                    if let Some(ty) = h.kind.as_manifest_str() {
                        ho.insert("ty".into(), Value::String(ty.into()));
                    }
                    write_contract(&mut ho, &h.options, false);
                    Value::Object(ho)
                })
                .collect();
            so.insert("handlers".into(), Value::Array(handlers));
            Value::Object(so)
        })
        .collect();

    root.insert("services".into(), Value::Array(svc_list));
    serde_json::to_vec(&Value::Object(root)).expect("manifest JSON serialization cannot fail")
}

fn write_contract(obj: &mut Map<String, Value>, opts: &HandlerOptions, skip_inactivity: bool) {
    if !skip_inactivity {
        if let Some(d) = opts.inactivity_timeout.filter(|d| !d.is_zero()) {
            obj.insert(
                "inactivityTimeout".into(),
                Value::from(d.as_millis() as u64),
            );
        }
    }
    if let Some(d) = opts.journal_retention.filter(|d| !d.is_zero()) {
        obj.insert("journalRetention".into(), Value::from(d.as_millis() as u64));
    }
    if opts.runtime_trace {
        obj.insert("trace".into(), Value::String("runtime".into()));
    }
    if let Some(d) = opts.log_flush.filter(|d| !d.is_zero()) {
        obj.insert("logFlushMs".into(), Value::from(d.as_millis() as u64));
    }
    if let Some(ref r) = opts.retry_policy {
        if let Some(d) = r.initial_interval.filter(|d| !d.is_zero()) {
            obj.insert(
                "retryPolicyInitialInterval".into(),
                Value::from(d.as_millis() as u64),
            );
        }
        if let Some(d) = r.max_interval.filter(|d| !d.is_zero()) {
            obj.insert(
                "retryPolicyMaxInterval".into(),
                Value::from(d.as_millis() as u64),
            );
        }
        if let Some(f) = r.exponentiation_factor.filter(|&f| f > 0.0) {
            obj.insert("retryPolicyExponentiationFactor".into(), Value::from(f));
        }
        if let Some(n) = r.max_attempts.filter(|&n| n > 0) {
            obj.insert("retryPolicyMaxAttempts".into(), Value::from(n));
        }
        if let Some(on_max) = r.on_max_attempts {
            obj.insert(
                "retryPolicyOnMaxAttempts".into(),
                Value::String(on_max.as_manifest_str().into()),
            );
        }
    }
}
