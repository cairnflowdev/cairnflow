// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! AWS Lambda Function URL / API Gateway HTTP API (payload format 2.0) adapter
//! (`REQUEST_RESPONSE` only, zero AWS SDK dependencies required).

use std::collections::HashMap;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use bytes::Bytes;
use http::header::{HeaderName, HeaderValue};
use http::{HeaderMap, Method};
use serde::{Deserialize, Serialize};

use crate::endpoint::{ConfigError, Endpoint, EndpointBody};

/// AWS Lambda HTTP API / Function URL event (payload format 2.0).
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LambdaHttpEvent {
    #[serde(default)]
    pub raw_path: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub is_base64_encoded: bool,
    #[serde(default)]
    pub request_context: LambdaRequestContext,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LambdaRequestContext {
    #[serde(default)]
    pub http: LambdaHttpMeta,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LambdaHttpMeta {
    #[serde(default)]
    pub method: String,
    #[serde(default)]
    pub path: String,
}

/// AWS Lambda HTTP API / Function URL response (payload format 2.0).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LambdaHttpResponse {
    pub status_code: u16,
    pub headers: HashMap<String, String>,
    pub body: String,
    pub is_base64_encoded: bool,
}

/// Adapter that serves an [`Endpoint`] inside an AWS Lambda function (`REQUEST_RESPONSE`).
#[derive(Clone)]
pub struct LambdaAdapter {
    endpoint: Endpoint,
}

impl LambdaAdapter {
    /// Creates a Lambda adapter. Returns [`ConfigError`] if the endpoint is configured for
    /// `BIDI_STREAM` (AWS Lambda HTTP API v2 only supports `REQUEST_RESPONSE`).
    pub fn try_new(endpoint: Endpoint) -> Result<Self, ConfigError> {
        if endpoint.is_bidi() {
            return Err(ConfigError(
                "AWS Lambda only supports REQUEST_RESPONSE; remove `.bidi(true)`".into(),
            ));
        }
        Ok(Self { endpoint })
    }

    /// Creates a Lambda adapter, panicking if the endpoint is configured for `BIDI_STREAM`.
    pub fn new(endpoint: Endpoint) -> Self {
        Self::try_new(endpoint).expect("invalid Lambda endpoint configuration")
    }

    pub async fn handle(&self, event: LambdaHttpEvent) -> LambdaHttpResponse {
        let method_str = if !event.request_context.http.method.is_empty() {
            event.request_context.http.method.as_str()
        } else {
            "GET"
        };
        let method = Method::from_bytes(method_str.as_bytes()).unwrap_or(Method::GET);
        let path = if !event.raw_path.is_empty() {
            event.raw_path.as_str()
        } else {
            event.request_context.http.path.as_str()
        };

        let mut headers = HeaderMap::new();
        for (k, v) in &event.headers {
            if let (Ok(name), Ok(val)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                headers.insert(name, val);
            }
        }

        let body_bytes = match event.body {
            None => Bytes::new(),
            Some(ref s) if event.is_base64_encoded => match STANDARD.decode(s) {
                Ok(decoded) => Bytes::from(decoded),
                Err(_) => {
                    return LambdaHttpResponse {
                        status_code: 400,
                        headers: HashMap::from([(
                            "content-type".to_string(),
                            "text/plain; charset=utf-8".to_string(),
                        )]),
                        body: "invalid base64 request body".to_string(),
                        is_base64_encoded: false,
                    };
                }
            },
            Some(ref s) => Bytes::from(s.clone().into_bytes()),
        };

        let resp = self
            .endpoint
            .handle_buffered(&method, path, &headers, body_bytes)
            .await;

        let status_code = resp.status().as_u16();
        let mut resp_headers = HashMap::new();
        for (k, v) in resp.headers() {
            if let Ok(s) = v.to_str() {
                resp_headers.insert(k.as_str().to_string(), s.to_string());
            }
        }

        let raw_bytes = match resp.into_body() {
            EndpointBody::Full(b) => b,
            EndpointBody::Stream(_) => Bytes::new(),
        };

        let content_type = resp_headers
            .get("content-type")
            .map(|s| {
                s.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            })
            .unwrap_or_default();
        let is_encoded = resp_headers
            .get("content-encoding")
            .is_some_and(|v| !v.is_empty() && !v.eq_ignore_ascii_case("identity"));
        let is_text = !is_encoded
            && (content_type == crate::manifest::DISCOVERY_V1
                || content_type.starts_with("text/")
                || content_type == "application/json"
                || content_type.ends_with("+json"));
        if is_text {
            LambdaHttpResponse {
                status_code,
                headers: resp_headers,
                body: String::from_utf8_lossy(&raw_bytes).into_owned(),
                is_base64_encoded: false,
            }
        } else {
            LambdaHttpResponse {
                status_code,
                headers: resp_headers,
                body: STANDARD.encode(&raw_bytes),
                is_base64_encoded: true,
            }
        }
    }
}
