// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Request identity verification (docs/protocol-v1.md §4, "Request identity").

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use ring::signature::{UnparsedPublicKey, ED25519};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const SCHEME_HEADER: &str = "x-cairn-signature-scheme";
pub const SCHEME_V1: &str = "v1";
pub const JWT_HEADER: &str = "x-cairn-jwt-v1";
pub const KID_PREFIX: &str = "publickeyv1_";
pub const DISCOVER_JTI: &str = "discover";

/// Default capacity of [`UsedTokens`].
pub const DEFAULT_USED_TOKENS: usize = 100_000;

/// Error returned when a request's identity does not verify.
/// Never contains the raw JWT token.
#[derive(Debug, Error, Clone, Eq, PartialEq)]
#[error("{reason}")]
pub struct IdentityError {
    pub reason: String,
}

impl IdentityError {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

/// Verified JWT claims.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IdentityClaims {
    pub aud: String,
    pub sub: String,
    pub iat: i64,
    pub nbf: i64,
    pub exp: i64,
    pub jti: String,
    pub kid: String,
    pub host: Option<String>,
    pub bsh: Option<String>,
}

/// Request attributes bound by the JWT claims.
#[derive(Clone, Debug, Default)]
pub struct BoundRequest<'a> {
    pub host: &'a str,
    pub trusted_hosts: &'a [String],
    pub body: Option<&'a [u8]>,
}

/// Trusted Ed25519 public keys (`publickeyv1_<base58>`). Safe for concurrent use.
#[derive(Clone, Debug)]
pub struct IdentityVerifier {
    keys: HashMap<String, [u8; 32]>,
}

impl IdentityVerifier {
    pub fn new<S: AsRef<str>>(kids: &[S]) -> Result<Self, IdentityError> {
        let mut keys = HashMap::with_capacity(kids.len());
        for kid in kids {
            let kid = kid.as_ref();
            let raw = kid
                .strip_prefix(KID_PREFIX)
                .and_then(base58_decode)
                .filter(|b| b.len() == 32)
                .ok_or_else(|| {
                    IdentityError::new(format!(
                        "identity keys: {kid:?} is not {KID_PREFIX}<base58 of 32 bytes>"
                    ))
                })?;
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&raw);
            keys.insert(kid.to_string(), arr);
        }
        if keys.is_empty() {
            return Err(IdentityError::new("identity keys: the list is empty"));
        }
        Ok(Self { keys })
    }

    /// Verifies scheme, JWT structure, kid, Ed25519 signature, `aud`, and `nbf..=exp`.
    pub fn verify<'a, F>(
        &self,
        header: F,
        path: &str,
        now_secs: i64,
    ) -> Result<IdentityClaims, IdentityError>
    where
        F: Fn(&str) -> Option<&'a str>,
    {
        if header(SCHEME_HEADER) != Some(SCHEME_V1) {
            return Err(IdentityError::new(format!(
                "missing {SCHEME_HEADER}: {SCHEME_V1}"
            )));
        }
        let token = header(JWT_HEADER)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| IdentityError::new(format!("missing {JWT_HEADER}")))?;
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err(IdentityError::new("JWT does not have three parts"));
        }
        let head_raw = b64url_decode_canonical(parts[0])
            .map_err(|_| IdentityError::new("JWT cannot be decoded"))?;
        let claims_raw = b64url_decode_canonical(parts[1])
            .map_err(|_| IdentityError::new("JWT cannot be decoded"))?;
        let sig = b64url_decode_canonical(parts[2])
            .map_err(|_| IdentityError::new("JWT cannot be decoded"))?;

        let head: serde_json::Value = serde_json::from_slice(&head_raw)
            .map_err(|_| IdentityError::new("JWT cannot be decoded"))?;
        let claims: serde_json::Value = serde_json::from_slice(&claims_raw)
            .map_err(|_| IdentityError::new("JWT cannot be decoded"))?;

        let head_obj = head
            .as_object()
            .ok_or_else(|| IdentityError::new("JWT cannot be decoded"))?;
        let claims_obj = claims
            .as_object()
            .ok_or_else(|| IdentityError::new("JWT cannot be decoded"))?;

        let alg = head_obj.get("alg").and_then(|v| v.as_str());
        let kid = head_obj.get("kid").and_then(|v| v.as_str());
        let (Some("EdDSA"), Some(kid)) = (alg, kid) else {
            return Err(IdentityError::new("JWT is not EdDSA with a kid"));
        };

        let key = self
            .keys
            .get(kid)
            .ok_or_else(|| IdentityError::new(format!("kid {kid} is not in the identity keys")))?;

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        UnparsedPublicKey::new(&ED25519, key)
            .verify(signing_input.as_bytes(), &sig)
            .map_err(|_| IdentityError::new("invalid signature"))?;

        let req_str = |k: &str| -> Result<String, IdentityError> {
            claims_obj
                .get(k)
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .ok_or_else(|| IdentityError::new(format!("claim {k} is missing")))
        };
        let req_i64 = |k: &str| -> Result<i64, IdentityError> {
            claims_obj
                .get(k)
                .and_then(|v| v.as_i64())
                .ok_or_else(|| IdentityError::new(format!("claim {k} is missing")))
        };
        let opt_str = |k: &str| -> Result<Option<String>, IdentityError> {
            match claims_obj.get(k) {
                None | Some(serde_json::Value::Null) => Ok(None),
                Some(v) => v
                    .as_str()
                    .map(|s| Some(s.to_string()))
                    .ok_or_else(|| IdentityError::new(format!("claim {k} is not a string"))),
            }
        };

        let aud = req_str("aud")?;
        let sub = req_str("sub")?;
        let iat = req_i64("iat")?;
        let nbf = req_i64("nbf")?;
        let exp = req_i64("exp")?;
        let jti = req_str("jti")?;
        let host = opt_str("host")?;
        let bsh = opt_str("bsh")?;

        if aud != path {
            return Err(IdentityError::new(format!("aud {aud} is not {path}")));
        }
        if now_secs < nbf || now_secs > exp {
            return Err(IdentityError::new("JWT is outside its nbf..exp window"));
        }

        Ok(IdentityClaims {
            aud,
            sub,
            iat,
            nbf,
            exp,
            jti,
            kid: kid.to_string(),
            host,
            bsh,
        })
    }

    /// Performs full verification: signature + path + time + `jti` + `host` + `bsh`.
    pub fn check<'a, F, J>(
        &self,
        header: F,
        path: &str,
        match_jti: J,
        bound: BoundRequest<'_>,
        now_secs: i64,
    ) -> Result<IdentityClaims, IdentityError>
    where
        F: Fn(&str) -> Option<&'a str>,
        J: FnOnce(&str) -> bool,
    {
        let claims = self.verify(header, path, now_secs)?;
        if !match_jti(&claims.jti) {
            return Err(IdentityError::new("jti does not match the request"));
        }
        if let Some(ref signed_host) = claims.host {
            let ok = if !bound.trusted_hosts.is_empty() {
                bound
                    .trusted_hosts
                    .iter()
                    .any(|h| h.eq_ignore_ascii_case(signed_host))
            } else if !bound.host.is_empty() {
                bound.host.eq_ignore_ascii_case(signed_host)
            } else {
                false
            };
            if !ok {
                return Err(IdentityError::new(format!(
                    "JWT was signed for host {signed_host}"
                )));
            }
        }
        if let (Some(ref signed_bsh), Some(body)) = (&claims.bsh, bound.body) {
            if body_hash(body) != *signed_bsh {
                return Err(IdentityError::new("body does not match the signed hash"));
            }
        }
        Ok(claims)
    }
}

/// Computes the expected `jti` for an invocation turn: `<hex(id)>:<retry_count>`.
pub fn expected_jti(invocation_id: &[u8], retry_count: u32) -> String {
    let mut s = String::with_capacity(invocation_id.len() * 2 + 12);
    for b in invocation_id {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s.push(':');
    s.push_str(&retry_count.to_string());
    s
}

/// Computes the `bsh` claim value: base64url(no pad) of `SHA-256(body)`.
pub fn body_hash(body: &[u8]) -> String {
    let sum = Sha256::digest(body);
    URL_SAFE_NO_PAD.encode(sum)
}

/// Formats a 32-byte Ed25519 public key into its `publickeyv1_<base58>` key id.
pub fn kid_from_public_key(pub_key: &[u8; 32]) -> String {
    format!("{KID_PREFIX}{}", base58_encode(pub_key))
}

/// Extracts the JWT signature part (third `.`-separated segment) for replay tracking.
pub fn jwt_signature_part(token: &str) -> Option<&str> {
    token.rsplit_once('.').map(|(_, sig)| sig)
}

pub fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn b64url_decode_canonical(s: &str) -> Result<Vec<u8>, ()> {
    if !s
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err(());
    }
    let decoded = URL_SAFE_NO_PAD.decode(s).map_err(|_| ())?;
    if URL_SAFE_NO_PAD.encode(&decoded) != s {
        return Err(());
    }
    Ok(decoded)
}

const B58_ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/// Decodes Bitcoin-alphabet Base58. Returns `None` on invalid characters.
pub fn base58_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    let zeros = bytes.iter().take_while(|&&b| b == b'1').count();
    let mut acc: Vec<u8> = Vec::new();
    for &b in &bytes[zeros..] {
        let mut carry = B58_ALPHABET.iter().position(|&c| c == b)? as u32;
        for slot in &mut acc {
            carry += (*slot as u32) * 58;
            *slot = (carry & 0xFF) as u8;
            carry >>= 8;
        }
        while carry > 0 {
            acc.push((carry & 0xFF) as u8);
            carry >>= 8;
        }
    }
    let mut out = vec![0u8; zeros + acc.len()];
    for (i, &b) in acc.iter().enumerate() {
        out[zeros + acc.len() - 1 - i] = b;
    }
    Some(out)
}

/// Encodes bytes using Bitcoin-alphabet Base58.
pub fn base58_encode(b: &[u8]) -> String {
    let zeros = b.iter().take_while(|&&x| x == 0).count();
    let mut digits: Vec<u8> = Vec::new();
    for &byte in &b[zeros..] {
        let mut carry = byte as u32;
        for d in &mut digits {
            carry += (*d as u32) << 8;
            *d = (carry % 58) as u8;
            carry /= 58;
        }
        while carry > 0 {
            digits.push((carry % 58) as u8);
            carry /= 58;
        }
    }
    let mut out = vec![b'1'; zeros + digits.len()];
    for (i, &d) in digits.iter().enumerate() {
        out[zeros + digits.len() - 1 - i] = B58_ALPHABET[d as usize];
    }
    String::from_utf8(out).expect("base58 alphabet is ASCII")
}

/// Bounded ledger preventing reuse of a single JWT to open multiple `BIDI_STREAM` streams.
#[derive(Debug)]
pub struct UsedTokens {
    max: usize,
    seen: Mutex<HashMap<String, i64>>,
}

impl UsedTokens {
    pub fn new(max: usize) -> Self {
        Self {
            max: if max == 0 { DEFAULT_USED_TOKENS } else { max },
            seen: Mutex::new(HashMap::new()),
        }
    }

    /// Claims `token` valid until `exp_secs`. Returns `false` if already claimed or full.
    pub fn claim(&self, token: &str, exp_secs: i64, now_secs: i64) -> bool {
        let mut seen = self.seen.lock().unwrap();
        if seen.contains_key(token) {
            return false;
        }
        if seen.len() >= self.max {
            seen.retain(|_, &mut exp| exp > now_secs);
            if seen.len() >= self.max {
                return false;
            }
        }
        seen.insert(token.to_string(), exp_secs);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOLDEN_KID: &str = "publickeyv1_3CPYZuphHAqFNsix9y91xhW8L6Cn9sTuL2tfTVDhZJdr";
    const GOLDEN_JWT: &str = concat!(
        "eyJhbGciOiJFZERTQSIsImtpZCI6InB1YmxpY2tleXYxXzNDUFladXBoSEFxRk5zaXg5eTkxeGhXOEw2Q245c1R1TDJ0ZlRWRGhaSmRyIiwidHlwIjoiSldUIn0",
        ".eyJhdWQiOiIvaW52b2tlL1MvaCIsImJzaCI6IlpUUDBpVUVFWDhCT1otdzdycVh0RzFwZHVMSDJWdXFWUGtpQ1o0OXR1ZzAiLCJleHAiOjE3MDAwMDAwNjAsImhvc3QiOiJzZGsuZXhhbXBsZTo4MDgwIiwiaWF0IjoxNzAwMDAwMDAwLCJqdGkiOiJhYjowIiwibmJmIjoxNjk5OTk5OTQwLCJub25jZSI6IloyOXNaR1Z1TFc1dmJtTmxMVEUyWWciLCJzdWIiOiJhY21lIn0",
        ".ye5aaOY8bgpblEegb7oSCNtv_Ue0Lx56LK40CuSZC9XaXOb9IwBKHxiLhzf2y3UQkNyjf2rHDErF4DBul47yAg"
    );
    const GOLDEN_NOW_SECS: i64 = 1_700_000_000;

    #[test]
    fn base58_roundtrip_and_invalid_chars() {
        assert_eq!(
            base58_decode("StV1DL6CwTryKyV").as_deref(),
            Some(b"hello world".as_slice())
        );
        assert_eq!(
            base58_decode("112").as_deref(),
            Some([0u8, 0, 1].as_slice())
        );
        assert_eq!(base58_decode("0OIl"), None);
        assert_eq!(base58_encode(b"hello world"), "StV1DL6CwTryKyV");
        for sample in [&[][..], &[0], &[0, 0, 1], b"hello world", &[0xff; 32]] {
            let encoded = base58_encode(sample);
            let decoded = base58_decode(&encoded).unwrap();
            assert_eq!(decoded, sample);
        }
    }

    #[test]
    fn golden_vector_verifies_identically_to_runtime() {
        let v = IdentityVerifier::new(&[GOLDEN_KID]).unwrap();
        let hdr = |name: &str| match name {
            SCHEME_HEADER => Some(SCHEME_V1),
            JWT_HEADER => Some(GOLDEN_JWT),
            _ => None,
        };
        let claims = v
            .check(
                hdr,
                "/invoke/S/h",
                |jti| jti == expected_jti(&[0xab], 0),
                BoundRequest {
                    host: "SDK.example:8080",
                    trusted_hosts: &[],
                    body: Some(b"golden-body"),
                },
                GOLDEN_NOW_SECS,
            )
            .expect("golden vector must verify");
        assert_eq!(claims.aud, "/invoke/S/h");
        assert_eq!(claims.sub, "acme");
        assert_eq!(claims.jti, "ab:0");
        assert_eq!(claims.kid, GOLDEN_KID);
        assert_eq!(claims.host.as_deref(), Some("sdk.example:8080"));
        assert_eq!(
            claims.bsh.as_deref(),
            Some(body_hash(b"golden-body").as_str())
        );

        // Wrong body hash rejected
        assert!(v
            .check(
                hdr,
                "/invoke/S/h",
                |jti| jti == "ab:0",
                BoundRequest {
                    host: "sdk.example:8080",
                    trusted_hosts: &[],
                    body: Some(b"tampered"),
                },
                GOLDEN_NOW_SECS,
            )
            .is_err());

        // Expired token rejected
        assert!(v.verify(hdr, "/invoke/S/h", GOLDEN_NOW_SECS + 61).is_err());
    }
}
