// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! **Remote scans**.
//!
//! The node that receives the query coordinates: ranges open on it are read
//! through read handles; ranges led by another node go through one
//! [`RemoteScan`] per node (in the server: `POST /internal/query/scan`, HMAC
//! signed, tenant in the signed body). The remote node runs **exactly the same
//! leaf code** ([`serve`]) on its ranges — choose the stream, stop at `fetch`,
//! read the extra projected columns, sort in the declared order — then returns
//! rows; the coordinating node merges, re-sorts and cuts at `fetch`.
//!
//! [`ScanRequest`] carries the **name + version of the path's index
//! descriptor**: a remote node whose descriptor has a different version
//! (rolling upgrade) scans metadata + warning `indexing`. A remote node that
//! does not answer ⇒ warning `partial` for all its ranges; a remote node over
//! the read cap ⇒ the whole query fails with `query_budget`.

use {
    crate::{
        ctx::{QueryCtx, TenantScope, Warning},
        filter::Pred,
        invocation::{self, Order},
        QueryError,
    },
    cairn_store::{query_index::Class, range_read::RangeReadHandle},
    serde::{Deserialize, Serialize},
};

/// Version of the `ScanRequest`/`ScanResponse` body (JSON / binary).
pub const WIRE_VERSION: u32 = 1;

/// Content-Type for the compact binary encoding of [`ScanResponse`].
/// Peers negotiate it via `Accept: application/x-cairn-query-bin` and fall back
/// transparently to JSON for older nodes during rolling upgrades.
pub const BIN_CONTENT_TYPE: &str = "application/x-cairn-query-bin";

const BIN_MAGIC: &[u8; 4] = b"CFQR";
const BIN_FORMAT_V1: u8 = 1;

/// Scan path of a remote request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WirePath {
    Point,
    /// Scan the metadata table (fallback).
    Meta,
    Index {
        name: String,
        version: u16,
    },
}

/// The table scanned.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "table", rename_all = "snake_case")]
pub enum Scan {
    Invocation {
        pred: Box<Pred>,
        order: Order,
        path: WirePath,
        fetch: Option<usize>,
        projection: Vec<usize>,
    },
    Counts,
    /// `sys_artifact_bytes`. An old-version node does not know this tag ⇒
    /// error ⇒ its ranges are `partial` (missing from the total — the soft cap
    /// lets it through), with no change to `WIRE_VERSION`.
    ArtifactBytes,
    /// A table by key ([`crate::keyed`]): table name and key values.
    Keyed {
        name: String,
        args: crate::keyed::Args,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScanRequest {
    pub v: u32,
    /// `None` = every tenant (`cluster-admin`).
    pub tenant: Option<String>,
    /// Ranges the remote node must scan (by the coordinating node's routing table).
    pub ranges: Vec<u32>,
    /// Read units the query has left.
    pub read_budget: u64,
    pub scan: Scan,
}

impl ScanRequest {
    pub(crate) fn new(ctx: &QueryCtx, ranges: &[u32], scan: Scan) -> Self {
        Self {
            v: WIRE_VERSION,
            tenant: match &ctx.tenant {
                TenantScope::All => None,
                TenantScope::One(t) => Some(t.clone()),
            },
            ranges: ranges.to_vec(),
            read_budget: ctx.read_budget.saturating_sub(ctx.stats.units()),
            scan,
        }
    }
}

/// One counter group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireCount {
    pub tenant: String,
    pub service: String,
    pub handler: String,
    pub class: String,
    pub root: bool,
    pub n: u64,
}

/// Live artifact bytes of one tenant on the remote node's ranges.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireArtifactBytes {
    pub tenant: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScanResponse {
    pub v: u32,
    #[serde(default)]
    pub rows: Vec<invocation::WireRow>,
    #[serde(default)]
    pub counts: Vec<WireCount>,
    /// `sys_artifact_bytes`.
    #[serde(default)]
    pub artifact_bytes: Vec<WireArtifactBytes>,
    /// Rows of a table by key.
    #[serde(default)]
    pub cells: Vec<Vec<crate::keyed::Cell>>,
    #[serde(default)]
    pub warnings: Vec<Warning>,
    /// Read units the remote node used.
    pub read: u64,
}

/// Another node holding some of the query's ranges.
#[async_trait::async_trait]
pub trait RemoteScan: Send + Sync {
    /// Node name — for warnings.
    fn node(&self) -> &str;
    /// Ranges this node leads by the coordinating node's routing table.
    fn ranges(&self) -> &[u32];
    /// Optional `(range_id, start_pk, end_pk)` bounds of the ranges this remote leads,
    /// enabling single-owner partition-key routing for point/keyed queries. Empty means
    /// unknown (fall back to broadcasting to every range in [`Self::ranges`]).
    fn range_spans(&self) -> &[(u32, u64, u64)] {
        &[]
    }
    /// Send the request. `Err(Budget)` ⇒ the whole query is over the cap; any
    /// other error ⇒ this node's ranges are `partial`.
    async fn scan(&self, req: ScanRequest) -> Result<ScanResponse, QueryError>;
}

/// Send `scan` to every remote node in parallel; merge warnings and read units
/// into `ctx`. Returns the responses of the nodes that answered.
pub(crate) async fn fan_out(
    ctx: &QueryCtx,
    scan: impl Fn() -> Scan,
) -> Result<Vec<ScanResponse>, QueryError> {
    fan_out_pks(ctx, None, scan).await
}

/// Like [`fan_out`], but when `pks` is `Some(target_pks)` skips remote nodes (and
/// remote ranges) whose known [`RemoteScan::range_spans`] do not contain any target
/// partition key — avoiding cluster-wide broadcasts on point/entity queries.
pub(crate) async fn fan_out_pks(
    ctx: &QueryCtx,
    pks: Option<&[u64]>,
    scan: impl Fn() -> Scan,
) -> Result<Vec<ScanResponse>, QueryError> {
    let mut asks = Vec::new();
    for r in &ctx.remotes {
        let target_ranges: Vec<u32> = match pks {
            Some(target_pks)
                if !r.range_spans().is_empty() && r.range_spans().len() == r.ranges().len() =>
            {
                r.range_spans()
                    .iter()
                    .filter(|&&(_, start, end)| {
                        target_pks.iter().any(|&pk| pk >= start && pk <= end)
                    })
                    .map(|&(id, _, _)| id)
                    .collect()
            }
            _ => r.ranges().to_vec(),
        };
        if target_ranges.is_empty() {
            continue;
        }
        let req = ScanRequest::new(ctx, &target_ranges, scan());
        asks.push(async move { (r, target_ranges, r.scan(req).await) });
    }
    let mut out = Vec::new();
    for (r, target_ranges, res) in futures::future::join_all(asks).await {
        match res {
            Ok(resp) => {
                for w in &resp.warnings {
                    ctx.warn(w.range, w.reason.clone());
                }
                ctx.charge(resp.read, 0)?;
                out.push(resp);
            }
            Err(e @ QueryError::Budget(_)) => return Err(e),
            Err(e) => {
                for range in target_ranges {
                    ctx.warn_partial(Some(range), &format_args!("node {}: {e}", r.node()));
                }
            }
        }
    }
    Ok(out)
}

/// Remote-node side: run `req` on its local read handles.
pub async fn serve(
    handles: Vec<RangeReadHandle>,
    req: ScanRequest,
) -> Result<ScanResponse, QueryError> {
    let budget = req.read_budget;
    serve_inner(handles, req, None, budget).await.0
}

/// Coordinating-node side for isolated queries: run `req` on local read handles
/// while sharing `shared_units` against `total_budget` across concurrent local
/// scans. Returns `(result, charged_units)` where `charged_units` is the exact
/// number of units this call added to `shared_units` (even on `Err(Budget)`),
/// so a sliced local scan can roll back its partial charge before retrying
/// exclusively once concurrent remote reservations settle.
pub async fn serve_shared(
    handles: Vec<RangeReadHandle>,
    req: ScanRequest,
    shared_units: std::sync::Arc<std::sync::atomic::AtomicU64>,
    total_budget: u64,
) -> (Result<ScanResponse, QueryError>, u64) {
    serve_inner(handles, req, Some(shared_units), total_budget).await
}

async fn serve_inner(
    handles: Vec<RangeReadHandle>,
    req: ScanRequest,
    shared_units: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    read_budget: u64,
) -> (Result<ScanResponse, QueryError>, u64) {
    if req.v != WIRE_VERSION {
        return (
            Err(QueryError::Internal(format!(
                "unknown ScanRequest v{} (known: v{WIRE_VERSION})",
                req.v
            ))),
            0,
        );
    }
    let tenant = match req.tenant {
        None => TenantScope::All,
        Some(t) => TenantScope::One(t),
    };
    let mut mine = Vec::new();
    let mut ctx_warn = Vec::new();
    for r in &req.ranges {
        match handles.iter().find(|h| h.range().id.0 == *r) {
            Some(h) => mine.push(h.clone()),
            None => ctx_warn.push(*r),
        }
    }
    let mut ctx = QueryCtx::new(tenant, mine);
    ctx.read_budget = read_budget;
    ctx.shared_units = shared_units;
    for r in ctx_warn {
        ctx.warn(
            Some(r),
            "partial: the range is no longer open on the asked node",
        );
    }
    let mut resp = ScanResponse {
        v: WIRE_VERSION,
        ..Default::default()
    };
    let run_res: Result<(), QueryError> = async {
        match req.scan {
            Scan::Counts => {
                for (k, n) in crate::counts::local_sums(&ctx) {
                    resp.counts.push(WireCount {
                        tenant: k.0,
                        service: k.1,
                        handler: k.2,
                        class: k.3.to_string(),
                        root: k.4,
                        n,
                    });
                }
            }
            Scan::ArtifactBytes => {
                for (tenant, bytes) in crate::artifact_bytes::local_sums(&ctx) {
                    resp.artifact_bytes
                        .push(WireArtifactBytes { tenant, bytes });
                }
            }
            Scan::Keyed { name, args } => {
                let spec = crate::keyed::spec(&name)
                    .ok_or_else(|| QueryError::Internal(format!("no table {name}")))?;
                resp.cells = crate::keyed::local(&ctx, spec, &args).await?;
            }
            Scan::Invocation {
                pred,
                order,
                path,
                fetch,
                projection,
            } => {
                resp.rows =
                    invocation::serve_rows(&ctx, *pred, order, path, fetch, projection).await?;
            }
        }
        Ok(())
    }
    .await;
    let charged = ctx.stats.units();
    match run_res {
        Ok(()) => {
            resp.warnings = ctx.warnings();
            resp.read = charged;
            (Ok(resp), charged)
        }
        Err(e) => (Err(e), charged),
    }
}

/// `Class` by its wire name — `cairn-store` does not depend on serde.
pub(crate) mod class_names {
    use {
        super::Class,
        serde::{Deserialize, Deserializer, Serialize, Serializer},
    };

    pub fn serialize<S: Serializer>(v: &Option<Vec<Class>>, s: S) -> Result<S::Ok, S::Error> {
        v.as_ref()
            .map(|cs| cs.iter().map(|c| c.name()).collect::<Vec<_>>())
            .serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<Class>>, D::Error> {
        let names = Option::<Vec<String>>::deserialize(d)?;
        names
            .map(|ns| {
                ns.iter()
                    .map(|n| {
                        Class::from_name(n)
                            .ok_or_else(|| serde::de::Error::custom(format!("unknown class {n:?}")))
                    })
                    .collect()
            })
            .transpose()
    }
}

/// Compact bounds-checked binary encoding for [`ScanResponse`].
pub(crate) mod bin {
    pub fn put_u8(out: &mut Vec<u8>, v: u8) {
        out.push(v);
    }
    pub fn put_u32(out: &mut Vec<u8>, v: u32) {
        out.extend_from_slice(&v.to_le_bytes());
    }
    pub fn put_u64(out: &mut Vec<u8>, v: u64) {
        out.extend_from_slice(&v.to_le_bytes());
    }
    pub fn put_i64(out: &mut Vec<u8>, v: i64) {
        out.extend_from_slice(&v.to_le_bytes());
    }
    pub fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
        put_u32(out, b.len() as u32);
        out.extend_from_slice(b);
    }
    pub fn put_str(out: &mut Vec<u8>, s: &str) {
        put_bytes(out, s.as_bytes());
    }
    pub fn put_opt_str(out: &mut Vec<u8>, s: Option<&str>) {
        match s {
            Some(v) => {
                put_u8(out, 1);
                put_str(out, v);
            }
            None => put_u8(out, 0),
        }
    }

    pub struct Reader<'a>(&'a [u8]);

    impl<'a> Reader<'a> {
        pub fn new(b: &'a [u8]) -> Self {
            Self(b)
        }
        pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
            let (head, tail) = self.0.split_at_checked(n)?;
            self.0 = tail;
            Some(head)
        }
        pub fn u8(&mut self) -> Option<u8> {
            Some(self.take(1)?[0])
        }
        pub fn u32(&mut self) -> Option<u32> {
            Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
        }
        pub fn u64(&mut self) -> Option<u64> {
            Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
        }
        pub fn i64(&mut self) -> Option<i64> {
            Some(i64::from_le_bytes(self.take(8)?.try_into().ok()?))
        }
        pub fn bytes(&mut self) -> Option<&'a [u8]> {
            let n = self.u32()? as usize;
            self.take(n)
        }
        pub fn str(&mut self) -> Option<String> {
            std::str::from_utf8(self.bytes()?).ok().map(str::to_owned)
        }
        pub fn opt_str(&mut self) -> Option<Option<String>> {
            match self.u8()? {
                0 => Ok(None),
                1 => Ok(Some(self.str()?)),
                _ => Err(()),
            }
            .ok()
        }
        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }
    }
}

impl ScanResponse {
    /// Encodes `self` into the compact binary wire format ([`BIN_CONTENT_TYPE`]).
    pub fn encode_bin(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            64 + self.rows.len() * 128 + self.cells.len() * 64 + self.counts.len() * 64,
        );
        out.extend_from_slice(BIN_MAGIC);
        bin::put_u8(&mut out, BIN_FORMAT_V1);
        bin::put_u32(&mut out, self.v);
        bin::put_u64(&mut out, self.read);
        bin::put_u32(&mut out, self.warnings.len() as u32);
        for w in &self.warnings {
            match w.range {
                Some(r) => {
                    bin::put_u8(&mut out, 1);
                    bin::put_u32(&mut out, r);
                }
                None => bin::put_u8(&mut out, 0),
            }
            bin::put_str(&mut out, &w.reason);
        }
        bin::put_u32(&mut out, self.counts.len() as u32);
        for c in &self.counts {
            bin::put_str(&mut out, &c.tenant);
            bin::put_str(&mut out, &c.service);
            bin::put_str(&mut out, &c.handler);
            bin::put_str(&mut out, &c.class);
            bin::put_u8(&mut out, u8::from(c.root));
            bin::put_u64(&mut out, c.n);
        }
        bin::put_u32(&mut out, self.artifact_bytes.len() as u32);
        for a in &self.artifact_bytes {
            bin::put_str(&mut out, &a.tenant);
            bin::put_u64(&mut out, a.bytes);
        }
        bin::put_u32(&mut out, self.rows.len() as u32);
        for r in &self.rows {
            r.encode_bin(&mut out);
        }
        bin::put_u32(&mut out, self.cells.len() as u32);
        for row in &self.cells {
            bin::put_u32(&mut out, row.len() as u32);
            for cell in row {
                cell.encode_bin(&mut out);
            }
        }
        out
    }

    /// Decodes a [`ScanResponse`] from [`Self::encode_bin`]. Returns `None` on malformed input.
    pub fn decode_bin(raw: &[u8]) -> Option<Self> {
        let mut r = bin::Reader::new(raw);
        if r.take(4)? != BIN_MAGIC || r.u8()? != BIN_FORMAT_V1 {
            return None;
        }
        let v = r.u32()?;
        let read = r.u64()?;
        let nw = r.u32()? as usize;
        let mut warnings = Vec::with_capacity(nw.min(1024));
        for _ in 0..nw {
            let range = match r.u8()? {
                0 => None,
                1 => Some(r.u32()?),
                _ => return None,
            };
            let reason = r.str()?;
            warnings.push(Warning { range, reason });
        }
        let nc = r.u32()? as usize;
        let mut counts = Vec::with_capacity(nc.min(1024));
        for _ in 0..nc {
            counts.push(WireCount {
                tenant: r.str()?,
                service: r.str()?,
                handler: r.str()?,
                class: r.str()?,
                root: r.u8()? != 0,
                n: r.u64()?,
            });
        }
        let na = r.u32()? as usize;
        let mut artifact_bytes = Vec::with_capacity(na.min(1024));
        for _ in 0..na {
            artifact_bytes.push(WireArtifactBytes {
                tenant: r.str()?,
                bytes: r.u64()?,
            });
        }
        let nr = r.u32()? as usize;
        let mut rows = Vec::with_capacity(nr.min(4096));
        for _ in 0..nr {
            rows.push(invocation::WireRow::decode_bin(&mut r)?);
        }
        let ncells = r.u32()? as usize;
        let mut cells = Vec::with_capacity(ncells.min(4096));
        for _ in 0..ncells {
            let ncols = r.u32()? as usize;
            let mut row = Vec::with_capacity(ncols.min(64));
            for _ in 0..ncols {
                row.push(crate::keyed::Cell::decode_bin(&mut r)?);
            }
            cells.push(row);
        }
        if !r.is_empty() {
            return None;
        }
        Some(Self {
            v,
            rows,
            counts,
            artifact_bytes,
            cells,
            warnings,
            read,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bin_wire_round_trips_and_rejects_truncation() {
        let resp = ScanResponse {
            v: WIRE_VERSION,
            rows: Vec::new(),
            counts: vec![WireCount {
                tenant: "acme".into(),
                service: "Echo".into(),
                handler: "go".into(),
                class: "completed".into(),
                root: true,
                n: 42,
            }],
            artifact_bytes: vec![WireArtifactBytes {
                tenant: "acme".into(),
                bytes: 12345,
            }],
            cells: vec![vec![
                crate::keyed::Cell::Str("hello".into()),
                crate::keyed::Cell::Int(-7),
                crate::keyed::Cell::Bool(true),
                crate::keyed::Cell::Null,
            ]],
            warnings: vec![Warning {
                range: Some(3),
                reason: "indexing".into(),
            }],
            read: 99,
        };
        let encoded = resp.encode_bin();
        let decoded = ScanResponse::decode_bin(&encoded).expect("valid binary ScanResponse");
        assert_eq!(decoded.v, resp.v);
        assert_eq!(decoded.read, resp.read);
        assert_eq!(decoded.counts, resp.counts);
        assert_eq!(decoded.artifact_bytes, resp.artifact_bytes);
        assert_eq!(decoded.cells, resp.cells);
        assert_eq!(decoded.warnings, resp.warnings);
        // Every prefix truncation must fail cleanly with `None` (never panic).
        for cut in 0..encoded.len() {
            assert!(
                ScanResponse::decode_bin(&encoded[..cut]).is_none(),
                "truncated at {cut} decoded unexpectedly"
            );
        }
    }

    #[tokio::test]
    async fn fan_out_pks_falls_back_on_partial_spans_and_prunes_on_complete_spans() {
        struct MockRemote {
            name: &'static str,
            ranges: Vec<u32>,
            spans: Vec<(u32, u64, u64)>,
            seen: std::sync::Mutex<Vec<Vec<u32>>>,
        }
        #[async_trait::async_trait]
        impl RemoteScan for MockRemote {
            fn node(&self) -> &str {
                self.name
            }
            fn ranges(&self) -> &[u32] {
                &self.ranges
            }
            fn range_spans(&self) -> &[(u32, u64, u64)] {
                &self.spans
            }
            async fn scan(&self, req: ScanRequest) -> Result<ScanResponse, QueryError> {
                self.seen.lock().unwrap().push(req.ranges);
                Ok(ScanResponse {
                    v: WIRE_VERSION,
                    rows: Vec::new(),
                    counts: Vec::new(),
                    artifact_bytes: Vec::new(),
                    cells: Vec::new(),
                    warnings: Vec::new(),
                    read: 0,
                })
            }
        }

        let complete = std::sync::Arc::new(MockRemote {
            name: "complete",
            ranges: vec![0, 1],
            spans: vec![(0, 0, 100), (1, 101, 200)],
            seen: std::sync::Mutex::new(Vec::new()),
        });
        // Partial spans (missing range 3): `fan_out_pks` must NOT drop range 3.
        let partial = std::sync::Arc::new(MockRemote {
            name: "partial",
            ranges: vec![2, 3],
            spans: vec![(2, 201, 300)],
            seen: std::sync::Mutex::new(Vec::new()),
        });
        let ctx = QueryCtx::new(TenantScope::All, Vec::new()).with_remotes(vec![
            std::sync::Arc::clone(&complete) as std::sync::Arc<dyn RemoteScan>,
            std::sync::Arc::clone(&partial) as std::sync::Arc<dyn RemoteScan>,
        ]);
        fan_out_pks(&ctx, Some(&[150]), || Scan::Counts)
            .await
            .expect("fan_out_pks succeeds");

        assert_eq!(
            *complete.seen.lock().unwrap(),
            vec![vec![1]],
            "complete range_spans should prune to the single matching range"
        );
        assert_eq!(
            *partial.seen.lock().unwrap(),
            vec![vec![2, 3]],
            "partial range_spans must fall back to scanning all ranges of the remote"
        );
    }
}
