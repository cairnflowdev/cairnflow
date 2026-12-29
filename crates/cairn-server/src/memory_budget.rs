// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Unified node-wide RAM budget (`--memory-budget`).
//!
//! Splits a single operator-supplied (or `auto`-detected at 70% of cgroup/host RAM)
//! memory budget across the node's seven bounded caches and scales
//! `DEFAULT_MAX_CONCURRENT_TURNS` safely by machine size so small 1 GiB SaaS beta
//! nodes never OOM while larger 4–8+ GiB nodes unlock higher turn concurrency.

/// Minimum accepted `--memory-budget` (128 MiB) so no cache slice collapses to zero.
pub const MIN_MEMORY_BUDGET_BYTES: u64 = 128 << 20;

/// Fraction of detected host/cgroup RAM used by `--memory-budget auto`: 70%.
pub const AUTO_RAM_PERCENT: u64 = 70;

/// Unified node-wide memory budget partitioned across all 7 RAM-bounded subsystems:
///
/// | Subsystem | Share |
/// |---|---:|
/// | SlateDB shared Foyer cache (block + SST metadata) | 40% |
/// | Replay RAM budget (`ReplayBudget::NODE`) | 20% |
/// | StreamHub RAM (`StreamConfig::node_ram`) | 10% |
/// | Shared `ArtifactCache` | 10% |
/// | Shared `ValueStore` segment cache | 10% |
/// | Shared `QueueChunkCache` | 5% |
/// | Node-wide unflushed memtable budget | 5% |
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryBudget {
    pub total_bytes: u64,
    pub db_cache_bytes: u64,
    pub replay_ram_bytes: u64,
    pub stream_ram_bytes: u64,
    pub artifact_cache_bytes: u64,
    pub value_cache_bytes: u64,
    pub queue_cache_bytes: u64,
    pub unflushed_memtable_bytes: u64,
}

impl MemoryBudget {
    /// Partitions `total_bytes` across the seven caches (clamping `total_bytes` to at
    /// least [`MIN_MEMORY_BUDGET_BYTES`]).
    pub fn from_bytes(total_bytes: u64) -> Self {
        let total = total_bytes.max(MIN_MEMORY_BUDGET_BYTES);
        let pct = |p: u64| ((u128::from(total) * u128::from(p)) / 100) as u64;
        let replay_ram_bytes = pct(20);
        let stream_ram_bytes = pct(10);
        let artifact_cache_bytes = pct(10);
        let value_cache_bytes = pct(10);
        let queue_cache_bytes = pct(5);
        let unflushed_memtable_bytes = pct(5);
        // Assign any sub-100-byte integer-division remainder to the primary DB cache so
        // the seven slices always sum to `total_bytes` exactly.
        let db_cache_bytes = total.saturating_sub(
            replay_ram_bytes
                + stream_ram_bytes
                + artifact_cache_bytes
                + value_cache_bytes
                + queue_cache_bytes
                + unflushed_memtable_bytes,
        );
        Self {
            total_bytes: total,
            db_cache_bytes,
            replay_ram_bytes,
            stream_ram_bytes,
            artifact_cache_bytes,
            value_cache_bytes,
            queue_cache_bytes,
            unflushed_memtable_bytes,
        }
    }

    /// Auto-detects container cgroup / host RAM and returns a budget at 70% of it
    /// (falling back to 1 GiB if OS memory reporting returns 0).
    pub fn auto() -> Self {
        let detected = detect_available_ram_bytes().unwrap_or(1 << 30);
        let target = ((u128::from(detected) * u128::from(AUTO_RAM_PERCENT)) / 100) as u64;
        Self::from_bytes(target.max(MIN_MEMORY_BUDGET_BYTES))
    }

    /// Per-range `Settings::max_unflushed_bytes` derived from the 5% node-wide
    /// unflushed memtable share and the expected number of active ranges on this node,
    /// clamped to `[8 MiB, 128 MiB]`.
    pub fn per_range_max_unflushed_bytes(&self, expected_ranges: usize) -> u64 {
        let n = (expected_ranges.max(1)) as u64;
        (self.unflushed_memtable_bytes / n).clamp(8 << 20, 128 << 20)
    }

    /// Safe default `max_concurrent_turns` scaled by the node's memory budget:
    /// - `<= 1.5 GiB` (small beta / 1 GiB containers): `32` (8/tenant under `--profile saas`)
    /// - `(1.5 GiB, 4 GiB)`: `64` (16/tenant)
    /// - `[4 GiB, 8 GiB)`: `128` (32/tenant)
    /// - `>= 8 GiB`: `256` (64/tenant)
    pub fn recommended_max_concurrent_turns(&self) -> usize {
        const GIB: u64 = 1 << 30;
        if self.total_bytes <= GIB + (GIB / 2) {
            32
        } else if self.total_bytes < 4 * GIB {
            64
        } else if self.total_bytes < 8 * GIB {
            128
        } else {
            256
        }
    }
}

/// Parses `--memory-budget` values: `"auto"` or a byte count with optional binary/decimal
/// suffix (`K`/`KiB`/`KB`, `M`/`MiB`/`MB`, `G`/`GiB`/`GB`, case-insensitive).
pub fn parse_memory_budget(raw: &str) -> Result<MemoryBudget, String> {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("auto") {
        return Ok(MemoryBudget::auto());
    }
    let bytes = parse_size_bytes(s)?;
    if bytes < MIN_MEMORY_BUDGET_BYTES {
        return Err(format!(
            "memory budget {raw:?} is below the minimum of {} MiB",
            MIN_MEMORY_BUDGET_BYTES >> 20
        ));
    }
    Ok(MemoryBudget::from_bytes(bytes))
}

/// Parses an unsigned byte size such as `"1GiB"`, `"1.5G"`, `"512MiB"`, or `"1073741824"`.
pub fn parse_size_bytes(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("empty memory size".into());
    }
    let split = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num_str, unit_raw) = s.split_at(split);
    if num_str.is_empty() {
        return Err(format!("invalid memory size {raw:?}"));
    }
    let unit = unit_raw.trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        "g" | "gb" | "gib" => 1 << 30,
        "t" | "tb" | "tib" => 1 << 40,
        _ => {
            return Err(format!(
            "invalid memory size unit {unit_raw:?} in {raw:?} (expected B, KiB, MiB, GiB, or auto)"
        ))
        }
    };
    if num_str.contains('.') {
        let f: f64 = num_str
            .parse()
            .map_err(|_| format!("invalid memory size {raw:?}"))?;
        if !f.is_finite() || f <= 0.0 {
            return Err(format!("invalid memory size {raw:?}"));
        }
        let val = f * (mult as f64);
        if val < 1.0 {
            return Err(format!("memory size {raw:?} must be at least 1 byte"));
        }
        if val >= (u64::MAX as f64) {
            return Err(format!("memory size {raw:?} overflows u64"));
        }
        Ok(val as u64)
    } else {
        let n: u64 = num_str
            .parse()
            .map_err(|_| format!("invalid memory size {raw:?}"))?;
        if n == 0 {
            return Err(format!("memory size {raw:?} must be greater than zero"));
        }
        n.checked_mul(mult)
            .ok_or_else(|| format!("memory size {raw:?} overflows u64"))
    }
}

/// Detects the effective RAM available to this process (respecting Linux cgroup v2/v1
/// memory caps when running in a container, falling back to host physical RAM).
pub fn detect_available_ram_bytes() -> Option<u64> {
    use sysinfo::{MemoryRefreshKind, RefreshKind, System};
    let sys = System::new_with_specifics(
        RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
    );
    let host = sys.total_memory();
    let cgroup = sys
        .cgroup_limits()
        .map(|c| c.total_memory)
        .filter(|&b| b > 0 && b < (1u64 << 60));
    match (cgroup, host) {
        (Some(cg), h) if h > 0 => Some(cg.min(h)),
        (Some(cg), _) => Some(cg),
        (None, h) if h > 0 => Some(h),
        (None, _) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proportions_sum_to_total_budget() {
        let b = MemoryBudget::from_bytes(2 << 30); // 2 GiB
        let sum = b.db_cache_bytes
            + b.replay_ram_bytes
            + b.stream_ram_bytes
            + b.artifact_cache_bytes
            + b.value_cache_bytes
            + b.queue_cache_bytes
            + b.unflushed_memtable_bytes;
        assert_eq!(sum, b.total_bytes);
        assert!(b.db_cache_bytes >= (2 << 30) * 40 / 100);
        assert!(b.db_cache_bytes <= (2 << 30) * 40 / 100 + 10);
        assert_eq!(b.replay_ram_bytes, (2 << 30) * 20 / 100);
        assert_eq!(b.stream_ram_bytes, (2 << 30) * 10 / 100);
        assert_eq!(b.artifact_cache_bytes, (2 << 30) * 10 / 100);
        assert_eq!(b.value_cache_bytes, (2 << 30) * 10 / 100);
        assert_eq!(b.queue_cache_bytes, (2 << 30) * 5 / 100);
        assert_eq!(b.unflushed_memtable_bytes, (2 << 30) * 5 / 100);
    }

    #[test]
    fn recommended_turns_scale_safely_with_ram() {
        assert_eq!(
            MemoryBudget::from_bytes(1 << 30).recommended_max_concurrent_turns(),
            32
        );
        assert_eq!(
            MemoryBudget::from_bytes((1 << 30) + (512 << 20)).recommended_max_concurrent_turns(),
            32
        );
        assert_eq!(
            MemoryBudget::from_bytes(2 << 30).recommended_max_concurrent_turns(),
            64
        );
        assert_eq!(
            MemoryBudget::from_bytes(4 << 30).recommended_max_concurrent_turns(),
            128
        );
        assert_eq!(
            MemoryBudget::from_bytes(8 << 30).recommended_max_concurrent_turns(),
            256
        );
    }

    #[test]
    fn size_parser_handles_units_and_rejects_bad_inputs() {
        assert_eq!(parse_size_bytes("1GiB").unwrap(), 1 << 30);
        assert_eq!(parse_size_bytes("1.5G").unwrap(), (1 << 30) + (512 << 20));
        assert_eq!(parse_size_bytes("512MiB").unwrap(), 512 << 20);
        assert_eq!(parse_size_bytes("1073741824").unwrap(), 1 << 30);
        assert!(parse_memory_budget("64MiB").is_err());
        assert!(parse_memory_budget("0").is_err());
        assert!(parse_memory_budget("nonsense").is_err());
        assert!(parse_memory_budget("auto").is_ok());
    }

    #[test]
    fn per_range_memtable_clamps_reasonably() {
        let small = MemoryBudget::from_bytes(1 << 30);
        assert_eq!(small.per_range_max_unflushed_bytes(16), 8 << 20);
        assert_eq!(small.per_range_max_unflushed_bytes(1), (1 << 30) * 5 / 100);
        let huge = MemoryBudget::from_bytes(64 << 30);
        assert_eq!(huge.per_range_max_unflushed_bytes(1), 128 << 20);
    }

    #[test]
    #[ignore = "red until M1.4a"]
    fn rebalanced_budget_gives_13_percent_to_memtable_and_32_percent_to_db_cache() {
        let b = MemoryBudget::from_bytes(2 << 30);
        assert_eq!(b.unflushed_memtable_bytes, (2 << 30) * 13 / 100);
        assert!(b.db_cache_bytes >= (2 << 30) * 32 / 100);
        assert!(b.db_cache_bytes <= (2 << 30) * 32 / 100 + 10);
    }
}
