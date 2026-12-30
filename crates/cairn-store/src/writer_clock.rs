// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Monotonic floor clock for SlateDB range writers.
//!
//! SlateDB checks wall-clock monotonicity in three places:
//! 1. `manifest.last_l0_clock_tick` (a lagging writer sleeps up to 10 s and then fails with
//!    `InvalidClockTick`),
//! 2. L0 SST ULID timestamps (manifest update rejects an ID older than the newest L0 SST),
//! 3. compaction job ULID timestamps (compactor rejects a job ID older than the newest job and
//!    closes the `Db`).
//!
//! When a range fails over from a node whose wall clock ran ahead to a node whose wall clock is
//! behind, [`FloorClock`] pins `now()` to `max(floor, inner.now())` where `floor` is initialized
//! from the stored manifest and compaction ledger before `Db::build` and raised again from the
//! opened manifest. `sleep()` and `ticker()` delegate directly to the underlying clock so
//! monotonic timers are never stalled while `now()` waits for real time to catch up.

use {
    crate::{config::ObjectStores, error::Result},
    chrono::{DateTime, TimeZone, Utc},
    slatedb_common::clock::{DefaultSystemClock, SystemClock, SystemClockTicker},
    std::{
        future::Future,
        pin::Pin,
        sync::{
            atomic::{AtomicBool, AtomicI64, Ordering},
            Arc,
        },
        time::Duration,
    },
};

/// Maximum number of immediate reopens when a concurrent compactor from a previous writer races
/// a compaction job ULID ahead of the floor read before `Db::build`.
pub(crate) const MAX_CLOCK_FLOOR_REOPENS: usize = 3;

/// Highest observed lag (`floor - local_now`, in ms) across range writers on this node.
static MAX_BEHIND_MS: AtomicI64 = AtomicI64::new(0);

/// Current maximum observed writer clock lag on this node, in milliseconds (`0` when caught up).
pub fn max_writer_clock_behind_ms() -> u64 {
    MAX_BEHIND_MS.load(Ordering::Relaxed).max(0) as u64
}

fn record_behind_ms(behind: i64) {
    if behind > 0 {
        MAX_BEHIND_MS.fetch_max(behind, Ordering::Relaxed);
    }
}

/// Computes the clock floor (in Unix ms) implied by a SlateDB manifest: the maximum of
/// `last_l0_clock_tick` and every L0 SST / view ULID timestamp.
pub fn manifest_clock_floor(manifest: &slatedb::VersionedManifest) -> i64 {
    let mut floor = manifest.last_l0_clock_tick();
    for view in manifest.l0() {
        floor = floor.max(view.id.timestamp_ms() as i64);
        floor = floor.max(view.sst.id.value().timestamp_ms() as i64);
    }
    floor
}

/// Computes the clock floor (in Unix ms) implied by a SlateDB compaction ledger: the maximum
/// compaction job ULID timestamp.
pub fn compactions_clock_floor(compactions: &slatedb::VersionedCompactions) -> i64 {
    compactions
        .recent_compactions()
        .map(|c| c.id().timestamp_ms() as i64)
        .max()
        .unwrap_or(0)
}

/// Reads the stored clock floor for range `range` from its manifest and compaction ledger.
///
/// Returns `Ok(0)` when the range Db does not exist yet (zero compaction reads on an empty Db).
pub(crate) async fn read_stored_floor(stores: &ObjectStores, range: u32) -> Result<i64> {
    let admin = stores.admin(range);
    let Some(manifest) = crate::config::admin_io(admin.read_manifest(None)).await? else {
        return Ok(0);
    };
    let mut floor = manifest_clock_floor(&manifest);
    if let Some(compactions) = crate::config::admin_io(admin.read_compactions(None)).await? {
        floor = floor.max(compactions_clock_floor(&compactions));
    }
    Ok(floor.max(0))
}

/// A [`SystemClock`] wrapper whose `now()` never goes below `floor_ms` and never moves backwards.
///
/// Wraps `entropy::slatedb_clock()` when installed (deterministic simulation) or
/// [`DefaultSystemClock`] in production.
#[derive(Debug)]
pub struct FloorClock {
    inner: Arc<dyn SystemClock>,
    floor_ms: AtomicI64,
    frozen: AtomicBool,
    behind_ms: AtomicI64,
}

impl FloorClock {
    /// Creates a new floor clock initialized with `floor_ms` (Unix milliseconds).
    pub fn new(inner: Arc<dyn SystemClock>, floor_ms: i64) -> Self {
        let now_ms = inner.now().timestamp_millis();
        let behind = (floor_ms - now_ms).max(0);
        if behind > 1_000 {
            tracing::warn!(
                behind_ms = behind,
                floor_ms,
                local_ms = now_ms,
                "local wall clock is behind the range's stored clock floor — pinning writer clock until real time catches up"
            );
        }
        record_behind_ms(behind);
        Self {
            inner,
            floor_ms: AtomicI64::new(floor_ms),
            frozen: AtomicBool::new(false),
            behind_ms: AtomicI64::new(behind),
        }
    }

    /// Creates a floor clock over `entropy::slatedb_clock()` (if installed) or
    /// [`DefaultSystemClock`].
    pub fn for_node(floor_ms: i64) -> Self {
        let inner =
            crate::entropy::slatedb_clock().unwrap_or_else(|| Arc::new(DefaultSystemClock::new()));
        Self::new(inner, floor_ms)
    }

    /// Raises the floor if `floor_ms` is higher than the current floor.
    pub fn raise_floor(&self, floor_ms: i64) {
        self.floor_ms.fetch_max(floor_ms, Ordering::AcqRel);
        let now_ms = self.inner.now().timestamp_millis();
        let behind = (floor_ms - now_ms).max(0);
        self.behind_ms.store(behind, Ordering::Relaxed);
        record_behind_ms(behind);
    }

    /// Freezes `now()` at the last returned timestamp so a stopping writer or compactor cannot
    /// advance the stored clock after stepping down.
    pub fn freeze(&self) {
        let cur = self.now().timestamp_millis();
        self.floor_ms.fetch_max(cur, Ordering::AcqRel);
        self.frozen.store(true, Ordering::Release);
    }

    /// Latest lag (`floor - local_now`, in ms) observed on this clock.
    pub fn behind_ms(&self) -> u64 {
        self.behind_ms.load(Ordering::Relaxed).max(0) as u64
    }
}

fn from_millis(ms: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(ms)
        .single()
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

impl SystemClock for FloorClock {
    fn now(&self) -> DateTime<Utc> {
        if self.frozen.load(Ordering::Acquire) {
            return from_millis(self.floor_ms.load(Ordering::Acquire));
        }
        let local = self.inner.now();
        let local_ms = local.timestamp_millis();
        let prev = self.floor_ms.load(Ordering::Acquire);
        if local_ms <= prev {
            let behind = prev - local_ms;
            self.behind_ms.store(behind, Ordering::Relaxed);
            return from_millis(prev);
        }
        let prev_max = self.floor_ms.fetch_max(local_ms, Ordering::AcqRel);
        let chosen = prev_max.max(local_ms);
        self.behind_ms
            .store((chosen - local_ms).max(0), Ordering::Relaxed);
        if chosen == local_ms {
            local
        } else {
            from_millis(chosen)
        }
    }

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.inner.sleep(duration)
    }

    fn ticker<'a>(&'a self, duration: Duration) -> SystemClockTicker<'a> {
        self.inner.ticker(duration)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct FixedClock(AtomicI64);

    impl SystemClock for FixedClock {
        fn now(&self) -> DateTime<Utc> {
            from_millis(self.0.load(Ordering::Relaxed))
        }

        fn sleep<'a>(
            &'a self,
            duration: Duration,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(tokio::time::sleep(duration))
        }

        fn ticker<'a>(&'a self, duration: Duration) -> SystemClockTicker<'a> {
            SystemClockTicker::new(self, duration)
        }
    }

    #[test]
    fn floor_clock_pins_lagging_host_and_advances_once_caught_up() {
        let local = Arc::new(FixedClock(AtomicI64::new(1_000_000)));
        let floor = 1_000_000 + 3_600_000; // +1h ahead from previous writer
        let clock = FloorClock::new(local.clone(), floor);

        assert_eq!(clock.now().timestamp_millis(), floor);
        assert_eq!(clock.behind_ms(), 3_600_000);

        // Local clock steps forward by 30 min — still below floor.
        local.0.store(1_000_000 + 1_800_000, Ordering::Relaxed);
        assert_eq!(clock.now().timestamp_millis(), floor);
        assert_eq!(clock.behind_ms(), 1_800_000);

        // Local clock passes the floor — writer clock resumes tracking local time.
        local.0.store(floor + 500, Ordering::Relaxed);
        assert_eq!(clock.now().timestamp_millis(), floor + 500);
        assert_eq!(clock.behind_ms(), 0);

        // Freezing stops further advancement even if local clock moves ahead.
        clock.freeze();
        local.0.store(floor + 9_000, Ordering::Relaxed);
        assert_eq!(clock.now().timestamp_millis(), floor + 500);
    }

    #[test]
    #[ignore = "red until Round 1A fixes"]
    fn raise_floor_reports_effective_behind_ms_on_stale_lower_value() {
        let local = Arc::new(FixedClock(AtomicI64::new(1_000_000)));
        let floor = 1_000_000 + 10_000;
        let clock = FloorClock::new(local, floor);
        assert_eq!(clock.behind_ms(), 10_000);

        // Passing a lower floor must keep the higher effective floor and its lag metric.
        clock.raise_floor(1_000_000 - 5_000);
        assert_eq!(clock.behind_ms(), 10_000);
    }
}
