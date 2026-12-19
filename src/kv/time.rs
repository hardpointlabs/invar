//! Wall-clock time for key expiry.
//!
//! Expiry is stored as an absolute Unix time, so it runs on the wall clock. A
//! store reads that clock through an injected [`Clock`]: [`SystemClock`] in
//! production, and in tests a [`ManualClock`], which only moves when told to,
//! so expiry can be tested without sleeping and without races against the
//! real clock.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};

/// The current wall-clock time in milliseconds since the Unix epoch, read
/// from the operating system. Only [`SystemClock`] should call it: everything
/// else asks the store's [`Clock`], so that tests can control time.
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// A source of wall-clock time, in milliseconds since the Unix epoch.
pub trait Clock: Debug + Send + Sync + 'static {
    /// The current time in milliseconds since the Unix epoch.
    fn now_millis(&self) -> i64;
}

/// The operating system's wall clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_millis(&self) -> i64 {
        now_millis()
    }
}

/// A clock that stands still until [`ManualClock::advance`] moves it, for
/// tests. It never goes backwards: SlateDB refuses a clock that does.
#[derive(Debug)]
pub struct ManualClock {
    now_millis: AtomicI64,
}

impl ManualClock {
    /// 2026-01-01T00:00:00Z: a fixed, realistic starting time, so that tests
    /// see the same times on every run.
    pub const DEFAULT_START_MILLIS: i64 = 1_767_225_600_000;

    /// A clock reading [`ManualClock::DEFAULT_START_MILLIS`].
    pub fn new() -> Arc<ManualClock> {
        Self::starting_at(Self::DEFAULT_START_MILLIS)
    }

    /// A clock reading `now_millis` (Unix milliseconds).
    pub fn starting_at(now_millis: i64) -> Arc<ManualClock> {
        Arc::new(ManualClock {
            now_millis: AtomicI64::new(now_millis),
        })
    }

    /// Moves the clock forward by `by`.
    pub fn advance(&self, by: Duration) {
        let by = i64::try_from(by.as_millis()).unwrap_or(i64::MAX);
        let mut now = self.now_millis.load(Ordering::SeqCst);
        // A plain CAS loop: `fetch_update` is deprecated on newer toolchains
        // and its replacement is missing on older ones.
        while let Err(actual) = self.now_millis.compare_exchange_weak(
            now,
            now.saturating_add(by),
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            now = actual;
        }
    }
}

impl Clock for ManualClock {
    fn now_millis(&self) -> i64 {
        self.now_millis.load(Ordering::SeqCst)
    }
}

/// Lets SlateDB stamp and check TTLs with an injected [`Clock`], so that it
/// and Invar agree on what has expired. Sleeps and tickers still run on
/// tokio's clock, so SlateDB's background work carries on while a
/// [`ManualClock`] stands still.
///
/// SlateDB's trait gains an `advance` method under its `test-util` feature;
/// enabling that feature would need one here too.
#[derive(Debug)]
pub(crate) struct SlateClock(pub(crate) Arc<dyn Clock>);

impl slatedb_common::clock::SystemClock for SlateClock {
    fn now(&self) -> DateTime<Utc> {
        let now = self.0.now_millis();
        DateTime::from_timestamp_millis(now)
            .unwrap_or_else(|| panic!("clock reads an unrepresentable time: {now} ms"))
    }

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn ticker<'a>(&'a self, duration: Duration) -> slatedb_common::clock::SystemClockTicker<'a> {
        slatedb_common::clock::SystemClockTicker::new(self, duration)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_moves_only_when_advanced() {
        let clock = ManualClock::new();
        assert_eq!(clock.now_millis(), ManualClock::DEFAULT_START_MILLIS);
        assert_eq!(clock.now_millis(), ManualClock::DEFAULT_START_MILLIS);
        clock.advance(Duration::from_millis(1500));
        assert_eq!(clock.now_millis(), ManualClock::DEFAULT_START_MILLIS + 1500);
    }

    #[test]
    fn manual_clock_saturates() {
        let clock = ManualClock::starting_at(i64::MAX - 1);
        clock.advance(Duration::from_secs(10));
        assert_eq!(clock.now_millis(), i64::MAX);
    }
}
