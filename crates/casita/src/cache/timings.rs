//! Optional per-operation timing, including the detached publication task.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Elapsed time within repository operations. Includes backend waits.
#[derive(Default, Clone, Copy, Debug)]
pub struct CacheTimings {
    /// Fully authenticated duplicates that skipped staging.
    pub reused: u64,
    /// Metadata commit attempts (counted once on the group leader).
    pub commits: u64,
    /// Stale publication retries.
    pub retries: u64,
    /// Waiting for publication serialization.
    pub queue: Duration,
    /// Streaming, hashing and staging the raw blob.
    pub payload: Duration,
    /// Checking the resulting size and digest.
    pub verification: Duration,
    /// Flushing payloads or preparing the durable catalog.
    pub flush: Duration,
    /// Committing metadata including root and version checks.
    pub commit: Duration,
}

type Record = Arc<Mutex<CacheTimings>>;
tokio::task_local! {static CURRENT: Record;}

impl CacheTimings {
    /// Measure a single request. A timed-out operation reports only completed phases.
    pub async fn measure<T>(operation: impl Future<Output = T>) -> (T, Self) {
        let record = Record::default();
        let output = CURRENT.scope(record.clone(), operation).await;
        let timings = *record.lock().unwrap();
        (output, timings)
    }
}

pub(crate) fn current() -> Option<Record> {
    CURRENT.try_with(Arc::clone).ok()
}

pub(crate) fn timer(
    record: &Option<Record>,
    phase: fn(&mut CacheTimings) -> &mut Duration,
) -> Option<Timer> {
    record.as_ref().map(|record| Timer {
        record: record.clone(),
        phase,
        start: Instant::now(),
    })
}

pub(crate) struct Timer {
    record: Record,
    phase: fn(&mut CacheTimings) -> &mut Duration,
    start: Instant,
}
impl Drop for Timer {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        *(self.phase)(&mut self.record.lock().unwrap()) += elapsed;
    }
}
