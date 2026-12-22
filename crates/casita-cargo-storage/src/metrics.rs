use crate::{Error, Reply};
use casita::CacheTimings;
use std::{
    cell::RefCell,
    fs::File,
    io::Write,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Transfer {
    bytes: u64,
    key: String,
    outcome: &'static str,
    staging: Duration,
    download: Duration,
}
tokio::task_local! { static CURRENT: RefCell<Transfer>; }

pub fn key(value: &str) {
    let _ = CURRENT.try_with(|record| record.borrow_mut().key = value.to_owned());
}

pub fn staged(size: u64, elapsed: Duration) {
    let _ = CURRENT.try_with(|record| {
        let mut record = record.borrow_mut();
        record.bytes = size;
        record.staging += elapsed;
    });
}

pub fn downloaded(size: u64, elapsed: Duration) {
    let _ = CURRENT.try_with(|record| {
        let mut record = record.borrow_mut();
        record.bytes = size;
        record.download = elapsed;
    });
}

pub fn outcome(status: &'static str) {
    let _ = CURRENT.try_with(|record| record.borrow_mut().outcome = status);
}

pub async fn measure(
    mut file: &File,
    path: &str,
    operation: impl Future<Output = Result<Reply, Error>>,
) -> Result<Reply, Error> {
    let started = Instant::now();
    CURRENT
        .scope(RefCell::default(), async {
            let (response, t) = CacheTimings::measure(operation).await;
            let record = CURRENT.with(RefCell::take);
            let line = serde_json::json!({
               "method":path.rsplit('/').next(),
               "key":record.key,
               "outcome":if response.is_ok(){record.outcome}else{"error"},
               "error":response.as_ref().err().map(|error|format!("{error:?}")),
               "bytes":record.bytes,
               "elapsed_us":started.elapsed().as_micros(),
               "queue_us":t.queue.as_micros(),
               "staging_us":record.staging.as_micros(),
               "verified_download_us":record.download.as_micros(),
               "payload_us":t.payload.as_micros(),
               "verify_ns":t.verification.as_nanos(),
               "flush_us":t.flush.as_micros(),
               "reused":t.reused,
               "commits":t.commits,
               "retries":t.retries,
               "commit_us":t.commit.as_micros(),
            });
            // One append per RPC. Diagnostic failures cannot change a committed reply.
            let _ = file.write_all(format!("{line}\n").as_bytes());
            response
        })
        .await
}
