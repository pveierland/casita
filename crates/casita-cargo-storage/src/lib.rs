//! Unary Cargo storage RPCs on a private Unix stream.
#![forbid(unsafe_code)]
#![cfg(unix)]

#[cfg(test)]
mod generation;
mod hints;
mod metrics;
mod publication;
mod staging;
use std::{fs::File, sync::Arc, time::Instant};
mod wire;
use casita::{CacheKey, CachePublication};
use staging::Staging;
use wire::{Status, TransferResult};

use bytes::Bytes;
use casita::Cache;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, Version, body::Incoming, server::conn::http1, service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use prost::Message;
use std::{convert::Infallible, time::Duration};
use tokio::{net::UnixStream, time::timeout};
use wire::{Access, Capabilities, Offer, Transfer};

const MAX_UPLOADS: usize = 16;
const MAX_FRAME: usize = 65536;
/// Default upper bound for a single Connect operation.
pub const DEFAULT_TIMEOUT_MS: u64 = 200;
/// Largest operator-configurable request deadline.
pub const MAX_TIMEOUT_MS: u64 = 5000;
const BUFFERED_UPLOAD: u64 = 1024 * 1024;

#[derive(Clone)]
pub struct Service {
    cache: Cache,
    max_timeout_ms: u64,
    uploads: Arc<tokio::sync::Semaphore>,
    downloads: Arc<tokio::sync::Semaphore>,
    hints: Arc<hints::Hints>,
    publications: Arc<publication::Queue>,
    indexes: Arc<publication::Queue>,
    access: Access,
    metrics: Option<Arc<File>>,
}

#[derive(Debug)]
enum Error {
    Backend,
    Invalid,
    RepositoryMismatch,
    PermissionDenied,
    Unimplemented,
    TooLarge,
    Deadline,
    MediaType,
    Method,
}

type Reply = Response<Full<Bytes>>;

impl Error {
    fn response(self) -> Reply {
        let (status, code) = match self {
            Self::RepositoryMismatch => (400, "failed_precondition"),
            Self::PermissionDenied => (403, "permission_denied"),
            Self::Backend => (500, "internal"),
            Self::Invalid => (400, "invalid_argument"),
            Self::Unimplemented => (404, "unimplemented"),
            Self::TooLarge => (429, "resource_exhausted"),
            Self::Deadline => (504, "deadline_exceeded"),
            Self::MediaType => (415, "invalid_argument"),
            Self::Method => (405, "unimplemented"),
        };
        Response::builder()
            .status(status)
            .header("Content-Type", "application/json")
            .body(Full::from(format!(r#"{{"code":"{code}"}}"#)))
            .unwrap()
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Get,
    Put,
    PutIf,
}

impl Service {
    /// Process requests serially until the peer closes this connection.
    pub async fn serve_connection(&self, stream: UnixStream) -> Result<(), hyper::Error> {
        http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(Duration::from_secs(30))
            .max_buf_size(16384)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(|request| async {
                    Ok::<_, Infallible>(self.request(request).await.unwrap_or_else(Error::response))
                }),
            )
            .await
    }

    pub fn with_metrics(mut self, file: File) -> Self {
        self.metrics = Some(Arc::new(file));
        self
    }

    async fn request(&self, request: Request<Incoming>) -> Result<Reply, Error> {
        if let Some(file) = &self.metrics {
            let path = request.uri().path().to_owned();
            metrics::measure(file, &path, self.dispatch(request)).await
        } else {
            self.dispatch(request).await
        }
    }
    async fn dispatch(&self, request: Request<Incoming>) -> Result<Reply, Error> {
        if request.method() != Method::POST {
            return Err(Error::Method);
        }
        if request.version() != Version::HTTP_11 || request.uri().query().is_some() {
            return Err(Error::Invalid);
        }
        let header = |key: &str| {
            let mut values = request.headers().get_all(key).iter();
            let value = values.next().ok_or(Error::Invalid)?;
            if values.next().is_some() {
                return Err(Error::Invalid);
            }
            value.to_str().map_err(|_| Error::Invalid)
        };
        if header("connect-protocol-version")? != "1" {
            return Err(Error::Invalid);
        }
        if !header("content-type")?.eq_ignore_ascii_case("application/proto")
            || request.headers().contains_key("content-encoding")
        {
            return Err(Error::MediaType);
        }
        let ms = header("connect-timeout-ms")?;
        if ms.len() > 10 || !ms.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::Invalid);
        }
        let ms = ms
            .parse::<u64>()
            .map_err(|_| Error::Invalid)?
            .min(self.max_timeout_ms);
        if ms == 0 {
            return Err(Error::Deadline);
        }
        let (parts, body) = request.into_parts();
        timeout(Duration::from_millis(ms), async {
            let path = parts
                .uri
                .path()
                .strip_prefix("/cargo.storage.v1.StorageService/")
                .ok_or(Error::Unimplemented)?;
            let message = Limited::new(body, MAX_FRAME)
                .collect()
                .await
                .map_err(|_| Error::TooLarge)?
                .to_bytes();
            let bytes = match path {
                "GetCapabilities" => {
                    metrics::outcome("capabilities");
                    self.capabilities(Offer::decode(message).map_err(|_| Error::Invalid)?)?
                }
                "Get" | "Put" | "PutIf" => {
                    let op = match path {
                        "Get" => Operation::Get,
                        "Put" => Operation::Put,
                        _ => Operation::PutIf,
                    };
                    self.transfer(op, Transfer::decode(message).map_err(|_| Error::Invalid)?)
                        .await?
                }
                _ => return Err(Error::Unimplemented),
            };
            Ok(Response::builder()
                .header("Content-Type", "application/proto")
                .body(Full::from(bytes))
                .unwrap())
        })
        .await
        .map_err(|_| Error::Deadline)?
    }

    /// Limit each operation to the shorter of the caller deadline and this
    /// trusted service ceiling, including time spent in the admission queue.
    pub fn with_max_timeout_ms(mut self, ms: u64) -> Result<Self, &'static str> {
        if !(1..=MAX_TIMEOUT_MS).contains(&ms) {
            return Err("timeout must be between 1 and 5000 ms");
        }
        self.max_timeout_ms = ms;
        Ok(self)
    }

    pub fn new(cache: Cache) -> Self {
        Self {
            cache: cache.with_read_reuse(),
            max_timeout_ms: DEFAULT_TIMEOUT_MS,
            hints: Arc::default(),
            publications: Arc::default(),
            indexes: Arc::default(),
            uploads: Arc::new(tokio::sync::Semaphore::new(MAX_UPLOADS)),
            downloads: Arc::new(tokio::sync::Semaphore::new(16)),
            metrics: None,
            access: Access::ReadOnly,
        }
    }

    pub fn writable(cache: Cache) -> Self {
        Self {
            cache: cache.with_read_reuse(),
            max_timeout_ms: DEFAULT_TIMEOUT_MS,
            hints: Arc::default(),
            publications: Arc::default(),
            indexes: Arc::default(),
            uploads: Arc::new(tokio::sync::Semaphore::new(MAX_UPLOADS)),
            downloads: Arc::new(tokio::sync::Semaphore::new(16)),
            metrics: None,
            access: Access::ReadWrite,
        }
    }

    fn repository(&self) -> String {
        hex(*self.cache.id())
    }

    fn capabilities(&self, offer: Offer) -> Result<Vec<u8>, Error> {
        if offer.max_message_bytes < 256 || offer.max_token_bytes < 64 {
            return Err(Error::Invalid);
        }
        Ok(Capabilities {
            service: "cargo.storage.v1.StorageService".into(),
            repository: self.repository(),
            max_message_bytes: offer.max_message_bytes.min(MAX_FRAME as u32),
            max_token_bytes: 64,
            access: self.access.into(),
        }
        .encode_to_vec())
    }

    async fn transfer(&self, operation: Operation, request: Transfer) -> Result<Vec<u8>, Error> {
        if request.repository != self.repository() {
            return Err(Error::RepositoryMismatch);
        }

        if self.access == Access::ReadOnly && !matches!(operation, Operation::Get) {
            return Err(Error::PermissionDenied);
        }
        self.stage(operation, request).await.map(|result| {
            metrics::outcome(result.status().as_str_name());
            result.encode_to_vec()
        })
    }

    async fn stage(
        &self,
        operation: Operation,
        request: Transfer,
    ) -> Result<TransferResult, Error> {
        if !matches!(operation, Operation::PutIf) && request.expected_token.is_some() {
            return Err(Error::Invalid);
        }
        let key = parse_key(&request.key)?;
        let limit = match key {
            CacheKey::Object(_) => 1 << 31,
            CacheKey::Manifest(_) => 1 << 24,
            CacheKey::Index(_) => 1 << 22,
        };
        metrics::key(&request.key);
        let start = Instant::now();
        // Admit before opening either staging descriptor. Keep independent
        // capacity for reads while publication is waiting on durable storage.
        let permits = match operation {
            Operation::Get => &self.downloads,
            Operation::Put | Operation::PutIf => &self.uploads,
        };
        let permit = permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Backend)?;
        let dir = Staging::open(&request.staging)?;
        match operation {
            Operation::Get => {
                dir.check_empty()?;
                metrics::staged(0, start.elapsed());
                let Some(mut hit) = self.cache.get(key).await? else {
                    return Ok(result(Status::Missing));
                };
                if hit.size > limit {
                    return Err(Error::Backend);
                }
                let start = Instant::now();
                let mut download = dir.download()?;
                // The repository reader authenticates compressed chunks. There
                // is no verified raw inode to clone or link into staging.
                let capacity = hit.size.clamp(8192, 256 * 1024) as usize;
                let mut writer = tokio::io::BufWriter::with_capacity(capacity, &mut download.file);
                let copied = tokio::io::copy(&mut hit.reader, &mut writer).await?;
                drop(writer);
                if copied != hit.size {
                    return Err(Error::Backend);
                }
                metrics::downloaded(copied, start.elapsed());
                let binding = (key, hit.version);
                let response = TransferResult {
                    size: Some(hit.size),
                    token: hit.version.map(hex),
                    ..result(Status::Present)
                };
                let now = Instant::now();
                if matches!(self.access, Access::ReadWrite) && !self.hints.recent(binding, now) {
                    // Limit time spent refreshing retention metadata. Keep the
                    // staging guard armed if the caller cancels during this wait.
                    let hint = self.cache.record_access(key, &hit);
                    drop(hit);
                    if let Ok(Ok(_)) = timeout(Duration::from_millis(5), hint).await {
                        self.hints.checked(binding, now);
                    }
                }
                download.finish();
                Ok(response)
            }
            Operation::Put if !matches!(key, CacheKey::Index(_)) => {
                let upload = dir.upload(limit)?;
                drop(dir);
                metrics::staged(upload.size, start.elapsed());
                let active = MAX_UPLOADS - self.uploads.available_permits();
                if publication::should_group(upload.size, active) {
                    let buffered = upload.read_exact(permit).await?;
                    self.publications
                        .put(&self.cache, key, buffered.bytes)
                        .await?;
                } else if upload.size <= BUFFERED_UPLOAD {
                    // One blocking read including the EOF probe. Keep these
                    // larger inputs out of the queue for small transactions.
                    let size = upload.size;
                    let buffered = upload.read_exact(permit).await?;
                    self.cache
                        .put(key, size, &mut buffered.bytes.as_slice())
                        .await?;
                } else {
                    // Amortize blocking file reads while the repository streams
                    // and verifies the payload in its own bounded chunks.
                    let mut input = tokio::io::BufReader::with_capacity(512 * 1024, upload.file);
                    self.cache.put(key, upload.size, &mut input).await?;
                }
                Ok(result(Status::Stored))
            }
            Operation::PutIf => {
                let CacheKey::Index(index) = key else {
                    return Err(Error::Invalid);
                };
                let expected = request.expected_token.as_deref().map(digest).transpose()?;
                let mut upload = dir.upload(limit)?;
                drop(dir);
                metrics::staged(upload.size, start.elapsed());
                let publication = if expected.is_none() && upload.size <= 64 * 1024 {
                    let buffered = upload.read_exact(permit).await?;
                    self.indexes.put(&self.cache, key, buffered.bytes).await?
                } else {
                    self.cache
                        .put_if(index, expected, upload.size, &mut upload.file)
                        .await?
                };
                let status = match publication {
                    CachePublication::Stored => Status::Stored,
                    CachePublication::Conflict => Status::Conflict,
                };
                Ok(result(status))
            }
            _ => Err(Error::Invalid),
        }
    }
}

fn result(status: Status) -> TransferResult {
    TransferResult {
        status: status.into(),
        ..Default::default()
    }
}

fn hex(value: [u8; 32]) -> String {
    blake3::Hash::from_bytes(value).to_hex().to_string()
}

fn digest(value: &str) -> Result<[u8; 32], Error> {
    if value.bytes().any(|b| b.is_ascii_uppercase()) {
        return Err(Error::Invalid);
    }
    blake3::Hash::from_hex(value)
        .map(|h| *h.as_bytes())
        .map_err(|_| Error::Invalid)
}

fn parse_key(value: &str) -> Result<CacheKey, Error> {
    let (kind, value) = value.split_once('/').ok_or(Error::Invalid)?;
    let hash = digest(value)?;
    match kind {
        "object" => Ok(CacheKey::Object(hash)),
        "manifest" => Ok(CacheKey::Manifest(hash)),
        "index" => Ok(CacheKey::Index(hash)),
        _ => Err(Error::Invalid),
    }
}

impl From<casita::Error> for Error {
    fn from(error: casita::Error) -> Self {
        match error.kind() {
            casita::ErrorKind::InvalidInput => Self::Invalid,
            _ => Self::Backend,
        }
    }
}
impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Backend
    }
}

#[cfg(test)]
mod tests;
