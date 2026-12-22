use casita::{Cache, Repository};
use casita_cargo_storage::{DEFAULT_TIMEOUT_MS, MAX_TIMEOUT_MS, Service};
use clap::Parser;
use std::{os::unix::fs::MetadataExt, path::PathBuf};
use tokio::{
    net::UnixListener,
    signal::unix::{SignalKind, signal},
    task::JoinSet,
};

#[derive(Parser)]
#[command(about = "Serve Cargo storage on a private Unix socket")]
struct Options {
    #[command(subcommand)]
    admin: Option<crate::admin::Admin>,
    #[arg(long)]
    repository: Option<PathBuf>,
    /// Shared S3 bucket. Requires a dedicated prefix and a distinct writer name.
    #[cfg(feature = "s3")]
    #[arg(long, conflicts_with="repository", requires_all=["s3_prefix","s3_writer"])]
    s3_bucket: Option<String>,
    #[cfg(feature = "s3")]
    #[arg(long, requires = "s3_bucket")]
    s3_prefix: Option<String>,
    #[cfg(feature = "s3")]
    #[arg(long, requires = "s3_bucket")]
    s3_writer: Option<String>,
    #[arg(long)]
    endpoint: Option<PathBuf>,
    /// Maximum Connect operation duration in milliseconds (default 200).
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..=MAX_TIMEOUT_MS))]
    max_timeout_ms: Option<u64>,
    /// Restrict clients to reads.
    #[arg(long)]
    read_only: bool,
    /// Append request counts, cache keys and phase durations as JSON lines.
    #[arg(long)]
    metrics: Option<PathBuf>,
}

impl Options {
    async fn open(&self) -> Result<Repository, Box<dyn std::error::Error>> {
        #[cfg(feature = "s3")]
        if let (Some(bucket), Some(prefix), Some(writer)) =
            (&self.s3_bucket, &self.s3_prefix, &self.s3_writer)
        {
            if bucket.trim().is_empty()
                || writer.trim().is_empty()
                || prefix
                    .split('/')
                    .any(|part| matches!(part.trim(), "" | "." | ".."))
            {
                return Err("expected an S3 bucket, dedicated prefix and writer name".into());
            }
            return Ok(Repository::s3(bucket, prefix, writer).await?);
        }
        let path = self.repository.as_ref().ok_or("supply a repository")?;
        if !path.is_absolute() || (self.admin.is_some() && !path.join("casita.sqlite").is_file()) {
            return Err(
                "expected an absolute repository directory, already initialized for administration"
                    .into(),
            );
        }
        Ok(Repository::local(path).await?)
    }
}

#[tokio::main(worker_threads = 4)]
pub(super) async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::parse();
    if options.admin.is_some() {
        if options.read_only
            || options.endpoint.is_some()
            || options.metrics.is_some()
            || options.max_timeout_ms.is_some()
        {
            return Err("server flags cannot be combined with administration".into());
        }
        let repo = options.open().await?;
        let result = options.admin.expect("checked above").run(&repo).await;
        repo.flush().await?;
        return result;
    }
    let endpoint = options
        .endpoint
        .clone()
        .or_else(|| std::env::var_os("CARGO_STORAGE_ENDPOINT").map(PathBuf::from))
        .ok_or("supply --endpoint or CARGO_STORAGE_ENDPOINT")?;
    let parent = endpoint.parent().ok_or("invalid socket path")?;
    let meta = parent.metadata()?;
    if parent.canonicalize()? != parent
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
    {
        return Err("expected absolute repository and private user-owned socket directory".into());
    }
    let repo = options.open().await?;
    let cache = Cache::open(repo.clone()).await?;
    let service = if options.read_only {
        Service::new(cache)
    } else {
        Service::writable(cache)
    };

    let max_timeout_ms = options.max_timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    let service = service.with_max_timeout_ms(max_timeout_ms)?;
    let service = if let Some(path) = options.metrics {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        service.with_metrics(file)
    } else {
        service
    };
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let listener = UnixListener::bind(&endpoint)?;
    let socket = BoundSocket {
        meta: endpoint.symlink_metadata()?,
        endpoint,
    };
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            _ = term.recv() => break,
            _ = interrupt.recv() => break,
            Some(_) = tasks.join_next() => {},
            accepted = listener.accept(), if tasks.len()<128 => {
                let (stream,_) = accepted?;
                let service = service.clone();
                tasks.spawn(async move { let _ = service.serve_connection(stream).await; });
            }
        }
    }
    drop(socket);
    drop(listener);
    // Give active transfers one operation budget. Idle keep-alive peers
    // must not hold shutdown open indefinitely.
    let _ = tokio::time::timeout(std::time::Duration::from_millis(max_timeout_ms), async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    tasks.shutdown().await;
    drop(service);
    repo.flush().await?;
    Ok(())
}

struct BoundSocket {
    endpoint: PathBuf,
    meta: std::fs::Metadata,
}

impl Drop for BoundSocket {
    fn drop(&mut self) {
        if let Ok(meta) = self.endpoint.symlink_metadata()
            && meta.dev() == self.meta.dev()
            && meta.ino() == self.meta.ino()
        {
            let _ = std::fs::remove_file(&self.endpoint);
        }
    }
}
