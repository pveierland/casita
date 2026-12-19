use casita::{Cache, Repository};
use casita_cargo_storage::Service;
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
    repository: PathBuf,
    #[arg(long)]
    endpoint: Option<PathBuf>,
    /// Restrict clients to reads.
    #[arg(long)]
    read_only: bool,
    /// Append request counts, cache keys and phase durations as JSON lines.
    #[arg(long)]
    metrics: Option<PathBuf>,
}

#[tokio::main(worker_threads = 4)]
pub(super) async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::parse();
    if let Some(admin) = options.admin {
        if options.read_only || options.endpoint.is_some() || options.metrics.is_some() {
            return Err("server flags cannot be combined with administration".into());
        }
        return admin.run(&options.repository).await;
    }
    let endpoint = options
        .endpoint
        .or_else(|| std::env::var_os("CARGO_STORAGE_ENDPOINT").map(PathBuf::from))
        .ok_or("supply --endpoint or CARGO_STORAGE_ENDPOINT")?;
    let parent = endpoint.parent().ok_or("invalid socket path")?;
    let meta = parent.metadata()?;
    if !options.repository.is_absolute()
        || parent.canonicalize()? != parent
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
    {
        return Err("expected absolute repository and private user-owned socket directory".into());
    }
    let cache = Cache::open(Repository::local(options.repository).await?).await?;
    let service = if options.read_only {
        Service::new(cache)
    } else {
        Service::writable(cache)
    };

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
    let _ = tokio::time::timeout(std::time::Duration::from_millis(200), async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    tasks.shutdown().await;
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
