use casita::{Cache, Repository};
use casita_cargo_storage::Service;
use clap::Parser;
use std::{io, os::unix::fs::MetadataExt, path::PathBuf};
use tokio::{net::UnixListener, task::JoinSet};

#[derive(Parser)]
#[command(about = "Serve Cargo storage on a private Unix socket")]
struct Options {
    #[arg(long)]
    repository: PathBuf,
    #[arg(long)]
    endpoint: PathBuf,
    /// Restrict clients to reads.
    #[arg(long)]
    read_only: bool,
}

#[tokio::main(worker_threads = 4)]
pub(super) async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::parse();
    let endpoint = options.endpoint;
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
    let listener = UnixListener::bind(&endpoint)?;
    serve(listener, service).await?;
    Ok(())
}

async fn serve(listener: UnixListener, service: Service) -> io::Result<()> {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
        Some(_)=tasks.join_next()=>{},
        accepted=listener.accept(),if tasks.len()<128=>{
        let (stream,_)=accepted?;
        let service=service.clone();
        tasks.spawn(async move{let _=service.serve_connection(stream).await;});
        }
        }
    }
}
