//! Remove one object reference in a disposable benchmark repository.
use casita::{Cache, CacheKey, Repository};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args.next().ok_or("missing repository")?;
    let hash = args.next().ok_or("missing object digest")?;
    let cache = Cache::open(Repository::local(path).await?).await?;
    let name = cache.root_name(CacheKey::Object(*blake3::Hash::from_hex(hash)?.as_bytes()));
    let repo = cache.repository();
    let target = repo.root(&name).await?.ok_or("missing benchmark object")?;
    if !repo.remove_root(&name, &target).await? {
        return Err("reference changed".into());
    }
    Ok(())
}
