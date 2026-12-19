use super::*;

#[tokio::test]
async fn identity_survives_reopen_but_not_replacement() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("repo");
    let repo = Repository::local(&path).await.unwrap();
    let (first, second) = tokio::try_join!(Cache::open(repo.clone()), Cache::open(repo)).unwrap();
    let id = *first.id();
    assert_eq!(second.id(), &id);
    drop(first);
    drop(second);
    let reopened = Cache::open(Repository::local(&path).await.unwrap())
        .await
        .unwrap();
    assert_eq!(reopened.id(), &id);
    drop(reopened);
    std::fs::rename(&path, temp.path().join("old")).unwrap();
    let replacement = Cache::open(Repository::local(path).await.unwrap())
        .await
        .unwrap();
    assert_ne!(replacement.id(), &id);
}

#[tokio::test]
async fn cache_names_are_disjoint_and_cannot_escape() {
    let cache = Cache::open(Repository::memory().unwrap()).await.unwrap();
    let bytes = [b'/'; 32];
    let names = [
        CacheKey::Object(bytes),
        CacheKey::Manifest(bytes),
        CacheKey::Index(bytes),
    ]
    .map(|key| cache.root_name(key));
    for name in &names {
        assert!(name.as_str().starts_with("casita-cache/"));
        assert_eq!(name.as_str().split('/').count(), 4);
    }
    assert_eq!(
        names
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
}

async fn contents(cache: &Cache, key: CacheKey) -> Vec<u8> {
    let mut hit = cache.get(key).await.unwrap().unwrap();
    let mut bytes = Vec::new();
    hit.reader.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(hit.size, bytes.len() as u64);
    bytes
}

#[tokio::test]
async fn verifies_each_upload_before_publishing() {
    let cache = Cache::open(Repository::memory().unwrap()).await.unwrap();
    for bytes in [b"".as_slice(), b"content"] {
        let digest = blake3::hash(bytes).into();
        let key = CacheKey::Object(digest);
        let size = bytes.len() as u64;
        assert!(cache.put(key, size + 1, &mut &bytes[..]).await.is_err());
        assert!(cache.get(key).await.unwrap().is_none());
        let mut left = bytes;
        let mut right = bytes;
        tokio::try_join!(
            cache.put(key, size, &mut left),
            cache.put(key, size, &mut right)
        )
        .unwrap();
        assert!(cache.put(key, 7, &mut &b"damaged"[..]).await.is_err());
        assert!(cache.put(key, 1, &mut &b"long"[..]).await.is_err());
        assert_eq!(contents(&cache, key).await, bytes);
        let manifest = CacheKey::Manifest(digest);
        assert!(cache.get(manifest).await.unwrap().is_none());
        cache.put(manifest, size, &mut &bytes[..]).await.unwrap();
        assert_eq!(contents(&cache, manifest).await, bytes);
    }
}

#[tokio::test]
async fn conflicting_root_survives_an_immutable_upload() {
    let cache = Cache::open(Repository::memory().unwrap()).await.unwrap();
    let key = CacheKey::Object(blake3::hash(b"a").into());
    let other = CacheKey::Object(blake3::hash(b"b").into());
    cache.put(other, 1, &mut &b"b"[..]).await.unwrap();
    let target = cache
        .repository
        .root(&cache.root_name(other))
        .await
        .unwrap()
        .unwrap();
    let name = cache.root_name(key);
    cache
        .repository
        .set_root(name.clone(), target.clone())
        .await
        .unwrap();
    assert!(cache.put(key, 1, &mut &b"a"[..]).await.is_err());
    assert_eq!(cache.repository.root(&name).await.unwrap(), Some(target));
    assert!(cache.get(key).await.is_err());
}
