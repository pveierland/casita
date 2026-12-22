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

const INDEX: [u8; 32] = [42; 32];

async fn replace(cache: &Cache, expected: Option<[u8; 32]>, mut data: &[u8]) -> CachePublication {
    cache
        .put_if(INDEX, expected, data.len() as u64, &mut data)
        .await
        .unwrap()
}

async fn version(cache: &Cache) -> [u8; 32] {
    cache
        .get(CacheKey::Index(INDEX))
        .await
        .unwrap()
        .unwrap()
        .version
        .unwrap()
}

#[tokio::test]
async fn concurrent_creators_can_merge_and_retry() {
    use CachePublication::*;
    let temp = tempfile::tempdir().unwrap();
    let repo = Repository::local(temp.path()).await.unwrap();
    let first = Cache::open(repo.clone()).await.unwrap();
    let second = Cache::open(repo.clone()).await.unwrap();
    let observer = Cache::open(repo).await.unwrap();
    let (a, b) = tokio::join!(replace(&first, None, b"a"), replace(&second, None, b"b"));
    assert!(matches!((a, b), (Stored, Conflict) | (Conflict, Stored)));
    let key = CacheKey::Index(INDEX);
    let mut hit = second.get(key).await.unwrap().unwrap();
    let mut merged = Vec::new();
    hit.reader.read_to_end(&mut merged).await.unwrap();
    merged.push(if a == Stored { b'b' } else { b'a' });
    merged.sort();
    assert_eq!(replace(&second, hit.version, &merged).await, Stored);
    assert_eq!(replace(&first, hit.version, b"lost").await, Conflict);
    assert_eq!(contents(&observer, key).await, b"ab");
}

#[tokio::test]
async fn version_tracks_publication_across_restart_and_recreation() {
    use CachePublication::*;
    let temp = tempfile::tempdir().unwrap();
    let cache = Cache::open(Repository::local(temp.path()).await.unwrap())
        .await
        .unwrap();
    assert_eq!(replace(&cache, None, b"a").await, Stored);
    let original = version(&cache).await;
    drop(cache);
    let cache = Cache::open(Repository::local(temp.path()).await.unwrap())
        .await
        .unwrap();
    cache
        .put(
            CacheKey::Object(blake3::hash(b"x").into()),
            1,
            &mut &b"x"[..],
        )
        .await
        .unwrap();
    assert_eq!(version(&cache).await, original);
    assert_eq!(replace(&cache, Some(original), b"b").await, Stored);
    assert_eq!(
        replace(&cache, Some(version(&cache).await), b"a").await,
        Stored
    );
    assert_eq!(replace(&cache, Some(original), b"lost").await, Conflict);
    let latest = version(&cache).await;
    let name = cache.root_name(CacheKey::Index(INDEX));
    let target = cache.repository.root(&name).await.unwrap().unwrap();
    assert!(cache.repository.remove_root(&name, &target).await.unwrap());
    assert_eq!(replace(&cache, Some(latest), b"lost").await, Conflict);
    assert_eq!(replace(&cache, None, b"a").await, Stored);
    assert_eq!(replace(&cache, Some(latest), b"lost").await, Conflict);
    assert_eq!(contents(&cache, CacheKey::Index(INDEX)).await, b"a");
}

#[tokio::test]
async fn collection_keeps_independent_members_and_protects_readers() {
    let temp = tempfile::tempdir().unwrap();
    let cache = Cache::open(Repository::local(temp.path()).await.unwrap())
        .await
        .unwrap();
    let repo = cache.repository();
    let object = CacheKey::Object(blake3::hash(b"shared").into());
    cache.put(object, 6, &mut &b"shared"[..]).await.unwrap();
    repo.collect().await.unwrap();
    let shared = repo.root(&cache.root_name(object)).await.unwrap().unwrap();
    let permanent = RootName::try_from("archive").unwrap();
    repo.set_root(permanent.clone(), shared.clone())
        .await
        .unwrap();

    let bytes = vec![42; 128 * 1024];
    let manifest = CacheKey::Manifest(blake3::hash(&bytes).into());
    cache
        .put(manifest, bytes.len() as u64, &mut bytes.as_slice())
        .await
        .unwrap();
    repo.collect().await.unwrap();
    assert_eq!(
        replace(&cache, None, b"opaque").await,
        CachePublication::Stored
    );
    repo.collect().await.unwrap();
    let index = CacheKey::Index(INDEX);
    for key in [object, manifest, index] {
        assert_eq!(
            repo.root_retention(&cache.root_name(key)).await.unwrap(),
            Some(crate::RootRetention::Evictable)
        );
    }
    assert_eq!(contents(&cache, object).await, b"shared");
    let mut hit = cache.get(manifest).await.unwrap().unwrap();
    let mut prefix = [0; 16];
    hit.reader.read_exact(&mut prefix).await.unwrap();
    let cancelled = cache.get(index).await.unwrap().unwrap();
    let abandoned = cancelled.reader.record().key().clone();
    while repo.inner.evict_next_root().await.unwrap().is_some() {}
    drop(cancelled);
    repo.collect().await.unwrap();
    for key in [object, manifest, index] {
        assert!(cache.get(key).await.unwrap().is_none());
    }
    let mut rest = Vec::new();
    hit.reader.read_to_end(&mut rest).await.unwrap();
    assert_eq!(rest, bytes[16..]);
    drop(hit);
    repo.collect().await.unwrap();
    assert!(repo.object(&abandoned).await.unwrap().is_none());
    assert_eq!(repo.root(&permanent).await.unwrap(), Some(shared.clone()));
    let mut reader = repo.open_verified(&shared).await.unwrap().unwrap();
    let mut retained = Vec::new();
    reader.read_to_end(&mut retained).await.unwrap();
    assert_eq!(retained, b"shared");
}

#[tokio::test]
async fn grouped_publication_is_all_or_nothing() {
    let cache = Cache::open(Repository::memory().unwrap()).await.unwrap();
    let key = |bytes: &[u8]| CacheKey::Object(blake3::hash(bytes).into());
    let a = key(b"a");
    let b = key(b"b");
    assert!(cache.put_new(&[(a, b"a"), (b, b"x")]).await.is_err());
    assert!(cache.get(a).await.unwrap().is_none());
    cache.put_new(&[(a, b"a"), (b, b"b")]).await.unwrap();
    let c = key(b"c");
    assert!(cache.put_new(&[(c, b"c"), (a, b"a")]).await.is_err());
    assert!(cache.get(c).await.unwrap().is_none());
    assert_eq!(contents(&cache, a).await, b"a");
    assert_eq!(contents(&cache, b).await, b"b");
}

#[tokio::test]
async fn duplicates_skip_mutation_but_verify_input() {
    let cache = Cache::open(Repository::memory().unwrap()).await.unwrap();
    let key = CacheKey::Object(blake3::hash(b"ok").into());
    cache.put(key, 2, &mut &b"ok"[..]).await.unwrap();
    let (result, stats) = timings::CacheTimings::measure(cache.put(key, 2, &mut &b"ok"[..])).await;
    result.unwrap();
    assert_eq!(stats.reused, 1);
    assert_eq!(stats.commits, 0);
    for input in [b"x".as_slice(), b"xx", b"ok!"] {
        assert!(cache.put(key, 2, &mut &input[..]).await.is_err());
    }
}

#[tokio::test]
async fn mixed_group_checks_old_input_before_publishing_new_keys() {
    let cache = Cache::open(Repository::memory().unwrap()).await.unwrap();
    let old = CacheKey::Object(blake3::hash(b"a").into());
    let new = CacheKey::Manifest(blake3::hash(b"b").into());
    cache.put(old, 1, &mut &b"a"[..]).await.unwrap();
    assert!(cache.put_group(&[(new, b"b"), (old, b"x")]).await.is_err());
    assert!(cache.get(new).await.unwrap().is_none());
    let uploads: &[(CacheKey, &[u8])] = &[(old, b"a"), (new, b"b")];
    let (result, stats) = timings::CacheTimings::measure(cache.put_group(uploads)).await;
    result.unwrap();
    assert_eq!(stats.reused, 1);
    assert_eq!(stats.commits, 1);
    assert_eq!(contents(&cache, new).await, b"b");
}

#[tokio::test]
async fn reuse_rechecks_independent_writers_and_eviction() {
    use CachePublication::*;
    let repository = Repository::memory().unwrap();
    let reads = Cache::open(repository.clone())
        .await
        .unwrap()
        .with_read_reuse();
    let writes = Cache::open(repository.clone()).await.unwrap();
    let key = CacheKey::Index(INDEX);
    assert_eq!(replace(&writes, None, b"one").await, Stored);
    let old = version(&reads).await;
    assert_eq!(contents(&reads, key).await, b"one");
    assert_eq!(replace(&writes, Some(old), b"two").await, Stored);
    assert_ne!(version(&reads).await, old);
    assert_eq!(contents(&reads, key).await, b"two");
    let name = reads.root_name(key);
    let target = repository.root(&name).await.unwrap().unwrap();
    assert!(repository.remove_root(&name, &target).await.unwrap());
    assert!(reads.get(key).await.unwrap().is_none());
}

#[tokio::test]
async fn partial_ingest_and_pressure_preserve_the_last_commit() {
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repo");
    for repo in [
        Repository::memory().unwrap(),
        Repository::local(&path).await.unwrap(),
    ] {
        let cache = Cache::open(repo.clone()).await.unwrap();
        let key = CacheKey::Index(INDEX);
        assert_eq!(
            replace(&cache, None, b"old").await,
            CachePublication::Stored
        );
        let token = version(&cache).await;
        let (mut sender, mut stream) = tokio::io::duplex(1);
        // Sending the second byte requires the writer to have consumed
        // the first. Keep the stream open until the old binding is read.
        let upload = tokio::spawn({
            let cache = cache.clone();
            async move { cache.put_if(INDEX, Some(token), 3, &mut stream).await }
        });
        sender.write_all(b"ne").await.unwrap();
        assert_eq!(contents(&cache, key).await, b"old");
        drop(sender);
        assert!(upload.await.unwrap().is_err());
        assert_eq!(version(&cache).await, token);

        let plan = cache.plan_eviction(0, 1).await.unwrap();
        assert_eq!(
            replace(&cache, Some(token), b"new").await,
            CachePublication::Stored
        );
        assert_eq!(plan.apply().await.unwrap(), 0);
        assert_eq!(contents(&cache, key).await, b"new");
        let mut protected = cache.get(key).await.unwrap().unwrap();
        assert_eq!(
            cache
                .plan_eviction(0, 1)
                .await
                .unwrap()
                .apply()
                .await
                .unwrap(),
            1
        );
        assert!(cache.get(key).await.unwrap().is_none());
        repo.collect().await.unwrap();
        let mut bytes = Vec::new();
        protected.reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"new");
        drop(protected);
        repo.collect().await.unwrap();
        assert_eq!(cache.occupancy().await.unwrap().entries, 0);
        assert_eq!(
            replace(&cache, None, b"replayed").await,
            CachePublication::Stored
        );
    }
    let reopened = Cache::open(Repository::local(&path).await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        contents(&reopened, CacheKey::Index(INDEX)).await,
        b"replayed"
    );
}
