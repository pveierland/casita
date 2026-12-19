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
