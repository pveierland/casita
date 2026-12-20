//! A crash can leave unrooted bytes, or a version after generic pressure
//! eviction. Never recreate a root or infer a commit from staged bytes.
use super::{
    Cache, Error, MetadataChange, MetadataCheck, MetadataCommitResult, RootName, metadata_key,
};

impl Cache {
    /// Remove abandoned index tokens. A concurrent publication either
    /// supersedes our observation or installs its token after this delete.
    /// Run repository collection separately to reclaim unreferenced data.
    pub async fn prune_versions(&self) -> Result<usize, Error> {
        self.prune_versions_up_to(usize::MAX).await
    }

    /// Attempt at most `limit` conditional deletes of abandoned index tokens.
    /// A concurrent replacement consumes one attempt and remains untouched.
    pub async fn prune_versions_up_to(&self, limit: usize) -> Result<usize, Error> {
        let mut attempts = 0;
        let prefix = metadata_key(format!("{}index/", self.prefix()));
        let reader = self.repository.metadata_reader().await?;
        let mut removed = 0;
        let mut cursor = None;
        loop {
            let page = reader.scan(&prefix, cursor.as_ref(), 256).await?;
            for record in page.records {
                let Ok(raw) = std::str::from_utf8(&record.key.key) else {
                    continue;
                };
                let Ok(name) = RootName::try_from(raw) else {
                    continue;
                };
                if reader.root(&name).await?.is_some() {
                    continue;
                }
                if attempts == limit {
                    return Ok(removed);
                }
                attempts += 1;
                let checks = vec![
                    MetadataCheck::Root {
                        name,
                        expected: None,
                    },
                    MetadataCheck::Record {
                        key: record.key.clone(),
                        expected: Some(record.value),
                    },
                ];
                let changes = vec![MetadataChange::Delete { key: record.key }];
                if matches!(
                    self.repository.commit(checks, changes).await?,
                    MetadataCommitResult::Committed { .. }
                ) {
                    removed += 1;
                }
            }
            cursor = page.cursor;
            if cursor.is_none() {
                return Ok(removed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CacheKey, CachePublication, Repository};
    use tokio::io::AsyncReadExt;

    // Exit without unwinding the mutation or repository. These boundaries
    // exercise staged data, a lost commit acknowledgement and eviction
    // before physical collection, respectively.
    #[tokio::test]
    async fn interrupted_cache_writer() {
        let Some(path) = std::env::var_os("CASITA_TEST_INTERRUPTED_REPO") else {
            return;
        };
        let repo = Repository::local(path).await.unwrap();
        let cache = Cache::open(repo.clone()).await.unwrap();
        let phase = std::env::var("CASITA_TEST_INTERRUPT_PHASE").unwrap();
        let session = repo.inner.mutation_session().await.unwrap();
        let _abandoned = session.stage_blob(b"abandoned").await.unwrap();
        if phase == "ingest" {
            std::process::exit(71);
        }
        drop(_abandoned);
        drop(session);
        assert_eq!(
            cache
                .put_if([3; 32], None, 3, &mut &b"new"[..])
                .await
                .unwrap(),
            CachePublication::Stored
        );
        if phase == "commit" {
            std::process::exit(71);
        }
        assert!(repo.inner.evict_next_root().await.unwrap().is_some());
        std::process::exit(71);
    }

    #[tokio::test]
    async fn reopen_and_reclaim_is_idempotent() {
        for phase in ["ingest", "commit", "eviction"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("repo");
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "cache::recovery::tests::interrupted_cache_writer",
                ])
                .env("CASITA_TEST_INTERRUPTED_REPO", &path)
                .env("CASITA_TEST_INTERRUPT_PHASE", phase)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(71));
            let repo = Repository::local(path).await.unwrap();
            let cache = Cache::open(repo.clone()).await.unwrap();
            assert_eq!(
                cache.prune_versions().await.unwrap(),
                usize::from(phase == "eviction")
            );
            repo.collect().await.unwrap();
            assert_eq!(cache.prune_versions().await.unwrap(), 0);
            let second = repo.collect().await.unwrap();
            assert_eq!(second.logical_objects, 0);
            let key = CacheKey::Index([3; 32]);
            assert_eq!(cache.get(key).await.unwrap().is_some(), phase == "commit");
            assert_eq!(
                cache
                    .put_if([3; 32], None, 3, &mut &b"new"[..])
                    .await
                    .unwrap(),
                if phase == "commit" {
                    CachePublication::Conflict
                } else {
                    CachePublication::Stored
                }
            );
            let mut hit = cache.get(key).await.unwrap().unwrap();
            let mut data = Vec::new();
            hit.reader.read_to_end(&mut data).await.unwrap();
            assert_eq!(data, b"new");
            assert!(repo.fsck().await.unwrap().is_clean());
        }
    }
}
