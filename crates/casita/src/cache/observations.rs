//! A short read burst may share one revision, never a payload verifier.
use super::*;
use crate::{ObjectKey, RetainedReader};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

const WINDOW: Duration = Duration::from_millis(25);
const MAX_KEYS: usize = 64;

#[derive(Clone, Default)]
pub(super) struct Readers(Arc<Mutex<Option<Arc<Snapshot>>>>);

impl Readers {
    pub async fn current(&self, repo: &Repository) -> Result<Arc<Snapshot>, Error> {
        let cached = self.0.lock().unwrap().clone();
        if let Some(snapshot) = cached
            && Instant::now() < snapshot.until
            && repo.metadata_reader().await?.revision() == snapshot.reader.revision()
        {
            return Ok(snapshot);
        }
        let snapshot = Snapshot::open(repo).await?;
        *self.0.lock().unwrap() = Some(snapshot.clone());
        let held = Arc::downgrade(&snapshot);
        let readers = Arc::downgrade(&self.0);
        let until = snapshot.until;
        tokio::spawn(async move {
            tokio::time::sleep_until(until).await;
            if let (Some(readers), Some(held)) = (readers.upgrade(), held.upgrade()) {
                let mut current = readers.lock().unwrap();
                if current.as_ref().is_some_and(|s| Arc::ptr_eq(s, &held)) {
                    current.take();
                }
            }
        });
        Ok(snapshot)
    }
}

#[derive(Clone)]
pub(super) struct Observation {
    pub target: ObjectKey,
    pub version: Option<[u8; 32]>,
}

pub(super) struct Snapshot {
    pub reader: RetainedReader,
    until: Instant,
    entries: Mutex<HashMap<CacheKey, Observation>>,
}

impl Snapshot {
    pub async fn open(repo: &Repository) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            reader: repo.retained_reader().await?,
            until: Instant::now() + WINDOW,
            entries: Default::default(),
        }))
    }

    pub async fn lookup(&self, cache: &Cache, key: CacheKey) -> Result<Option<Observation>, Error> {
        if let Some(entry) = self.entries.lock().unwrap().get(&key) {
            return Ok(Some(entry.clone()));
        }
        let name = cache.root_name(key);
        let Some(target) = self.reader.root(&name).await? else {
            return Ok(None);
        };
        let version = match key {
            CacheKey::Index(_) => {
                let record = self.reader.get(&[version_key(&name)]).await?;
                let token = record[0]
                    .as_deref()
                    .ok_or_else(|| corrupt("missing index version"))?;
                Some(
                    token
                        .try_into()
                        .map_err(|_| corrupt("invalid index version"))?,
                )
            }
            _ => None,
        };
        let entry = Observation { target, version };
        let mut entries = self.entries.lock().unwrap();
        if entries.len() < MAX_KEYS {
            entries.insert(key, entry.clone());
        }
        Ok(Some(entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn idle_burst_releases_its_snapshot_without_a_follow_up_lookup() {
        let repository = Repository::memory().unwrap();
        let readers = Readers::default();
        let snapshot = readers.current(&repository).await.unwrap();
        let again = readers.current(&repository).await.unwrap();
        assert!(Arc::ptr_eq(&snapshot, &again));
        let retained = Arc::downgrade(&snapshot);
        drop((snapshot, again));
        tokio::task::yield_now().await;
        tokio::time::advance(WINDOW + Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(retained.upgrade().is_none());
    }
}
