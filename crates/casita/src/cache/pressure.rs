//! Select an oldest-first prefix once, then check every observed binding at
//! removal time. Never retry against a newer binding without re-planning.
use super::{Cache, CacheHit, CacheKey, corrupt, version_key};
use crate::repository::root_policy::{last_use, policy_key, policy_value};
use crate::{Error, MetadataChange, MetadataCheck, MetadataCommitResult, ObjectKey, RootName};
use bytes::Bytes;

struct Candidate {
    name: RootName,
    target: ObjectKey,
    policy: Bytes,
    version: Option<Bytes>,
    size: u64,
}

/// A snapshot-based, single-use plan. Does not hold a reader or block GC.
pub struct CacheEviction {
    cache: Cache,
    candidates: Vec<Candidate>,
    bytes: u64,
}

impl CacheEviction {
    /// Number of names selected, excluding permanent roots.
    pub fn entries(&self) -> usize {
        self.candidates.len()
    }

    /// Logical bytes selected. Aliases count separately.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Release unchanged bindings. A changed target, retention policy,
    /// recorded access or index version skips only that binding.
    pub async fn apply(self) -> Result<usize, Error> {
        let mut removed = 0;
        // Amortize a remote checkpoint over several unchanged bindings.
        // Split conflicts without refreshing any of the original observations.
        for batch in self.candidates.chunks(128) {
            let mut pending = vec![batch];
            while let Some(items) = pending.pop() {
                if self.remove_batch(items).await? {
                    removed += items.len();
                } else if items.len() > 1 {
                    let (left, right) = items.split_at(items.len() / 2);
                    pending.push(right);
                    pending.push(left);
                }
            }
        }
        Ok(removed)
    }

    async fn remove_batch(&self, items: &[Candidate]) -> Result<bool, Error> {
        let mut checks = Vec::with_capacity(items.len() * 3);
        let mut changes = Vec::with_capacity(items.len() * 3);
        for item in items {
            let policy = policy_key(&item.name);
            let version = version_key(&item.name);
            checks.extend([
                MetadataCheck::Root {
                    name: item.name.clone(),
                    expected: Some(item.target.clone()),
                },
                MetadataCheck::Record {
                    key: policy.clone(),
                    expected: Some(item.policy.clone()),
                },
                MetadataCheck::Record {
                    key: version.clone(),
                    expected: item.version.clone(),
                },
            ]);
            changes.extend([
                MetadataChange::RemoveRoot {
                    name: item.name.clone(),
                },
                MetadataChange::Delete { key: policy },
                MetadataChange::Delete { key: version },
            ]);
        }
        Ok(matches!(
            self.cache.repository.commit(checks, changes).await?,
            MetadataCommitResult::Committed { .. }
        ))
    }
}

impl Cache {
    /// Select up to `limit` oldest evictable names to reach a logical byte
    /// budget. A protected root or concurrent changes can leave excess bytes.
    pub async fn plan_eviction(&self, budget: u64, limit: usize) -> Result<CacheEviction, Error> {
        self.plan_eviction_idle(budget, limit, std::time::Duration::ZERO)
            .await
    }

    /// As [`Self::plan_eviction`], but keep bindings whose recorded access
    /// is younger than `minimum_idle`. Access updates are coalesced for one
    /// minute, so this is a retention preference, not a reader lease.
    pub async fn plan_eviction_idle(
        &self,
        budget: u64,
        limit: usize,
        minimum_idle: std::time::Duration,
    ) -> Result<CacheEviction, Error> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let snapshot = self.repository.metadata_reader().await?;
        let prefix =
            RootName::try_from(self.prefix().trim_end_matches('/')).expect("fixed cache prefix");
        let roots = snapshot.roots_under(&prefix).await?;
        let mut total = 0u64;
        let mut candidates = Vec::new();
        for batch in roots.chunks(1024) {
            let keys = batch
                .iter()
                .flat_map(|r| [policy_key(r.name()), version_key(r.name())])
                .collect::<Vec<_>>();
            let records = snapshot.get(&keys).await?;
            for (root, records) in batch.iter().zip(records.chunks_exact(2)) {
                let size = snapshot
                    .object(root.target())
                    .await?
                    .ok_or_else(|| corrupt("cache entry missing"))?
                    .payload_size();
                total = total
                    .checked_add(size)
                    .ok_or_else(|| corrupt("cache size overflow"))?;
                if let Some(policy) = &records[0]
                    && let Some(last) = last_use(policy)
                    && (minimum_idle.is_zero()
                        || now.saturating_sub(std::time::Duration::from_nanos(last))
                            >= minimum_idle)
                {
                    if records[1].as_ref().is_some_and(|token| token.len() != 32) {
                        return Err(corrupt("invalid cache version"));
                    }
                    candidates.push(Candidate {
                        name: root.name().clone(),
                        target: root.target().clone(),
                        policy: policy.clone(),
                        version: records[1].clone(),
                        size,
                    });
                }
            }
        }
        // Valid policies have a common version followed by big-endian nanos.
        let order = |a: &Candidate, b: &Candidate| {
            a.policy.cmp(&b.policy).then_with(|| a.name.cmp(&b.name))
        };
        if candidates.len() > limit {
            candidates.select_nth_unstable_by(limit, order);
            candidates.truncate(limit);
        }
        candidates.sort_unstable_by(order);
        let mut bytes = 0;
        candidates.retain(|item| {
            if total - bytes <= budget {
                return false;
            }
            bytes += item.size;
            true
        });
        Ok(CacheEviction {
            cache: self.clone(),
            candidates,
            bytes,
        })
    }

    /// Record a successful read at most once per minute per binding.
    /// The root, policy and index token must still match the verified read.
    pub fn record_access<'a>(
        &'a self,
        key: CacheKey,
        hit: &CacheHit,
    ) -> impl Future<Output = Result<bool, Error>> + Send + use<'a> {
        // Borrow only the binding, never the stream, across metadata I/O.
        let target = hit.reader.record().key().clone();
        let version = hit.version;
        async move {
            let name = self.root_name(key);
            let policy = policy_key(&name);
            let record = self.repository.get(std::slice::from_ref(&policy)).await?;
            let Some(previous) = record[0].as_deref().and_then(last_use) else {
                return Ok(false);
            };
            let value = policy_value();
            if last_use(&value).unwrap().saturating_sub(previous) < 60_000_000_000 {
                return Ok(false);
            }
            let checks = vec![
                MetadataCheck::Root {
                    name: name.clone(),
                    expected: Some(target),
                },
                MetadataCheck::Record {
                    key: policy.clone(),
                    expected: record[0].clone(),
                },
                MetadataCheck::Record {
                    key: version_key(&name),
                    expected: version.map(|v| Bytes::copy_from_slice(&v)),
                },
            ];
            let changes = vec![MetadataChange::Set { key: policy, value }];
            Ok(matches!(
                self.repository.commit(checks, changes).await?,
                MetadataCommitResult::Committed { .. }
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Repository, RootRetention};
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn only_one_concurrent_touch_advances_an_old_policy() {
        let repo = Repository::memory().unwrap();
        let cache = Cache::open(repo.clone()).await.unwrap();
        let key = CacheKey::Object(blake3::hash(b"old").into());
        cache.put(key, 3, &mut &b"old"[..]).await.unwrap();
        let change = MetadataChange::Set {
            key: policy_key(&cache.root_name(key)),
            value: Bytes::from_static(&[1, 0, 0, 0, 0, 0, 0, 0, 0]),
        };
        repo.commit(Vec::new(), vec![change]).await.unwrap();
        let idle = std::time::Duration::from_secs(3600);
        let stale = cache.plan_eviction_idle(0, 1, idle).await.unwrap();
        assert_eq!(stale.entries(), 1);
        let first = cache.get(key).await.unwrap().unwrap();
        let second = cache.get(key).await.unwrap().unwrap();
        let (a, b) = tokio::try_join!(
            cache.record_access(key, &first),
            cache.record_access(key, &second)
        )
        .unwrap();
        assert_ne!(a, b);
        assert_eq!(stale.apply().await.unwrap(), 0);
        assert_eq!(
            cache
                .plan_eviction_idle(0, 1, idle)
                .await
                .unwrap()
                .entries(),
            0
        );
    }

    #[tokio::test]
    async fn stale_plan_preserves_touched_replaced_and_permanent_bindings() {
        let repo = Repository::memory().unwrap();
        let cache = Cache::open(repo.clone()).await.unwrap();
        for id in 0..4 {
            cache
                .put_if([id; 32], None, 1, &mut &b"x"[..])
                .await
                .unwrap();
        }
        let key = |id| CacheKey::Index([id; 32]);
        let mut pinned = cache.get(key(3)).await.unwrap().unwrap();
        let hit = cache.get(key(0)).await.unwrap().unwrap();
        let plan = cache.plan_eviction(0, 4).await.unwrap();
        assert_eq!((plan.entries(), plan.bytes()), (4, 4));
        let token = cache.get(key(1)).await.unwrap().unwrap().version;
        let first = cache.root_name(key(0));
        let permanent = cache.root_name(key(2));
        tokio::try_join!(
            repo.touch_root(&first, hit.reader.record().key()),
            repo.set_root_retention(&permanent, RootRetention::Permanent),
        )
        .unwrap();
        cache
            .put_if([1; 32], token, 1, &mut &b"x"[..])
            .await
            .unwrap();
        assert_eq!(plan.apply().await.unwrap(), 1);
        assert!(cache.get(key(3)).await.unwrap().is_none());
        assert_eq!(pinned.reader.read_u8().await.unwrap(), b'x');
        assert_eq!(cache.plan_eviction(0, 1).await.unwrap().entries(), 1);
        assert_eq!(cache.plan_eviction(3, 5).await.unwrap().entries(), 0);
        assert!(!cache.record_access(key(0), &hit).await.unwrap());
    }
}
