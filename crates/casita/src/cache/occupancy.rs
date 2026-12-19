//! Count payloads, not filesystem allocation or compressed pack sizes.
use super::{Cache, Error, corrupt, version_key};
use crate::repository::root_policy::{last_use, policy_key};
use std::collections::{HashMap, HashSet};

/// Logical byte counts at one repository revision. Other applications may retain bytes, so shared and reclaimable need not
/// partition unique payload bytes. Active readers may delay reclamation.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct CacheOccupancy {
    /// Named entries including aliases.
    pub entries: u64,
    /// Sum of all entry lengths including aliases.
    pub logical_bytes: u64,
    /// Distinct payload bytes reachable from the cache.
    pub unique_bytes: u64,
    /// Also reachable from a permanent root, including indirectly.
    pub shared_bytes: u64,
    /// Unique bytes reachable only through this cache's evictable roots.
    pub reclaimable_bytes: u64,
}

impl Cache {
    pub(super) fn prefix(&self) -> String {
        format!("casita-cache/{}/", blake3::Hash::from(self.id))
    }

    /// Account for aliases and for non-cache roots retaining the same
    /// payload. Other applications' evictable roots also block reclamation
    /// but do not count as permanent sharing. Validate live cache bindings
    /// at this same revision before reporting their occupancy.
    pub async fn occupancy(&self) -> Result<CacheOccupancy, Error> {
        let reader = self.repository.metadata_reader().await?;
        let roots = reader.roots().await?;
        let mut report = CacheOccupancy::default();
        let prefix = self.prefix();
        let mut payloads = HashMap::new();
        let mut permanent = Vec::new();
        let mut other = Vec::new();
        for batch in roots.chunks(1024) {
            let mut versions = Vec::new();
            let keys = batch
                .iter()
                .map(|r| policy_key(r.name()))
                .collect::<Vec<_>>();
            for (root, policy) in batch.iter().zip(reader.get(&keys).await?) {
                let target = root.target();
                let owned = root.name().as_str().strip_prefix(&prefix);
                if let Some(binding) = owned {
                    let record = reader
                        .object(target)
                        .await?
                        .ok_or_else(|| corrupt("missing cache payload"))?;
                    if !record.links().is_empty() {
                        return Err(corrupt("expected opaque cache payload"));
                    }
                    let (kind, name) = binding
                        .split_once('/')
                        .ok_or_else(|| corrupt("invalid cache binding"))?;
                    let digest = blake3::Hash::from_hex(name)
                        .map_err(|_| corrupt("invalid cache address"))?;
                    if digest.to_hex().as_str() != name {
                        return Err(corrupt("noncanonical cache address"));
                    }
                    match kind {
                        "index" => versions.push(version_key(root.name())),
                        "object" | "manifest" => {
                            if record.payload().digest().as_bytes() != digest.as_bytes() {
                                return Err(corrupt("cache root has the wrong digest"));
                            }
                        }
                        _ => return Err(corrupt("invalid cache binding")),
                    }
                    let size = record.payload_size();
                    report.entries += 1;
                    report.logical_bytes = report
                        .logical_bytes
                        .checked_add(size)
                        .ok_or_else(|| corrupt("cache size overflow"))?;
                    payloads.insert(record.payload(), size);
                }
                if policy.as_deref().and_then(last_use).is_none() {
                    permanent.push(target.clone());
                } else if owned.is_none() {
                    other.push(target.clone());
                }
            }
            if !versions.is_empty()
                && reader
                    .get(&versions)
                    .await?
                    .iter()
                    .any(|token| token.as_ref().is_none_or(|value| value.len() != 32))
            {
                return Err(corrupt("missing or invalid cache index version"));
            }
        }
        report.unique_bytes = payloads.values().sum();
        // Visit permanent closures first, so aliases through another
        // evictable root cannot hide a permanent reference.
        let mut seen = HashSet::new();
        for (index, pending) in [&mut permanent, &mut other].into_iter().enumerate() {
            while let Some(key) = pending.pop() {
                if !seen.insert(key.clone()) {
                    continue;
                }
                let record = reader
                    .object(&key)
                    .await?
                    .ok_or_else(|| corrupt("missing retained payload"))?;
                payloads.remove(&record.payload());
                pending.extend(record.links().iter().cloned());
            }
            if index == 0 {
                report.shared_bytes = report.unique_bytes - payloads.values().sum::<u64>();
            }
        }
        report.reclaimable_bytes = payloads.values().sum();
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CacheKey, Repository, RootName};

    #[tokio::test]
    async fn occupancy_rejects_missing_index_versions() {
        let repo = Repository::memory().unwrap();
        let cache = Cache::open(repo.clone()).await.unwrap();
        let key = CacheKey::Index([42; 32]);
        cache
            .put_if([42; 32], None, 3, &mut &b"one"[..])
            .await
            .unwrap();
        assert_eq!(cache.occupancy().await.unwrap().entries, 1);
        let change = crate::MetadataChange::Delete {
            key: version_key(&cache.root_name(key)),
        };
        repo.commit(Vec::new(), vec![change]).await.unwrap();
        assert!(cache.get(key).await.is_err());
        assert!(cache.occupancy().await.is_err());
    }

    #[tokio::test]
    async fn occupancy_rejects_wrong_immutable_bindings() {
        let repo = Repository::memory().unwrap();
        let cache = Cache::open(repo.clone()).await.unwrap();
        let key = CacheKey::Object(blake3::hash(b"one").into());
        cache.put(key, 3, &mut &b"one"[..]).await.unwrap();
        let target = repo.root(&cache.root_name(key)).await.unwrap().unwrap();
        let other = CacheKey::Manifest(blake3::hash(b"two").into());
        repo.set_root(cache.root_name(other), target).await.unwrap();
        assert!(cache.occupancy().await.is_err());
    }

    #[tokio::test]
    async fn aliases_share_bytes_with_permanent_roots() {
        let repo = Repository::memory().unwrap();
        let cache = Cache::open(repo.clone()).await.unwrap();
        let digest = blake3::hash(b"abc").into();
        let object = CacheKey::Object(digest);
        for key in [object, CacheKey::Manifest(digest)] {
            cache.put(key, 3, &mut &b"abc"[..]).await.unwrap();
        }
        let name = RootName::try_from("permanent").unwrap();
        let target = repo.root(&cache.root_name(object)).await.unwrap().unwrap();
        repo.set_root(name.clone(), target.clone()).await.unwrap();
        repo.collect().await.unwrap();
        assert_eq!(
            cache.occupancy().await.unwrap(),
            CacheOccupancy {
                entries: 2,
                logical_bytes: 6,
                unique_bytes: 3,
                shared_bytes: 3,
                reclaimable_bytes: 0,
            }
        );
        assert!(repo.remove_root(&name, &target).await.unwrap());
        assert_eq!(cache.occupancy().await.unwrap().reclaimable_bytes, 3);
    }
}
