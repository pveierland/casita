//! Repository-local cache for clients that manage their own opaque indexes.

mod observations;
mod occupancy;
mod pressure;
mod recovery;
pub use pressure::CacheEviction;
pub(crate) mod timings;
use crate::RootRetention;
use crate::VerifiedReader;
use crate::api::ApplicationResult;
use crate::metadata::MetadataError;
use crate::repository::RepositoryError;
use crate::repository::root_policy::policy_change;
use crate::{
    Error, ErrorKind, MetadataChange, MetadataCheck, MetadataCommitResult, MetadataKey,
    NamespaceId, Repository, RootName,
};
pub use occupancy::CacheOccupancy;
use tokio::io::{AsyncRead, AsyncReadExt};

/// A cache address. Objects and manifests use the BLAKE3 hash of the raw bytes.
/// An index is named independently of its contents.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum CacheKey {
    /// Immutable object payload.
    Object([u8; 32]),
    /// Immutable manifest payload.
    Manifest([u8; 32]),
    /// Mutable index.
    Index([u8; 32]),
}

/// A persistent cache bound to a repository's application metadata.
/// All cache roots permit eviction under local disk pressure. Each cache key
/// retains its payload independently, even before publication of an index.
/// The cache owns its generated root prefix and the `casita.cache.v1` namespace.
#[derive(Clone)]
pub struct Cache {
    repository: Repository,
    observations: Option<observations::Readers>,
    id: [u8; 32],
}

fn metadata_key(key: impl Into<bytes::Bytes>) -> MetadataKey {
    MetadataKey::new(
        NamespaceId::try_from("casita.cache.v1").expect("valid namespace"),
        key,
    )
}

fn nonce() -> Result<[u8; 32], Error> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|error| {
        Error::classified(ErrorKind::Backend, std::io::Error::other(error.to_string()))
    })?;
    Ok(bytes)
}

impl Cache {
    /// Initialize or recover the identity using a checked application record.
    /// Concurrent initializers adopt the winning value.
    pub async fn open(repository: Repository) -> Result<Self, Error> {
        let key = metadata_key("identity");
        loop {
            if let Some(cache) = Self::existing(repository.clone()).await? {
                return Ok(cache);
            }
            let id = nonce()?;
            let result = repository
                .commit(
                    vec![MetadataCheck::Record {
                        key: key.clone(),
                        expected: None,
                    }],
                    vec![MetadataChange::Set {
                        key: key.clone(),
                        value: id.to_vec().into(),
                    }],
                )
                .await?;
            if matches!(result, MetadataCommitResult::Committed { .. }) {
                return Ok(Self {
                    repository,
                    id,
                    observations: None,
                });
            }
        }
    }

    /// Inspect an existing cache without initializing an identity.
    pub async fn existing(repository: Repository) -> Result<Option<Self>, Error> {
        let key = metadata_key("identity");
        let records = repository.get(&[key]).await?;
        let Some(value) = &records[0] else {
            return Ok(None);
        };
        let id = value
            .as_ref()
            .try_into()
            .map_err(|_| corrupt("invalid cache identity"))?;
        Ok(Some(Self {
            repository,
            id,
            observations: None,
        }))
    }

    /// Persistent identity for detecting repository replacement.
    pub fn id(&self) -> &[u8; 32] {
        &self.id
    }

    /// The cache's reserved root name for this address.
    pub fn root_name(&self, key: CacheKey) -> RootName {
        let kind = match key {
            CacheKey::Object(_) => "object",
            CacheKey::Manifest(_) => "manifest",
            CacheKey::Index(_) => "index",
        };
        let (CacheKey::Object(bytes) | CacheKey::Manifest(bytes) | CacheKey::Index(bytes)) = key;
        let id = blake3::Hash::from(self.id);
        let name = blake3::Hash::from(bytes);
        RootName::try_from(format!("casita-cache/{id}/{kind}/{name}").as_str())
            .expect("fixed cache name")
    }

    /// Access the underlying repository for administration.
    pub fn repository(&self) -> &Repository {
        &self.repository
    }
}

/// A protected cache read. Keep the reader until all bytes have been consumed.
pub struct CacheHit {
    /// Stream that authenticates content before returning it.
    pub reader: VerifiedReader,
    /// Raw payload length.
    pub size: u64,
    /// Version from the same snapshot, present only for indexes.
    pub version: Option<[u8; 32]>,
}

fn invalid(message: &'static str) -> Error {
    Error::classified(ErrorKind::InvalidInput, std::io::Error::other(message))
}

fn corrupt(message: &'static str) -> Error {
    Error::classified(ErrorKind::Corrupt, std::io::Error::other(message))
}

impl CacheKey {
    fn digest(self) -> Result<[u8; 32], Error> {
        match self {
            Self::Object(hash) | Self::Manifest(hash) => Ok(hash),
            Self::Index(_) => Err(invalid("index requires conditional publication")),
        }
    }
}

impl Cache {
    /// Keep one protected snapshot for a short burst of requests. Every
    /// reuse checks the current repository revision and opens a fresh verifier.
    /// Requires a running Tokio runtime with timers.
    pub fn with_read_reuse(mut self) -> Self {
        self.observations = Some(Default::default());
        self
    }

    /// Return a verified stream from the same protected snapshot as the root.
    pub async fn get(&self, key: CacheKey) -> Result<Option<CacheHit>, Error> {
        let snapshot = match &self.observations {
            Some(readers) => readers.current(&self.repository).await?,
            None => observations::Snapshot::open(&self.repository).await?,
        };
        let Some(observed) = snapshot.lookup(self, key).await? else {
            return Ok(None);
        };
        let reader = snapshot
            .reader
            .open_verified(&observed.target)
            .await?
            .ok_or_else(|| corrupt("missing cache object"))?;
        if let CacheKey::Object(digest) | CacheKey::Manifest(digest) = key
            && reader.record().payload().digest().as_bytes() != &digest
        {
            return Err(corrupt("cache root has the wrong digest"));
        }
        let version = observed.version;
        let size = reader.record().payload_size();
        Ok(Some(CacheHit {
            reader,
            size,
            version,
        }))
    }

    /// Reuse verified winners and publish the remaining distinct immutable
    /// keys together. A failed check leaves every new key unpublished.
    pub async fn put_group(&self, uploads: &[(CacheKey, &[u8])]) -> Result<(), Error> {
        let metadata = self.repository.metadata_reader().await?;
        let mut fresh = Vec::new();
        for &(key, bytes) in uploads {
            let digest = key.digest()?;
            if metadata.root(&self.root_name(key)).await?.is_some()
                && self.winner(key, bytes.len() as u64).await?
            {
                if blake3::hash(bytes).as_bytes() != &digest {
                    return Err(invalid("cache payload digest mismatch"));
                }
                if let Some(record) = timings::current() {
                    record.lock().unwrap().reused += 1;
                }
            } else {
                fresh.push((key, bytes));
            }
        }
        drop(metadata);
        self.put_new(&fresh).await
    }

    /// Atomically publish a batch of distinct absent immutable keys. A failed
    /// check rejects the entire batch, so callers can retry independently.
    pub async fn put_new(&self, uploads: &[(CacheKey, &[u8])]) -> Result<(), Error> {
        for (key, _) in uploads {
            key.digest()?;
        }
        match self.create_group(uploads).await? {
            CachePublication::Stored => Ok(()),
            CachePublication::Conflict => Err(Error::classified(
                ErrorKind::ImmutableConflict,
                std::io::Error::other("cache root changed during publication"),
            )),
        }
    }

    /// Atomically create distinct, absent indexes with independent versions.
    /// On conflict callers must resolve each conditional write separately.
    pub async fn create_indexes(
        &self,
        uploads: &[(CacheKey, &[u8])],
    ) -> Result<CachePublication, Error> {
        let mut seen = std::collections::HashSet::new();
        for (key, _) in uploads {
            if !matches!(key, CacheKey::Index(_)) {
                return Err(invalid("expected index keys"));
            }
            if !seen.insert(key) {
                return Ok(CachePublication::Conflict);
            }
        }
        self.create_group(uploads).await
    }

    async fn create_group(&self, uploads: &[(CacheKey, &[u8])]) -> Result<CachePublication, Error> {
        if uploads.is_empty() {
            return Ok(CachePublication::Stored);
        }
        let session = self.repository.inner.mutation_session().await.app()?;
        let mut staged = Vec::with_capacity(uploads.len());
        let mut checks = Vec::with_capacity(uploads.len());
        let mut changes = Vec::new();
        let timings = timings::current();
        for &(key, bytes) in uploads {
            let name = self.root_name(key);
            let payload = timings::timer(&timings, |t| &mut t.payload);
            let object = session.stage_blob(bytes).await.app()?;
            drop(payload);
            if matches!(key, CacheKey::Index(_)) {
                changes.push(MetadataChange::Set {
                    key: version_key(&name),
                    value: nonce()?.to_vec().into(),
                });
            } else if object.record().payload().digest().as_bytes() != &key.digest()? {
                return Err(invalid("cache payload digest mismatch"));
            }
            checks.push(MetadataCheck::Root {
                name: name.clone(),
                expected: None,
            });
            changes.push(policy_change(&name, RootRetention::Evictable));
            changes.push(MetadataChange::SetRoot {
                name,
                target: object.record().key().clone(),
            });
            staged.push(object);
        }
        match session.publish_with_metadata(staged, checks, changes).await {
            Ok(_) => Ok(CachePublication::Stored),
            Err(RepositoryError::Metadata(MetadataError::CheckFailed { .. })) => {
                Ok(CachePublication::Conflict)
            }
            Err(error) => Err(error).app(),
        }
    }

    // The winning reference must still open under collection protection.
    // Never trust a digest-shaped name or a matching metadata record alone.
    async fn winner(&self, key: CacheKey, size: u64) -> Result<bool, Error> {
        let Some(mut hit) = self.get(key).await? else {
            return Ok(false);
        };
        if hit.size != size {
            return Err(invalid("cache payload size mismatch"));
        }
        if tokio::io::copy(&mut hit.reader, &mut tokio::io::sink())
            .await
            .map_err(|_| corrupt("damaged cache winner"))?
            != size
        {
            return Err(corrupt("truncated cache winner"));
        }
        Ok(true)
    }

    /// Publish an immutable object or manifest after checking the entire upload.
    /// Even a duplicate upload must supply valid bytes.
    pub async fn put(
        &self,
        key: CacheKey,
        size: u64,
        reader: &mut (impl AsyncRead + Unpin),
    ) -> Result<(), Error> {
        let digest = key.digest()?;
        let name = self.root_name(key);
        if self.repository.root(&name).await?.is_some() && self.winner(key, size).await? {
            let mut hash = blake3::Hasher::new();
            let mut input = reader.take(size.saturating_add(1));
            let mut buffer = vec![0; 64 * 1024];
            let mut observed = 0u64;
            loop {
                let n = input
                    .read(&mut buffer)
                    .await
                    .map_err(|_| invalid("cannot read cache upload"))?;
                if n == 0 {
                    break;
                }
                observed += n as u64;
                hash.update(&buffer[..n]);
            }
            if observed != size || hash.finalize().as_bytes() != &digest {
                return Err(invalid("cache payload size or digest mismatch"));
            }
            if let Some(record) = timings::current() {
                record.lock().unwrap().reused += 1;
            }
            return Ok(());
        }
        let session = self.repository.inner.mutation_session().await.app()?;
        let timings = timings::current();
        let payload = timings::timer(&timings, |t| &mut t.payload);
        let staged = session
            .stage_blob_reader(&mut reader.take(size.saturating_add(1)))
            .await
            .app()?;
        drop(payload);
        let verification = timings::timer(&timings, |t| &mut t.verification);
        let record = staged.record();
        if record.payload_size() != size || record.payload().digest().as_bytes() != &digest {
            return Err(invalid("cache payload size or digest mismatch"));
        }
        let target = record.key().clone();
        let checks = vec![MetadataCheck::Root {
            name: name.clone(),
            expected: None,
        }];
        drop(verification);
        let changes = vec![
            policy_change(&name, RootRetention::Evictable),
            MetadataChange::SetRoot {
                name: name.clone(),
                target: target.clone(),
            },
        ];
        match session
            .publish_with_metadata(vec![staged], checks, changes)
            .await
        {
            Ok(_) => Ok(()),
            Err(RepositoryError::Metadata(MetadataError::CheckFailed { .. })) => {
                if self.winner(key, size).await? {
                    Ok(())
                } else {
                    Err(Error::classified(
                        ErrorKind::ImmutableConflict,
                        std::io::Error::other("cache root changed during publication"),
                    ))
                }
            }
            Err(error) => Err(error).app(),
        }
    }
}

/// Outcome of a conditional cache write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CachePublication {
    /// The new index and version committed together.
    Stored,
    /// The observed version is no longer current.
    Conflict,
}

fn version_key(name: &RootName) -> MetadataKey {
    metadata_key(name.as_str().as_bytes().to_vec())
}

impl Cache {
    /// Publish an opaque index only if absent (`None`) or still at the supplied
    /// version. Each successful publication issues a fresh random version,
    /// including when the underlying bytes have already been stored.
    pub async fn put_if(
        &self,
        key: [u8; 32],
        expected: Option<[u8; 32]>,
        size: u64,
        reader: &mut (impl AsyncRead + Unpin),
    ) -> Result<CachePublication, Error> {
        let name = self.root_name(CacheKey::Index(key));
        let version = version_key(&name);
        let current = self.repository.root(&name).await?;
        if current.is_some() != expected.is_some() {
            return Ok(CachePublication::Conflict);
        }
        let mut checks = vec![MetadataCheck::Root {
            name: name.clone(),
            expected: current,
        }];
        if let Some(token) = expected {
            checks.push(MetadataCheck::Record {
                key: version.clone(),
                expected: Some(token.to_vec().into()),
            });
        }
        let session = self.repository.inner.mutation_session().await.app()?;
        let timings = timings::current();
        let payload = timings::timer(&timings, |t| &mut t.payload);
        let staged = session
            .stage_blob_reader(&mut reader.take(size.saturating_add(1)))
            .await
            .app()?;
        drop(payload);
        let verification = timings::timer(&timings, |t| &mut t.verification);
        let record = staged.record();
        if record.payload_size() != size {
            return Err(invalid("index payload size mismatch"));
        }
        drop(verification);
        let changes = vec![
            policy_change(&name, RootRetention::Evictable),
            MetadataChange::SetRoot {
                name,
                target: record.key().clone(),
            },
            MetadataChange::Set {
                key: version,
                value: nonce()?.to_vec().into(),
            },
        ];
        match session
            .publish_with_metadata(vec![staged], checks, changes)
            .await
        {
            Ok(_) => Ok(CachePublication::Stored),
            Err(RepositoryError::Metadata(MetadataError::CheckFailed { .. })) => {
                Ok(CachePublication::Conflict)
            }
            Err(error) => Err(error).app(),
        }
    }
}

#[cfg(test)]
mod tests;
