//! Repository-local cache for clients that manage their own opaque indexes.

use crate::{
    Error, ErrorKind, MetadataChange, MetadataCheck, MetadataCommitResult, MetadataKey,
    NamespaceId, Repository, RootName,
};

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
/// The cache owns its generated root prefix and the `casita.cache.v1` namespace.
#[derive(Clone)]
pub struct Cache {
    repository: Repository,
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
            if let Some(value) = &repository.get(std::slice::from_ref(&key)).await?[0] {
                let id = value.as_ref().try_into().map_err(|_| {
                    Error::classified(
                        ErrorKind::Corrupt,
                        std::io::Error::other("invalid cache identity"),
                    )
                })?;
                return Ok(Self { repository, id });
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
                return Ok(Self { repository, id });
            }
        }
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

#[cfg(test)]
mod tests;
