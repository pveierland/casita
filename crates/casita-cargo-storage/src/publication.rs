//! Amortize durable publication across already waiting small writes.
use crate::{Cache, CacheKey, CachePublication, Error};
use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::{Mutex as Gate, oneshot};

const MAX_BYTES: u64 = 256 * 1024;
const GROUP: usize = 16;
// Keep a single durable transaction below the original 1 MiB payload budget.
const MAX_GROUP_BYTES: usize = 1024 * 1024;

/// With just one other writer, waiting behind its commit serializes
/// independent medium uploads. Keep small inputs on the shared queue.
pub fn should_group(size: u64, active: usize) -> bool {
    size <= 64 * 1024 || (size <= MAX_BYTES && active >= 3)
}

#[derive(Default)]
pub struct Queue {
    leader: Gate<()>,
    waiting: Mutex<VecDeque<Pending>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Committed,
    Conflict,
    Retry,
}

struct Pending {
    key: CacheKey,
    bytes: bytes::Bytes,
    committed: oneshot::Sender<Outcome>,
}

impl Queue {
    pub async fn put(
        &self,
        cache: &Cache,
        key: CacheKey,
        bytes: Vec<u8>,
    ) -> Result<CachePublication, Error> {
        let bytes = bytes::Bytes::from(bytes);
        let (committed, mut response) = oneshot::channel();
        {
            let mut waiting = self.waiting.lock().unwrap();
            waiting.retain(|request| !request.committed.is_closed());
            waiting.push_back(Pending {
                key,
                bytes: bytes.clone(),
                committed,
            });
        }
        // Never wait for a batch to fill. Anyone can drive the next commit.
        // A cancelled leader drops the senders and releases the gate.
        let outcome = loop {
            tokio::select! {
                biased;
                result = &mut response => break result,
                _leader = self.leader.lock() => {
                    let batch = self.drain();
                    if !batch.is_empty() {
                        Self::publish(cache, batch).await;
                    }
                }
            }
        };
        match outcome {
            Ok(Outcome::Committed) => return Ok(CachePublication::Stored),
            Ok(Outcome::Conflict) => return Ok(CachePublication::Conflict),
            Ok(Outcome::Retry) | Err(_) => {}
        }
        // Failed transaction or lost acknowledgement. Resolve each key
        // separately, including a possible committed winner.
        if let CacheKey::Index(index) = key {
            // A lost acknowledgement may represent our own winning commit.
            // Only retry conditional writes after a definite check failure.
            outcome.map_err(|_| Error::Backend)?;
            return Ok(cache
                .put_if(index, None, bytes.len() as u64, &mut bytes.as_ref())
                .await?);
        }
        cache
            .put(key, bytes.len() as u64, &mut bytes.as_ref())
            .await?;
        Ok(CachePublication::Stored)
    }

    async fn publish(cache: &Cache, batch: Vec<Pending>) {
        // Only coalesce requests collected before this operation starts.
        // Exact byte equality binds every caller to the verified input.
        if matches!(batch[0].key, CacheKey::Index(_)) {
            Self::publish_indexes(cache, batch).await;
            return;
        }
        let mut uploads = Vec::new();
        for request in &batch {
            let upload = (request.key, request.bytes.as_ref());
            if !uploads.contains(&upload) {
                uploads.push(upload);
            }
        }
        if cache.put_group(&uploads).await.is_ok() {
            for pending in batch {
                let _ = pending.committed.send(Outcome::Committed);
            }
        }
    }

    async fn publish_indexes(cache: &Cache, batch: Vec<Pending>) {
        // A present root is a definitive conflict at this snapshot. Never
        // stage its replacement or let it force unrelated creates to retry.
        // Absence is speculative and must still be checked at commit.
        let Ok(snapshot) = cache.repository().metadata_reader().await else {
            return;
        };
        let mut fresh = Vec::with_capacity(batch.len());
        let mut duplicates = Vec::new();
        for pending in batch {
            if fresh.iter().any(|item: &Pending| item.key == pending.key) {
                duplicates.push(pending.committed);
                continue;
            }
            match snapshot.root(&cache.root_name(pending.key)).await {
                Ok(Some(_)) => {
                    let _ = pending.committed.send(Outcome::Conflict);
                }
                Ok(None) => fresh.push(pending),
                Err(_) => return,
            }
        }
        drop(snapshot);
        if fresh.is_empty() {
            return;
        }
        let uploads: Vec<_> = fresh.iter().map(|p| (p.key, p.bytes.as_ref())).collect();
        let Ok(publication) = cache.create_indexes(&uploads).await else {
            // No acknowledgement after an ambiguous failure.
            return;
        };
        let outcome = match publication {
            CachePublication::Stored => Outcome::Committed,
            CachePublication::Conflict => Outcome::Retry,
        };
        for pending in fresh {
            let _ = pending.committed.send(outcome);
        }
        // Only the selected create can win. A concurrent write that
        // rejected the transaction requires independent checks for all.
        for duplicate in duplicates {
            let _ = duplicate.send(match publication {
                CachePublication::Stored => Outcome::Conflict,
                CachePublication::Conflict => Outcome::Retry,
            });
        }
    }

    fn drain(&self) -> Vec<Pending> {
        let mut waiting = self.waiting.lock().unwrap();
        let mut batch = Vec::new();
        let mut remaining = MAX_GROUP_BYTES;
        while batch.len() < GROUP {
            let Some(pending) = waiting.pop_front() else {
                break;
            };
            if !pending.committed.is_closed() {
                if pending.bytes.len() > remaining {
                    waiting.push_front(pending);
                    break;
                }
                remaining -= pending.bytes.len();
                batch.push(pending);
            }
        }
        batch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_waiter_cannot_cancel_another_upload() {
        let cache = Cache::open(casita::Repository::memory().unwrap())
            .await
            .unwrap();
        let queue = Queue::default();
        let key = CacheKey::Object(blake3::hash(b"abc").into());
        let leader = queue.leader.lock().await;
        let mut first = Box::pin(queue.put(&cache, key, b"abc".to_vec()));
        let mut next = Box::pin(queue.put(&cache, key, b"abc".to_vec()));
        tokio::select! {
            biased;
            _ = &mut first => panic!(),
            _ = &mut next => panic!(),
            _ = std::future::ready(()) => {}
        }
        drop(first);
        drop(leader);
        next.await.unwrap();
        assert!(cache.get(key).await.unwrap().is_some());
        let (a, b) = tokio::join!(
            queue.put(&cache, key, b"bad".to_vec()),
            queue.put(&cache, key, b"abc".to_vec())
        );
        assert!(a.is_err());
        b.unwrap();
    }

    #[test]
    fn medium_uploads_need_a_backlog() {
        assert!(should_group(64 * 1024, 1));
        assert!(!should_group(64 * 1024 + 1, 2));
        assert!(should_group(64 * 1024 + 1, 3));
        assert!(should_group(MAX_BYTES, 3));
        assert!(!should_group(MAX_BYTES + 1, 16));
    }

    #[tokio::test]
    async fn medium_uploads_split_at_the_transaction_budget() {
        let queue = Queue::default();
        let mut replies = Vec::new();
        for id in 0..5 {
            let (committed, reply) = oneshot::channel();
            replies.push(reply);
            queue.waiting.lock().unwrap().push_back(Pending {
                key: CacheKey::Object([id; 32]),
                bytes: bytes::Bytes::from(vec![id; MAX_BYTES as usize]),
                committed,
            });
        }
        assert_eq!(queue.drain().len(), 4);
        assert_eq!(queue.drain()[0].key, CacheKey::Object([4; 32]));
    }

    #[tokio::test]
    async fn conditional_creates_have_independent_versions_and_no_partial_commits() {
        let cache = Cache::open(casita::Repository::memory().unwrap())
            .await
            .unwrap();
        let keys = [1, 2, 3].map(|id| CacheKey::Index([id; 32]));
        let [a, b, c] = keys;
        assert_eq!(
            cache.create_indexes(&[(a, b"x"), (b, b"x")]).await.unwrap(),
            CachePublication::Stored
        );
        assert_ne!(
            cache.get(a).await.unwrap().unwrap().version,
            cache.get(b).await.unwrap().unwrap().version
        );
        assert_eq!(
            cache.create_indexes(&[(c, b"y"), (b, b"y")]).await.unwrap(),
            CachePublication::Conflict
        );
        assert!(cache.get(c).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn replay_and_duplicate_creates_do_not_split_fresh_publication() {
        let cache = Cache::open(casita::Repository::memory().unwrap())
            .await
            .unwrap();
        cache
            .put_if([1; 32], None, 3, &mut &b"old"[..])
            .await
            .unwrap();
        let old = CacheKey::Index([1; 32]);
        let version = cache.get(old).await.unwrap().unwrap().version;
        let mut batch = Vec::new();
        let mut replies = Vec::new();
        for id in [1, 2, 2, 3] {
            let (committed, reply) = oneshot::channel();
            batch.push(Pending {
                key: CacheKey::Index([id; 32]),
                bytes: bytes::Bytes::from_static(b"new"),
                committed,
            });
            replies.push(reply);
        }
        let (_, timings) = casita::CacheTimings::measure(Queue::publish(&cache, batch)).await;
        assert_eq!(timings.commits, 1);
        use Outcome::{Committed, Conflict};
        for (reply, expected) in replies
            .into_iter()
            .zip([Conflict, Committed, Conflict, Committed])
        {
            assert_eq!(reply.await.unwrap(), expected);
        }
        assert_eq!(cache.get(old).await.unwrap().unwrap().version, version);
    }

    #[tokio::test]
    async fn identical_waiters_share_one_commit() {
        let cache = Cache::open(casita::Repository::memory().unwrap())
            .await
            .unwrap();
        let key = CacheKey::Object(blake3::hash(b"abc").into());
        let (requests, replies): (Vec<_>, Vec<_>) = (0..GROUP)
            .map(|_| {
                let (committed, reply) = oneshot::channel();
                (
                    Pending {
                        key,
                        bytes: bytes::Bytes::from_static(b"abc"),
                        committed,
                    },
                    reply,
                )
            })
            .unzip();
        let (_, cost) = casita::CacheTimings::measure(Queue::publish(&cache, requests)).await;
        assert_eq!(cost.commits, 1);
        for reply in replies {
            reply.await.unwrap();
        }
    }
}
