//! Amortize durable publication across already waiting small writes.
use crate::{Cache, CacheKey, Error};
use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::{Mutex as Gate, oneshot};

pub const MAX_BYTES: u64 = 64 * 1024;
const GROUP: usize = 16;

#[derive(Default)]
pub struct Queue {
    leader: Gate<()>,
    waiting: Mutex<VecDeque<Pending>>,
}

struct Pending {
    key: CacheKey,
    bytes: bytes::Bytes,
    committed: oneshot::Sender<()>,
}

impl Queue {
    pub async fn put(&self, cache: &Cache, key: CacheKey, bytes: Vec<u8>) -> Result<(), Error> {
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
        if outcome.is_ok() {
            return Ok(());
        }
        // Failed transaction or lost acknowledgement. Resolve each key
        // separately, including a possible committed winner.
        cache
            .put(key, bytes.len() as u64, &mut bytes.as_ref())
            .await?;
        Ok(())
    }

    async fn publish(cache: &Cache, batch: Vec<Pending>) {
        // Only coalesce requests collected before this operation starts.
        // Exact byte equality binds every caller to the verified input.
        let mut uploads = Vec::new();
        for request in &batch {
            let upload = (request.key, request.bytes.as_ref());
            if !uploads.contains(&upload) {
                uploads.push(upload);
            }
        }
        if cache.put_group(&uploads).await.is_ok() {
            for pending in batch {
                let _ = pending.committed.send(());
            }
        }
    }

    fn drain(&self) -> Vec<Pending> {
        let mut waiting = self.waiting.lock().unwrap();
        let mut batch = Vec::new();
        while batch.len() < GROUP {
            let Some(pending) = waiting.pop_front() else {
                break;
            };
            if !pending.committed.is_closed() {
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
