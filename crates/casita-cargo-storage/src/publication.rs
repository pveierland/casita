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
    committed: oneshot::Sender<Result<(), Error>>,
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
        if let Ok(result) = outcome {
            return result;
        }
        // Failed transaction or lost acknowledgement. Resolve each key
        // separately, including a possible committed winner.
        cache
            .put(key, bytes.len() as u64, &mut bytes.as_ref())
            .await?;
        Ok(())
    }

    async fn publish(cache: &Cache, batch: Vec<Pending>) {
        let uploads: Vec<_> = batch.iter().map(|p| (p.key, p.bytes.as_ref())).collect();
        if uploads.len() == 1 {
            let (key, mut body) = uploads[0];
            let result = cache
                .put(key, body.len() as u64, &mut body)
                .await
                .map_err(Error::from);
            let pending = batch.into_iter().next().unwrap();
            let _ = pending.committed.send(result);
        } else if cache.put_group(&uploads).await.is_ok() {
            for pending in batch {
                let _ = pending.committed.send(Ok(()));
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
