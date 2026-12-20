//! Compare repeated root scans and touches with a bounded eviction plan.
use casita::{Cache, CacheKey, Repository};
use std::time::Instant;

#[tokio::main]
async fn main() {
    let count: usize = std::env::args().nth(1).unwrap().parse().unwrap();
    assert!(count >= 2);
    let repo = Repository::memory().unwrap();
    let cache = Cache::open(repo.clone()).await.unwrap();
    let key = |i: usize| CacheKey::Object(blake3::hash(&i.to_le_bytes()).into());
    let size = std::mem::size_of::<usize>() as u64;
    for i in 0..count {
        cache
            .put(key(i), size, &mut &i.to_le_bytes()[..])
            .await
            .unwrap();
    }
    let hit = cache.get(key(0)).await.unwrap().unwrap();
    let root = cache.root_name(key(0));
    let start = Instant::now();
    for _ in 0..32 {
        repo.touch_root(&root, hit.reader.record().key())
            .await
            .unwrap();
    }
    let touch_ns = start.elapsed().as_nanos();
    let start = Instant::now();
    let mut writes = 0;
    for _ in 0..32 {
        if cache.record_access(key(0), &hit).await.unwrap() {
            writes += 1;
        }
    }
    let tracked_ns = start.elapsed().as_nanos();
    assert_eq!(writes, 0);
    let limit: usize = std::env::args()
        .nth(2)
        .map_or(32, |value| value.parse().unwrap());
    let start = Instant::now();
    let plan = cache.plan_eviction(0, limit).await.unwrap();
    let selection_ns = start.elapsed().as_nanos();
    assert_eq!(plan.entries(), count.min(limit));
    let start = Instant::now();
    let released = plan.apply().await.unwrap();
    let apply_ns = start.elapsed().as_nanos();
    assert_eq!(released, count.min(limit));
    assert_eq!(
        cache.occupancy().await.unwrap().entries,
        (count - released) as u64
    );
    println!(
        "{}",
        serde_json::json!({"roots":count,"limit":limit,"selection_ns":selection_ns,"apply_ns":apply_ns,
        "ordinary_touch_ns":touch_ns,"tracked_ns":tracked_ns,"ordinary_writes":32,"tracked_writes":writes,"released":released})
    );
}
