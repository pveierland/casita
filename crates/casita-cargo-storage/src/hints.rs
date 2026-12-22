//! Skip repeated policy lookups for a short burst. Never cache a hit,
//! a reader or permission to serve bytes here.
use casita::CacheKey;
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(1);
const SLOTS: usize = 256;
type Binding = (CacheKey, Option<[u8; 32]>);

pub struct Hints(Mutex<[Option<(Binding, Instant)>; SLOTS]>);

impl Default for Hints {
    fn default() -> Self {
        Self(Mutex::new([None; SLOTS]))
    }
}

fn slot(key: CacheKey) -> usize {
    match key {
        CacheKey::Object(hash) | CacheKey::Manifest(hash) | CacheKey::Index(hash) => {
            hash[0] as usize
        }
    }
}

impl Hints {
    pub fn recent(&self, binding: Binding, now: Instant) -> bool {
        self.0.lock().unwrap()[slot(binding.0)]
            .is_some_and(|(previous, at)| previous == binding && now.duration_since(at) < WINDOW)
    }

    pub fn checked(&self, binding: Binding, at: Instant) {
        self.0.lock().unwrap()[slot(binding.0)] = Some((binding, at));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_replacement_and_collisions_require_a_fresh_check() {
        let hints = Hints::default();
        let now = Instant::now();
        let key = CacheKey::Index([1; 32]);
        let binding = (key, Some([2; 32]));
        assert!(!hints.recent(binding, now));
        hints.checked(binding, now);
        assert!(hints.recent(binding, now));
        assert!(!hints.recent(binding, now + WINDOW));
        assert!(!hints.recent((key, Some([3; 32])), now));
        assert!(!hints.recent((CacheKey::Object([1; 32]), None), now));
    }
}
