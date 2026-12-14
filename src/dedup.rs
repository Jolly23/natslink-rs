//! Shared, bounded FIFO deduplication, matching Go natslink v1.9.0.

use rapidhash::v3::{rapidhash_v3_seeded, RapidSecrets};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const DEFAULT_ENTRIES: usize = 4096;

/// Fast per-instance seeded 64-bit SplitMix64 mixer for pre-hashed `rapidhash`
/// values and caller-supplied `u64` keys, avoiding standard `HashMap` SipHash-1-3
/// overhead inside the shared mutex while spreading sequential integer keys.
struct KeyHasher(u64);

impl Hasher for KeyHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut x = self.0;
        for &b in bytes {
            x = (x ^ u64::from(b)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
        self.0 = x;
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        let x = (i ^ self.0 ^ (i >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let y = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = y ^ (y >> 31);
    }
}

#[derive(Clone, Copy)]
struct KeyBuildHasher {
    seed: u64,
}

impl BuildHasher for KeyBuildHasher {
    type Hasher = KeyHasher;

    #[inline]
    fn build_hasher(&self) -> KeyHasher {
        KeyHasher(self.seed)
    }
}

struct State {
    ring_keys: Box<[u64]>,
    ring_at: Box<[u64]>, // empty in capacity-only mode (window == 0), halving ring memory
    next: usize,
    filled: usize,
    seen: HashMap<u64, usize, KeyBuildHasher>,
}

/// Remembers the most recently inserted distinct 64-bit keys in a fixed FIFO.
/// Hits refresh neither insertion order nor age. Hashing happens outside the lock.
/// Share one `Arc<DedupSet>` across subscribers to collapse copies across subjects.
/// A 64-bit collision can suppress distinct content; this is not content validation.
/// Do not mix custom keys and payload hashes unless they share the same key space.
pub struct DedupSet {
    hash: RapidSecrets,
    entries: usize,
    window: Duration,
    base: Instant,
    state: Mutex<State>,
}

impl DedupSet {
    /// Zero entries selects 4096; a zero window disables age expiry.
    pub fn new(entries: usize, window: Duration) -> Self {
        let entries = if entries == 0 {
            DEFAULT_ENTRIES
        } else {
            entries
        };
        let ring_at = if window.is_zero() {
            Vec::new().into_boxed_slice()
        } else {
            vec![0_u64; entries].into_boxed_slice()
        };
        Self {
            // Randomize both seed and secrets; fixed-secret variants permit trivial
            // seed-independent collisions. The entire payload is hashed.
            hash: RapidSecrets::seed(rand::random()),
            entries,
            window,
            base: Instant::now(),
            state: Mutex::new(State {
                ring_keys: vec![0_u64; entries].into_boxed_slice(),
                ring_at,
                next: 0,
                filled: 0,
                // Pre-size 2x so `items <= full_capacity / 2`: hashbrown then clears
                // deletion tombstones via zero-allocation `rehash_in_place` instead of
                // doubling the table on the heap during live traffic.
                seen: HashMap::with_capacity_and_hasher(
                    entries.saturating_mul(2),
                    KeyBuildHasher {
                        seed: rand::random(),
                    },
                ),
            }),
        }
    }

    pub fn entries(&self) -> usize {
        self.entries
    }
    pub fn window(&self) -> Duration {
        self.window
    }

    /// Reports whether these bytes are already present, inserting them on a miss.
    /// Unlike the default subscriber dispatch, this method also records empty bytes.
    pub fn seen(&self, data: &[u8]) -> bool {
        self.seen_key(rapidhash_v3_seeded(data, &self.hash))
    }

    /// Reports whether a caller-computed key is present, inserting it on a miss.
    ///
    /// Custom keys bypass `rapidhash` and enter an internal hash table backed by a fast
    /// non-cryptographic 64-bit mixer rather than SipHash; caller-supplied keys should
    /// already be well-distributed 64-bit hashes (not untrusted adversarial values).
    pub fn seen_key(&self, key: u64) -> bool {
        let now = if self.window.is_zero() {
            0
        } else {
            self.base
                .elapsed()
                .as_nanos()
                .try_into()
                .unwrap_or(u64::MAX)
        };
        self.seen_key_at(key, now)
    }

    fn seen_key_at(&self, key: u64, now: u64) -> bool {
        let mut st = self.state.lock().unwrap();
        let window_ns = self.window.as_nanos();
        if let Some(&slot) = st.seen.get(&key) {
            if window_ns == 0 || u128::from(now.saturating_sub(st.ring_at[slot])) <= window_ns {
                return true;
            }
        }
        let slot = st.next;
        if st.filled == self.entries {
            let old = st.ring_keys[slot];
            // An expired key may already have been reinserted in a newer slot;
            // skipping `old == key` avoids removing a mapping we overwrite next.
            if old != key {
                if let Entry::Occupied(e) = st.seen.entry(old) {
                    if *e.get() == slot {
                        e.remove();
                    }
                }
            }
        } else {
            st.filled += 1;
        }
        st.ring_keys[slot] = key;
        if window_ns != 0 {
            st.ring_at[slot] = now;
        }
        st.seen.insert(key, slot);
        st.next = if slot + 1 == self.entries {
            0
        } else {
            slot + 1
        };
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};

    #[test]
    fn defaults_distinct_payloads_and_fifo_hits_do_not_refresh() {
        let defaults = DedupSet::new(0, Duration::ZERO);
        assert_eq!(defaults.entries(), 4096);
        assert_eq!(defaults.window(), Duration::ZERO);
        assert!(!defaults.seen(b""));
        assert!(defaults.seen(b""));
        let d = DedupSet::new(2, Duration::ZERO);
        assert!(!d.seen(b"a"));
        assert!(!d.seen(b"b"));
        assert!(d.seen(b"a"));
        assert!(!d.seen(b"c"));
        assert!(!d.seen(b"a"));
    }

    #[test]
    fn whole_payload_participates_in_key() {
        let d = DedupSet::new(128, Duration::ZERO);
        let data = vec![0x5a; 128 * 1024];
        assert!(!d.seen(&data));
        for offset in [0, 8, 16, 4096, data.len() / 2, data.len() - 1] {
            let mut changed = data.clone();
            changed[offset] ^= 1;
            assert!(!d.seen(&changed), "offset {offset} must not be ignored");
            assert!(d.seen(&changed));
        }
        assert!(d.seen(&data));
    }

    #[test]
    fn expiry_is_strict_and_stale_ring_slots_keep_new_mapping() {
        let d = DedupSet::new(3, Duration::from_nanos(10));
        assert!(!d.seen_key_at(1, 0));
        assert!(d.seen_key_at(1, 10));
        assert!(!d.seen_key_at(1, 11)); // same key, now in slot 1
        assert!(!d.seen_key_at(2, 12));
        assert!(!d.seen_key_at(3, 13)); // overwrite stale slot 0
        assert!(d.seen_key_at(1, 14));
        assert!(!d.seen_key_at(1, 22)); // hits did not refresh time
    }

    #[test]
    fn single_slot_expiry_overwrites_own_key_cleanly() {
        let d = DedupSet::new(1, Duration::from_nanos(10));
        assert!(!d.seen_key_at(42, 0));
        assert!(d.seen_key_at(42, 5));
        assert!(!d.seen_key_at(42, 15));
        assert!(d.seen_key_at(42, 20));
    }

    #[test]
    fn concurrent_first_copy_wins_once() {
        let d = Arc::new(DedupSet::new(4096, Duration::ZERO));
        let first = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(8));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let (d, first, barrier) = (d.clone(), first.clone(), barrier.clone());
                scope.spawn(move || {
                    barrier.wait();
                    for key in 0..2000 {
                        if !d.seen_key(key) {
                            first.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(first.load(Ordering::Relaxed), 2000);
    }
}
