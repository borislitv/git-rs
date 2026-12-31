//! Bounded, immutable Rust-owned source bytes. Evicted reader pins and in-progress fills
//! continue owning their actual capacity until their final reader is gone.

use crate::{
    Result, invalid,
    metrics::{self, CacheResult},
    process,
};
use git_rs_core::{CapacityBudget, CapacityBuffer, CapacityReservation, pack::ranges::SharedIndex};
use std::{
    cell::Cell,
    ops::Deref,
    sync::{
        Arc, Condvar, Mutex, OnceLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

const BASE_SLOTS: usize = 256;
const FLIGHTS: usize = 256;
const MAX_KEY: usize = 2048;
const ENTRY_OVERHEAD: usize = size_of::<CachedBytes>() + size_of::<CapacityBuffer>() + 80;

pub struct CachedBytes {
    bytes: Arc<CapacityBuffer>,
    parsed: OnceLock<Arc<SharedIndex>>,
    // Zero until publication and after removal, even when a reader pins bytes.
    tick: AtomicU64,
    _metadata: CapacityReservation,
}

impl Deref for CachedBytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}
impl AsRef<[u8]> for CachedBytes {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

struct Entry {
    key: String,
    bytes: Arc<CachedBytes>,
}

type DenseHint = (usize, Weak<CachedBytes>);
// Local to one immutable pack list. RangeStore checks every descriptor
// before handing the reader over to another source lease.
#[derive(Default)]
pub(crate) struct DenseHits {
    recent: [Cell<Option<DenseHint>>; 8],
}

impl DenseHits {
    pub(crate) fn get(
        &self,
        cache: &Cache,
        ordinal: usize,
        control: &git_rs_core::Control,
        load: impl FnOnce() -> Result<Option<Arc<CachedBytes>>>,
    ) -> Result<Option<Arc<CachedBytes>>> {
        let slot = &self.recent[ordinal % self.recent.len()];
        if let Some((pack, hint)) = slot.take()
            && pack == ordinal
            && let Some(bytes) = hint.upgrade()
        {
            process::check_operation()?;
            control.check()?;
            let tick = bytes.tick.load(Ordering::Acquire);
            // An intervening hit already refreshed the LRU. Never undo a
            // concurrent invalidation or read a load that bypassed admission.
            if tick != 0
                && !matches!(
                    bytes.tick.compare_exchange(
                        tick,
                        cache.next_tick(),
                        Ordering::Relaxed,
                        Ordering::Acquire,
                    ),
                    Err(0)
                )
            {
                slot.set(Some((ordinal, hint)));
                metrics::global().cache(CacheResult::Hit);
                return Ok(Some(bytes));
            }
        }
        let entry = load()?;
        if let Some(bytes) = &entry {
            slot.set(Some((ordinal, Arc::downgrade(bytes))));
        }
        Ok(entry)
    }
}

struct Flight {
    key: String,
    busy: Mutex<bool>,
    finished: Condvar,
    _metadata: CapacityReservation,
}

struct State {
    // Sorted, preallocated table. Hits are logarithmic even for a large catalog.
    entries: Vec<Entry>,
    flights: [Option<Weak<Flight>>; FLIGHTS],
    invalidation: u64,
}

impl State {
    fn evict(&mut self) -> Option<Entry> {
        let (slot, tick) = self
            .entries
            .iter()
            .enumerate()
            .filter_map(|(slot, entry)| {
                let tick = entry.bytes.tick.load(Ordering::Acquire);
                (Arc::strong_count(&entry.bytes) == 1).then_some((slot, tick))
            })
            .min_by_key(|&(_, tick)| tick)?;
        // A lane can pin a weak hint without taking the directory lock.
        // If it touched the candidate first, it is no longer an idle victim.
        self.entries[slot]
            .bytes
            .tick
            .compare_exchange(tick, 0, Ordering::AcqRel, Ordering::Relaxed)
            .ok()?;
        Some(self.entries.remove(slot))
    }
}

struct Loading(Arc<Flight>);
impl Drop for Loading {
    fn drop(&mut self) {
        *self
            .0
            .busy
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = false;
        self.0.finished.notify_all();
    }
}

pub struct Cache {
    clock: AtomicU64,
    state: Mutex<State>,
    // Only invalidators take this lock, always before the table lock. Dropping
    // a full prefix needs no new allocation and does not block hits or fills.
    removed: Mutex<Vec<Entry>>,
    budget: CapacityBudget,
    flight_budget: CapacityBudget,
    data_bytes: usize,
    slots: usize,
    max_entry: usize,
    dense_limit: usize,
}

impl Cache {
    /// Only a dedicated dense reader may admit whole verified packs. Leave a
    /// quarter of the source budget for indexes, flights and sparse fallback.
    pub fn dense(capacity: usize) -> Self {
        let dense_limit = (capacity / 4) * 3;
        Self {
            dense_limit,
            ..Self::catalog(capacity, dense_limit)
        }
    }

    pub fn dense_limit(&self) -> usize {
        self.dense_limit
    }

    pub(crate) fn fits_catalog(&self, packs: impl ExactSizeIterator<Item = (u64, u64)>) -> bool {
        let mut dense = self.dense_limit();
        if dense == 0 || packs.len() > self.slots / 2 {
            return false;
        }
        // Both keys and owners must coexist with the bytes. Allow an extra
        // index length for parsed offsets (16 bytes per >=20-byte object ID)
        // and a page for the shared index and parsed file owners.
        const OWNERS: usize = 2 * (ENTRY_OVERHEAD + MAX_KEY) + 4096;
        let mut room = self.data_bytes;
        for (pack, index) in packs {
            if pack > dense as u64 || index > self.max_entry as u64 {
                return false;
            }
            dense -= pack as usize;
            let charge = (index as usize)
                .saturating_mul(2)
                .saturating_add(pack as usize)
                .saturating_add(OWNERS);
            let Some(left) = room.checked_sub(charge) else {
                return false;
            };
            room = left;
        }
        true
    }

    /// Keep a large immutable index eligible for single-flight across lanes
    /// without letting one entry take the whole range cache. The normal
    /// reservation, eviction and private-read fallback still apply.
    pub fn source(capacity: usize, large: bool) -> Self {
        let limit = if large {
            (capacity / 2).clamp(8 << 20, crate::capacity_limits::get().index_bytes as usize)
        } else {
            8 << 20
        };
        Self::catalog(capacity, limit)
    }

    fn catalog(capacity: usize, limit: usize) -> Self {
        // Even a tiny pack needs separate index and data entries. A scan just
        // larger than a fixed LRU table misses on every subsequent pass. Allow
        // one slot per 4 KiB, capped at four per supported pack (index, first
        // and last block, and room for sparse reads). Keep flight limits fixed.
        let slots = (capacity / 4096).clamp(BASE_SLOTS, 4 * crate::object_source::MAX_PACKS);
        Self::with_slots(capacity, limit, slots)
    }

    pub fn new(capacity: usize, max_entry: usize) -> Self {
        Self::with_slots(capacity, max_entry, BASE_SLOTS)
    }

    fn with_slots(capacity: usize, max_entry: usize, slots: usize) -> Self {
        let flights = (capacity / 8).min(FLIGHTS * (std::mem::size_of::<Flight>() + MAX_KEY + 64));
        let mut entries = Vec::new();
        let mut removed = Vec::new();
        if entries.try_reserve_exact(slots).is_err() || removed.try_reserve_exact(slots).is_err() {
            entries = Vec::with_capacity(BASE_SLOTS);
            removed = Vec::with_capacity(BASE_SLOTS);
        }
        // The base table is fixed process overhead. Pay for its expansion
        // from the configured cache budget, not the per-request CPU budget.
        let extra = (entries.capacity() + removed.capacity() - 2 * BASE_SLOTS)
            * std::mem::size_of::<Entry>();
        let slots = slots.min(entries.capacity()).min(removed.capacity());
        let data_bytes = (capacity - flights).saturating_sub(extra);
        Self {
            clock: AtomicU64::new(0),
            state: Mutex::new(State {
                entries,
                flights: std::array::from_fn(|_| None),
                invalidation: 0,
            }),
            removed: Mutex::new(removed),
            budget: CapacityBudget::new(data_bytes),
            flight_budget: CapacityBudget::new(flights),
            data_bytes,
            slots,
            max_entry,
            dense_limit: 0,
        }
    }

    pub fn allocated(&self) -> usize {
        self.budget.used() + self.flight_budget.used()
    }

    pub(crate) fn index(&self, bytes: &CachedBytes) -> Option<Arc<SharedIndex>> {
        if let Some(parsed) = bytes.parsed.get() {
            return Some(parsed.clone());
        }
        let input = SharedIndex::new(bytes.bytes.clone(), &self.budget)?;
        Some(bytes.parsed.get_or_init(|| input).clone())
    }

    /// Forget a rejected immutable source's lookup entries. Existing readers
    /// still own their backing and charge; concurrent fills cannot reinstall an
    /// entry across this invalidation boundary. No I/O runs under the table lock.
    pub fn invalidate_prefix(&self, prefix: &str) {
        let mut removed = self
            .removed
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.invalidation = state.invalidation.wrapping_add(1);
            let first = state
                .entries
                .partition_point(|entry| entry.key.as_str() < prefix);
            let count =
                state.entries[first..].partition_point(|entry| entry.key.starts_with(prefix));
            for entry in state.entries.drain(first..first + count) {
                entry.bytes.tick.store(0, Ordering::Release);
                removed.push(entry);
            }
        }
        removed.clear();
    }

    fn next_tick(&self) -> u64 {
        self.clock
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
            .max(1)
    }

    fn hit(&self, key: &str, size: usize) -> Result<Option<Arc<CachedBytes>>> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Ok(index) = state
            .entries
            .binary_search_by(|entry| entry.key.as_str().cmp(key))
        {
            let entry = &state.entries[index];
            if entry.bytes.len() != size {
                return Err(invalid("immutable source cache size changed"));
            }
            entry.bytes.tick.store(self.next_tick(), Ordering::Relaxed);
            metrics::global().cache(CacheResult::Hit);
            return Ok(Some(entry.bytes.clone()));
        }
        Ok(None)
    }

    fn evict(&self) -> bool {
        let removed = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.evict()
        };
        // Backing deallocation/admission return never occurs under the table lock.
        let evicted = removed.is_some();
        drop(removed);
        evicted
    }

    /// The loader fills an exact, admitted slice and verifies its required
    /// identity. None means bounded private acquisition by the caller, not an
    /// unadmitted allocation or an authority/membership fallback.
    pub fn get_or_load(
        &self,
        key: &str,
        size: usize,
        load: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Option<Arc<CachedBytes>>> {
        self.load(key, size, None, load)
    }

    pub fn get_or_load_controlled(
        &self,
        key: &str,
        size: usize,
        control: &git_rs_core::Control,
        load: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Option<Arc<CachedBytes>>> {
        self.load(key, size, Some(control), load)
    }

    fn load(
        &self,
        key: &str,
        size: usize,
        control: Option<&git_rs_core::Control>,
        load: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Option<Arc<CachedBytes>>> {
        let check = || -> Result<()> {
            process::check_operation()?;
            if let Some(control) = control {
                control.check()?;
            }
            Ok(())
        };
        check()?;
        if key.is_empty() || key.len() > MAX_KEY {
            return Err(invalid("source cache key bound exceeded"));
        }
        if let Some(hit) = self.hit(key, size)? {
            return Ok(Some(hit));
        }
        if size == 0 || size > self.max_entry {
            metrics::global().cache(CacheResult::Bypass);
            return Ok(None);
        }
        let (flight, invalidation) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let mut found = None;
            for slot in &mut state.flights {
                if let Some(flight) = slot.as_ref().and_then(Weak::upgrade) {
                    if flight.key == key {
                        found = Some(flight);
                    }
                } else {
                    *slot = None;
                }
            }
            if let Some(flight) = found {
                (flight, state.invalidation)
            } else {
                let Some(slot) = state.flights.iter_mut().find(|slot| slot.is_none()) else {
                    metrics::global().cache(CacheResult::Bypass);
                    return Ok(None);
                };
                let Ok(mut metadata) = self
                    .flight_budget
                    .reservation(std::mem::size_of::<Flight>() + key.len() + 64)
                else {
                    metrics::global().cache(CacheResult::Bypass);
                    return Ok(None);
                };
                let mut name = String::new();
                name.try_reserve_exact(key.len())?;
                metadata.resize(std::mem::size_of::<Flight>() + name.capacity() + 64)?;
                name.push_str(key);
                let flight = Arc::new(Flight {
                    key: name,
                    busy: Mutex::new(false),
                    finished: Condvar::new(),
                    _metadata: metadata,
                });
                *slot = Some(Arc::downgrade(&flight));
                (flight, state.invalidation)
            }
        };
        let mut busy = flight
            .busy
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let wait = (*busy).then(|| metrics::Timer::start(metrics::Metric::CacheWait));
        while *busy {
            check()?;
            busy = flight
                .finished
                .wait_timeout(busy, Duration::from_millis(10))
                .unwrap_or_else(|poison| poison.into_inner())
                .0;
        }
        check()?;
        if let Some(wait) = wait {
            wait.finish(true);
        }
        if let Some(hit) = self.hit(key, size)? {
            return Ok(Some(hit));
        }
        *busy = true;
        drop(busy);
        let _loading = Loading(flight);
        let mut metadata = None;
        for _ in 0..=self.slots {
            check()?;
            if let Ok(reservation) = self.budget.reservation(ENTRY_OVERHEAD + key.len()) {
                metadata = Some(reservation);
                break;
            }
            if !self.evict() {
                break;
            }
        }
        let Some(mut metadata) = metadata else {
            metrics::global().cache(CacheResult::Bypass);
            return Ok(None);
        };
        let mut data = None;
        for _ in 0..=self.slots {
            check()?;
            if let Ok(bytes) = self.budget.buffer(size) {
                data = Some(bytes);
                break;
            }
            if !self.evict() {
                break;
            }
        }
        let Some(mut bytes) = data else {
            metrics::global().cache(CacheResult::Bypass);
            return Ok(None);
        };
        let mut name = String::new();
        name.try_reserve_exact(key.len())?;
        metadata.resize(ENTRY_OVERHEAD + name.capacity())?;
        name.push_str(key);
        for end in (0..size).step_by(32 * 1024) {
            check()?;
            bytes.resize(size.min(end + 32 * 1024), 0)?;
        }
        metrics::global().cache(CacheResult::Miss);
        metrics::measure(metrics::Metric::Stage(metrics::Stage::CacheFill), || {
            load(bytes.as_mut_slice())
        })?;
        check()?;
        let bytes = Arc::new(CachedBytes {
            bytes: Arc::new(bytes),
            parsed: OnceLock::new(),
            tick: AtomicU64::new(0),
            _metadata: metadata,
        });
        let removed = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if state.invalidation == invalidation {
                let removed = if state.entries.len() == self.slots {
                    state.evict()
                } else {
                    None
                };
                if state.entries.len() < self.slots {
                    // This flight owns the key until after insertion.
                    let slot = state.entries.partition_point(|entry| entry.key < name);
                    bytes.tick.store(self.next_tick(), Ordering::Release);
                    state.entries.insert(
                        slot,
                        Entry {
                            key: name,
                            bytes: bytes.clone(),
                        },
                    );
                }
                removed
            } else {
                None
            }
        };
        // Slot pressure and byte pressure are independent. Destroy an unpinned
        // victim outside the lock; if every slot is pinned, retain only this
        // admitted reader's backing rather than hiding an unindexed cache owner.
        drop(removed);
        Ok(Some(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_hints_do_not_resurrect_invalidated_bytes_or_alias_other_ordinals() -> Result<()> {
        let cache = Cache::dense(2 << 20);
        let lane = DenseHits::default();
        let control = git_rs_core::Control::new(std::time::Instant::now() + Duration::from_secs(5));
        let read = |pack: usize, value: u8| {
            lane.get(&cache, pack, &control, || {
                cache.get_or_load_controlled(&format!("repo:{pack}"), 8192, &control, |out| {
                    out.fill(value);
                    Ok(())
                })
            })
        };
        let old = read(3, 1)?.unwrap();
        assert_eq!(read(3, 2)?.unwrap()[0], 1);
        cache.invalidate_prefix("repo:3");
        assert_eq!(read(3, 2)?.unwrap()[0], 2);
        assert_eq!(old[0], 1);
        assert_eq!(read(3 + lane.recent.len(), 3)?.unwrap()[0], 3);
        assert_eq!(read(3, 4)?.unwrap()[0], 2);
        control.cancel();
        assert!(read(3, 4).is_err());
        drop(old);
        cache.invalidate_prefix("repo:");
        assert_eq!(cache.allocated(), 0);
        Ok(())
    }

    #[test]
    fn repeated_small_pack_catalog_scans_reuse_indexes_and_ranges() -> Result<()> {
        // A sparse read checks an index and at least one pack block per
        // catalog entry. Evicting the next key at each step defeats the cache.
        let cache = Cache::source(16 << 20, false);
        for pass in 0..2 {
            for pack in 0..512 {
                for part in ["index", "block"] {
                    let key = format!("source:{pack}:{part}");
                    let value = cache.get_or_load(&key, 2048, |bytes| {
                        assert_eq!(pass, 0, "unexpected refetch of {key}");
                        bytes.fill(pack as u8);
                        Ok(())
                    })?;
                    assert_eq!(value.unwrap()[0], pack as u8);
                }
            }
        }
        assert!(cache.allocated() <= 16 << 20);
        cache.invalidate_prefix("source:1:");
        cache.get_or_load("source:10:index", 2048, |_| panic!("unrelated entry"))?;
        let fresh = cache.get_or_load("source:1:index", 2048, |_| Ok(()))?;
        assert_eq!(fresh.unwrap()[0], 0);
        cache.invalidate_prefix("source:");
        assert_eq!(cache.allocated(), 0);
        Ok(())
    }

    #[test]
    fn dense_admission_accounts_for_indexes_owners_and_table_capacity() {
        let cache = Cache::dense(1 << 30);
        let catalog = |pack, index| std::iter::repeat_n((pack, index), 129);
        assert!(!cache.fits_catalog(catalog((769 << 20) / 129, 2048)));
        assert!(cache.fits_catalog(catalog((750 << 20) / 129, (100 << 20) / 129)));
        assert!(!cache.fits_catalog(catalog((750 << 20) / 129, (340 << 20) / 129)));
        // Raw bytes and parsed offsets fit exactly, leaving no room for owners.
        assert!(!cache.fits_catalog(catalog((750 << 20) / 129, (137 << 20) / 129)));
        assert!(!cache.fits_catalog(catalog(u64::MAX, 1)));
        assert!(!cache.fits_catalog(catalog(1, u64::MAX)));
    }

    #[test]
    fn dense_catalog_keeps_both_parts_past_the_fixed_slot_boundary() -> Result<()> {
        let cache = Cache::dense(8 << 20);
        for count in [128, 129, 300] {
            assert!(cache.fits_catalog(std::iter::repeat_n((2048, 2048), count)));
            for pass in 0..2 {
                for pack in 0..count {
                    for part in ["index", "full"] {
                        let key = format!("dense:{pack}:{part}");
                        let data = cache.get_or_load(&key, 2048, |out| {
                            assert_eq!(pass, 0, "unexpected refetch of {key}");
                            out.fill(pack as u8);
                            Ok(())
                        })?;
                        assert_eq!(data.unwrap()[0], pack as u8);
                    }
                }
            }
            cache.invalidate_prefix("dense:");
            assert_eq!(cache.allocated(), 0);
        }
        Ok(())
    }

    #[test]
    fn large_index_can_be_shared_while_range_space_remains_bounded() -> Result<()> {
        let cache = Cache::source(32 << 20, true);
        let first = cache.get_or_load("index", 15 << 20, |_| Ok(()))?.unwrap();
        let hit = cache
            .get_or_load("index", 15 << 20, |_| panic!("second download"))?
            .unwrap();
        assert!(Arc::ptr_eq(&first, &hit));
        assert!(cache.get_or_load("range", 4 << 20, |_| Ok(()))?.is_some());
        assert!(
            cache
                .get_or_load("large", 17 << 20, |_| unreachable!())?
                .is_none()
        );
        assert!(cache.allocated() <= 32 << 20);
        Ok(())
    }
}
