//! Snapshot-owned optional acceleration. Locks protect slot metadata only, never
//! inflate, hashing, copying, callbacks or recursive object resolution.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, hash_map::RandomState};
use std::hash::BuildHasher;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use gix_hash::ObjectId;
use gix_object::{Header, Kind};

use super::DecodePlan;
use crate::executor::{CapacityError, CapacityReservation};
use crate::objects::{AdmittedVec, Result, VerifiedObject, invalid};
use crate::{CapacityBudget, CapacityBuffer, Control};

/// Existing `PackSet::open` reserves no acceleration memory. Explicit options
/// admit runtime metadata even when every optional table is disabled. Entry
/// bytes are actual backing capacities, including pinned entries; slot/owner
/// metadata is separately admitted to the same CapacityBudget. Workspace
/// retention is a backing-capacity limit independent of cache entry quota.
#[derive(Clone, Copy, Debug, Default)]
pub struct DecoderOptions {
    pub cache_slots: usize,
    pub cache_bytes: usize,
    pub max_cache_entry_bytes: usize,
    pub header_slots: usize,
    pub retained_workspace_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DecoderCacheStats {
    pub entries: usize,
    pub pinned_entries: usize,
    pub entry_bytes: usize,
    pub header_entries: usize,
    pub workspace_capacity: usize,
    pub hits: u64,
    pub header_hits: u64,
    pub decodes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Key {
    pub pack: u32,
    pub offset: u64,
}

struct Quota {
    used: AtomicUsize,
    limit: usize,
}
struct QuotaPermit {
    quota: Arc<Quota>,
    bytes: usize,
}
impl Quota {
    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<QuotaPermit> {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            if bytes > self.limit.checked_sub(used)? {
                return None;
            }
            match self.used.compare_exchange_weak(
                used,
                used + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(QuotaPermit {
                        quota: self.clone(),
                        bytes,
                    });
                }
                Err(next) => used = next,
            }
        }
    }
}
impl Drop for QuotaPermit {
    fn drop(&mut self) {
        self.quota.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
impl QuotaPermit {
    fn grow_to(&mut self, bytes: usize) -> bool {
        if bytes <= self.bytes {
            return true;
        }
        let Some(mut extra) = self.quota.reserve(bytes - self.bytes) else {
            return false;
        };
        self.bytes += extra.bytes;
        // Transfer the charge, not the Arc: the temporary permit must still be
        // dropped so its reference to the quota owner is released.
        extra.bytes = 0;
        true
    }
}

pub(super) struct Entry {
    pub key: Key,
    pub id: ObjectId,
    pub plan: DecodePlan,
    pub compressed: usize,
    reused_base: AtomicBool,
    // Byte storage is freed before its quota permit. CapacityBuffer itself
    // frees backing allocation before returning CapacityBudget admission.
    pub data: CapacityBuffer,
    _quota: QuotaPermit,
    // Candidates and pinned entries can coexist with every indexed slot. Their
    // ownership metadata must therefore be charged per allocation, not per slot.
    _metadata: CapacityReservation,
}

// Only this wrapper owns the Arc; no Weak can escape. On the final strong
// release, into_inner frees the control block before dropping Entry's charge.
#[derive(Clone)]
struct SharedEntry(Option<Arc<Entry>>);

/// Keep the exact newly indexed allocation alive through the final mapped
/// lookup. A warm hit or a concurrent winner is never a fresh publication.
pub(super) struct Publication(SharedEntry);

impl SharedEntry {
    fn into_inner(mut self) -> Option<Entry> {
        Arc::into_inner(self.0.take().expect("live cache entry"))
    }

    fn strong_count(&self) -> usize {
        Arc::strong_count(self.0.as_ref().expect("live cache entry"))
    }
}

impl std::ops::Deref for SharedEntry {
    type Target = Entry;

    fn deref(&self) -> &Entry {
        self.0.as_deref().expect("live cache entry")
    }
}

impl Drop for SharedEntry {
    fn drop(&mut self) {
        if let Some(entry) = self.0.take() {
            drop(Arc::into_inner(entry));
        }
    }
}

struct EntryAdmission {
    quota: QuotaPermit,
    metadata: CapacityReservation,
}

// Actual backing precedes its optional cache charges on every failure path.
struct EntryStorage {
    data: CapacityBuffer,
    admission: EntryAdmission,
}

#[derive(Clone, Copy)]
struct Memo {
    key: Key,
    id: ObjectId,
    plan: DecodePlan,
}
// Both the bucket heads and the collision links fit in the admitted slot
// array. No resizing, tombstone cleanup or sorted-vector shifts under the lock.
// Keys and payloads stay in their original slots, including duplicate headers.
const NONE: usize = usize::MAX;

struct Links {
    head: usize,
    next: usize,
}

struct SlotIndex {
    hash: RandomState,
    links: Vec<Links>,
}

impl SlotIndex {
    fn new(count: usize, control: &Control) -> Result<Self> {
        let mut links = Vec::new();
        links.try_reserve_exact(count)?;
        while links.len() < count {
            control.check()?;
            links.resize_with((links.len() + 32).min(count), || Links {
                head: NONE,
                next: NONE,
            });
        }
        Ok(Self {
            hash: RandomState::new(),
            links,
        })
    }

    fn bucket(&self, key: Key) -> usize {
        self.hash.hash_one(key) as usize % self.links.len()
    }

    fn candidates(&self, key: Key) -> impl Iterator<Item = usize> + '_ {
        let mut slot = if self.links.is_empty() {
            NONE
        } else {
            self.links[self.bucket(key)].head
        };
        std::iter::from_fn(move || {
            if slot == NONE {
                return None;
            }
            let found = slot;
            slot = self.links[slot].next;
            Some(found)
        })
    }

    fn insert(&mut self, key: Key, slot: usize) {
        let bucket = self.bucket(key);
        self.links[slot].next = self.links[bucket].head;
        self.links[bucket].head = slot;
    }

    fn remove(&mut self, key: Key, slot: usize) {
        let bucket = self.bucket(key);
        let mut current = self.links[bucket].head;
        if current == slot {
            self.links[bucket].head = self.links[slot].next;
        } else {
            while self.links[current].next != slot {
                current = self.links[current].next;
            }
            self.links[current].next = self.links[slot].next;
        }
    }
}

struct Tables {
    entries: Vec<Option<SharedEntry>>,
    headers: Vec<Option<Memo>>,
    entry_index: SlotIndex,
    header_index: SlotIndex,
    free: BinaryHeap<Reverse<usize>>,
    workspace: Option<AdmittedVec>,
    entry_cursor: usize,
    header_cursor: usize,
    hits: u64,
    header_hits: u64,
    decodes: u64,
}

impl Tables {
    fn entry_slot(&self, key: Key) -> Option<usize> {
        self.entry_index
            .candidates(key)
            .find(|&slot| self.entries[slot].as_ref().is_some_and(|e| e.key == key))
    }

    fn header_slot(&self, key: Key, id: ObjectId) -> Option<usize> {
        self.header_index
            .candidates(key)
            .find(|&slot| self.headers[slot].is_some_and(|m| m.key == key && m.id == id))
    }

    fn take_entry(&mut self, slot: usize) -> SharedEntry {
        let entry = self.entries[slot].take().expect("occupied entry");
        self.entry_index.remove(entry.key, slot);
        self.free.push(Reverse(slot));
        entry
    }
}

pub(super) struct Runtime {
    tables: Mutex<Tables>,
    pub budget: CapacityBudget,
    options: DecoderOptions,
    quota: Arc<Quota>,
    // Fixed slot arrays/indexes and runtime/Arc metadata. CachedObject keeps this owner
    // alive while any bytes are pinned; Entry owns its separate metadata charge.
    _metadata: CapacityReservation,
}

/// A decoded immutable cache view. Even a one-byte borrowed slice pins the full
/// entry and its snapshot-cache metadata. It never exposes mutable bytes.
#[derive(Clone)]
pub struct CachedObject {
    entry: SharedEntry,
    _owner: Arc<Runtime>,
    freshly_transferred: bool,
}
impl CachedObject {
    pub(super) fn after_publication(mut self, publication: Option<Publication>) -> Self {
        self.freshly_transferred =
            publication.is_some_and(|published| std::ptr::eq::<Entry>(&*published.0, &*self.entry));
        self
    }

    pub(crate) fn shares_budget(&self, budget: &CapacityBudget) -> bool {
        self._owner.budget.shares_with(budget)
    }
    pub(crate) fn plan(&self) -> DecodePlan {
        self.entry.plan
    }
    pub(super) fn note_base_reuse(&self) {
        // Advisory replacement hint only. The pin protects the actual bytes.
        self.entry.reused_base.store(true, Ordering::Relaxed);
    }
    pub fn id(&self) -> ObjectId {
        self.entry.id
    }
    pub fn header(&self) -> Header {
        self.entry.plan.header
    }
    pub fn as_slice(&self) -> &[u8] {
        self.entry.data.as_slice()
    }
    pub fn capacity(&self) -> usize {
        self.entry.data.capacity()
    }

    /// A fresh transfer must not make formerly owned mutable results fail just
    /// because optional caching holds the only otherwise available backing.
    pub(crate) fn recover_fresh_backing(self) -> Option<CapacityBuffer> {
        if !self.freshly_transferred {
            return None;
        }
        let slot_pin = {
            let mut tables = self._owner.lock();
            let slot = tables.entry_slot(self.entry.key)?;
            let indexed = tables.entries[slot].as_ref()?;
            if !std::ptr::eq::<Entry>(&**indexed, &*self.entry) || indexed.strong_count() != 2 {
                return None;
            }
            tables.take_entry(slot)
        };
        drop(slot_pin);
        self.entry.into_inner().map(|entry| entry.data)
    }
}

impl Runtime {
    pub fn new(
        options: DecoderOptions,
        budget: CapacityBudget,
        control: &Control,
    ) -> Result<Arc<Self>> {
        control.check()?;
        if options.cache_slots > 4096 || options.header_slots > 4096 {
            return Err(invalid(
                "decoder cache supports at most 4096 slots per table",
            ));
        }
        if (options.cache_slots == 0) != (options.cache_bytes == 0)
            || (options.cache_slots != 0
                && (options.max_cache_entry_bytes == 0
                    || options.max_cache_entry_bytes > options.cache_bytes))
        {
            return Err(invalid("inconsistent decoder cache quota options"));
        }
        let metadata_bytes = |entries, headers, entry_index, header_index, free| {
            [
                (entries, std::mem::size_of::<Option<SharedEntry>>()),
                (headers, std::mem::size_of::<Option<Memo>>()),
                (entry_index, std::mem::size_of::<Links>()),
                (header_index, std::mem::size_of::<Links>()),
                (free, std::mem::size_of::<Reverse<usize>>()),
            ]
            .into_iter()
            .try_fold(
                std::mem::size_of::<Self>() + std::mem::size_of::<Quota>() + 64,
                |total, (capacity, size): (usize, usize)| {
                    capacity
                        .checked_mul(size)
                        .and_then(|bytes| total.checked_add(bytes))
                        .ok_or_else(|| invalid("decoder metadata overflow"))
                },
            )
        };
        // Admit all four allocations before reserving. Locals declared after
        // this lease, and Runtime.tables before _metadata, free backing first on
        // every failure/drop path. Reconcile actual capacities before use.
        let mut metadata = budget.reservation(metadata_bytes(
            options.cache_slots,
            options.header_slots,
            options.cache_slots,
            options.header_slots,
            options.cache_slots,
        )?)?;
        let mut entries = Vec::new();
        entries.try_reserve_exact(options.cache_slots)?;
        control.check()?;
        let mut headers = Vec::new();
        headers.try_reserve_exact(options.header_slots)?;
        control.check()?;
        let entry_index = SlotIndex::new(options.cache_slots, control)?;
        let header_index = SlotIndex::new(options.header_slots, control)?;
        let mut free = BinaryHeap::new();
        free.try_reserve_exact(options.cache_slots)?;
        metadata.resize(metadata_bytes(
            entries.capacity(),
            headers.capacity(),
            entry_index.links.capacity(),
            header_index.links.capacity(),
            free.capacity(),
        )?)?;
        for n in 0..options.cache_slots {
            if n % 32 == 0 {
                control.check()?
            }
            entries.push(None);
            free.push(Reverse(n));
        }
        for n in 0..options.header_slots {
            if n % 32 == 0 {
                control.check()?
            }
            headers.push(None);
        }
        control.check()?;
        Ok(Arc::new(Self {
            tables: Mutex::new(Tables {
                entries,
                headers,
                entry_index,
                header_index,
                free,
                workspace: None,
                entry_cursor: 0,
                header_cursor: 0,
                hits: 0,
                header_hits: 0,
                decodes: 0,
            }),
            quota: Arc::new(Quota {
                used: AtomicUsize::new(0),
                limit: options.cache_bytes,
            }),
            budget,
            options,
            _metadata: metadata,
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Tables> {
        self.tables
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn lookup(
        &self,
        key: Key,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<Option<SharedEntry>> {
        check()?;
        let found = {
            let tables = self.lock();
            tables
                .entry_slot(key)
                .and_then(|slot| tables.entries[slot].clone())
        };
        check()?;
        Ok(found)
    }

    pub fn memo(&self, key: Key, id: ObjectId, control: &Control) -> Result<Option<DecodePlan>> {
        control.check()?;
        let plan = {
            let mut tables = self.lock();
            let plan = tables
                .header_slot(key, id)
                .and_then(|slot| tables.headers[slot].map(|m| m.plan));
            if plan.is_some() {
                tables.header_hits = tables.header_hits.saturating_add(1);
            }
            plan
        };
        control.check()?;
        Ok(plan)
    }

    pub fn remember(
        &self,
        key: Key,
        id: ObjectId,
        plan: DecodePlan,
        control: &Control,
    ) -> Result<()> {
        control.check()?;
        if self.options.header_slots == 0 {
            return Ok(());
        }
        {
            let mut tables = self.lock();
            let slot = tables.header_cursor;
            if let Some(old) = tables.headers[slot]
                && tables.header_slot(old.key, old.id) == Some(slot)
            {
                tables.header_index.remove(old.key, slot);
            }
            // Only index the newest copy: the FIFO always overwrites all
            // earlier copies first, even across a wrap of the cursor.
            if let Some(previous) = tables.header_slot(key, id) {
                tables.header_index.remove(key, previous);
            }
            tables.header_index.insert(key, slot);
            tables.headers[slot] = Some(Memo { key, id, plan });
            tables.header_cursor = (slot + 1) % tables.headers.len();
        }
        control.check()?;
        Ok(())
    }

    fn evict_one(&self, check: &dyn Fn() -> gix_error::Result) -> gix_error::Result<bool> {
        // Distinct revisions often share one large physical base. Give only a
        // proven base hit a second chance, never a new leaf or a metadata hit.
        // On the second sweep ignore hints even if concurrent readers set them.
        let mut deferred = false;
        for sweep in 0..2 {
            for _ in 0..self.options.cache_slots {
                check()?;
                let mut tables = self.lock();
                let index = tables.entry_cursor;
                tables.entry_cursor = (index + 1) % tables.entries.len();
                let Some(entry) = &tables.entries[index] else {
                    continue;
                };
                if entry.strong_count() != 1 {
                    continue;
                }
                if sweep == 0 && entry.reused_base.swap(false, Ordering::Relaxed) {
                    deferred = true;
                    continue;
                }
                let removed = tables.take_entry(index);
                drop(tables);
                drop(removed);
                return Ok(true);
            }
            if !deferred {
                break;
            }
        }
        Ok(false)
    }

    /// Mandatory decode work may reclaim unpinned optional bodies. This also
    /// covers preflight on a retry after an external reader drops its pin.
    /// Never retry allocator or cancellation errors.
    pub(super) fn required<T>(
        runtime: Option<&Self>,
        control: &Control,
        allocate: impl Fn() -> Result<T>,
    ) -> Result<T> {
        let Some(runtime) = runtime else {
            return allocate();
        };
        let mut remaining = runtime.options.cache_slots;
        loop {
            control.check()?;
            match allocate() {
                Ok(buffer) => return Ok(buffer),
                Err(error)
                    if remaining > 0
                        && error.downcast_ref::<CapacityError>()
                            == Some(&CapacityError::Exhausted) =>
                {
                    remaining -= 1;
                    if !runtime.evict_one(&|| {
                        control
                            .check()
                            .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))
                    })? {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(super) fn required_buffer(
        &self,
        bytes: usize,
        control: &Control,
    ) -> Result<CapacityBuffer> {
        Self::required(Some(self), control, || Ok(self.budget.buffer(bytes)?))
    }

    pub(super) fn inflate_workspace(&self, control: &Control) -> Result<CapacityReservation> {
        Self::required(Some(self), control, || {
            Ok(self
                .budget
                .reservation(gix_zlib::Workspace::ZLIB_RS_0_6_8.entry_inflate)?)
        })
    }

    /// Publish bytes only after the caller verified their physical object hash.
    /// Entry storage is private and immutable once wrapped in Arc, so every
    /// later pin/copy can reuse that proof without hashing the same bytes again.
    pub fn store_verified(
        &self,
        key: Key,
        id: ObjectId,
        plan: DecodePlan,
        compressed: usize,
        bytes: &[u8],
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<Option<Publication>> {
        check()?;
        if self.options.cache_slots == 0 || bytes.len() > self.options.max_cache_entry_bytes {
            return Ok(None);
        }
        if let Some(existing) = self.lookup(key, check)? {
            if existing.id != id {
                return Err(gix_error::corruption("decoder cache object identity mismatch").into());
            }
            return Ok(None);
        }
        let Some(mut storage) = self.entry_storage(bytes.len(), check)? else {
            return Ok(None);
        };
        Self::copy_entry(bytes, &mut storage.data, check)?;
        let candidate = Self::entry(key, id, plan, compressed, storage);
        Ok(self
            .publish(&candidate, check)?
            .then_some(Publication(candidate)))
    }

    fn entry_admission(
        &self,
        bytes: usize,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<Option<EntryAdmission>> {
        check()?;
        if self.options.cache_slots == 0 || bytes > self.options.max_cache_entry_bytes {
            return Ok(None);
        }
        let mut permit = self.quota.reserve(bytes);
        for _ in 0..self.options.cache_slots {
            if permit.is_some() {
                break;
            }
            if !self.evict_one(check)? {
                break;
            }
            permit = self.quota.reserve(bytes);
        }
        let Some(permit) = permit else {
            check()?;
            return Ok(None);
        };
        let metadata = match self
            .budget
            .reservation(std::mem::size_of::<Entry>() + 4 * std::mem::size_of::<usize>())
        {
            Ok(metadata) => metadata,
            Err(CapacityError::Stopped(reason)) => {
                return Err(gix_error::Error::from_boxed(Box::new(reason)));
            }
            Err(_) => {
                check()?;
                return Ok(None);
            }
        };
        check()?;
        Ok(Some(EntryAdmission {
            quota: permit,
            metadata,
        }))
    }

    fn entry_storage(
        &self,
        bytes: usize,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<Option<EntryStorage>> {
        let Some(mut admission) = self.entry_admission(bytes, check)? else {
            return Ok(None);
        };
        let data = match self.budget.buffer(bytes) {
            Ok(data) => data,
            Err(CapacityError::Stopped(reason)) => {
                return Err(gix_error::Error::from_boxed(Box::new(reason)));
            }
            Err(_) => {
                check()?;
                return Ok(None);
            }
        };
        if data.capacity() > self.options.max_cache_entry_bytes {
            check()?;
            return Ok(None);
        }
        if !admission.quota.grow_to(data.capacity()) {
            check()?;
            return Ok(None);
        }
        check()?;
        Ok(Some(EntryStorage { data, admission }))
    }

    fn copy_entry(
        bytes: &[u8],
        data: &mut CapacityBuffer,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result {
        for chunk in bytes.chunks(32 * 1024) {
            check()?;
            data.extend_from_slice(chunk)
                .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))?;
        }
        check()?;
        Ok(())
    }

    fn entry(
        key: Key,
        id: ObjectId,
        plan: DecodePlan,
        compressed: usize,
        storage: EntryStorage,
    ) -> SharedEntry {
        SharedEntry(Some(Arc::new(Entry {
            key,
            id,
            plan,
            compressed,
            reused_base: AtomicBool::new(false),
            data: storage.data,
            _quota: storage.admission.quota,
            _metadata: storage.admission.metadata,
        })))
    }

    fn publish(
        &self,
        candidate: &SharedEntry,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<bool> {
        let key = candidate.key;
        // Races can consume the optional slot after admission. Skip publication
        // rather than retaining unindexed storage or evicting pinned entries.
        for _ in 0..=self.options.cache_slots {
            check()?;
            {
                let mut tables = self.lock();
                if let Some(slot) = tables.entry_slot(key) {
                    let existing = tables.entries[slot].as_ref().expect("indexed cache entry");
                    if existing.id != candidate.id {
                        return Err(gix_error::corruption(
                            "decoder cache object identity mismatch",
                        )
                        .into());
                    }
                    return Ok(false);
                }
                if let Some(Reverse(slot)) = tables.free.pop() {
                    tables.entry_index.insert(key, slot);
                    tables.entries[slot] = Some(candidate.clone());
                    return Ok(true);
                }
            }
            if !self.evict_one(check)? {
                return Ok(false);
            }
        }
        Ok(false)
    }

    /// Keep mandatory result backing owned through later mutable conversions.
    /// A cache pin would force into_object to admit another mandatory body, so
    /// target caching must instead admit its own independently optional copy.
    pub fn returned_verified(
        &self,
        key: Key,
        id: ObjectId,
        plan: DecodePlan,
        compressed: usize,
        data: CapacityBuffer,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<VerifiedObject> {
        drop(self.store_verified(key, id, plan, compressed, data.as_slice(), check)?);
        check()?;
        Ok(VerifiedObject::from_pack_verified(
            id.as_ref(),
            plan.header.kind,
            data,
            plan,
        ))
    }

    /// Transfer the original already-verified decode allocation to the cache.
    /// Only optional cache quota/metadata is new; losing admission preserves the
    /// original allocation and plan, without reading or hashing it again.
    pub fn transfer_verified(
        self: &Arc<Self>,
        key: Key,
        id: ObjectId,
        plan: DecodePlan,
        compressed: usize,
        data: CapacityBuffer,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<VerifiedObject> {
        check()?;
        debug_assert!(data.shares_budget(&self.budget));
        let data = if let Some(existing) = self.lookup(key, check)? {
            if existing.id != id {
                return Err(gix_error::corruption("decoder cache object identity mismatch").into());
            }
            data
        } else if let Some(admission) = self.entry_admission(data.capacity(), check)? {
            let candidate =
                Self::entry(key, id, plan, compressed, EntryStorage { data, admission });
            if self.publish(&candidate, check)? {
                return Ok(VerifiedObject::from_cached(CachedObject {
                    entry: candidate,
                    _owner: self.clone(),
                    freshly_transferred: true,
                }));
            }
            candidate
                .into_inner()
                .expect("unpublished entry was never shared")
                .data
        } else {
            data
        };
        check()?;
        Ok(VerifiedObject::from_pack_verified(
            id.as_ref(),
            plan.header.kind,
            data,
            plan,
        ))
    }

    /// A bounded, advisory eligibility check before optional intermediate hashing.
    /// Publication still admits actual backing and rechecks races in store_verified.
    fn may_store_intermediate(
        &self,
        key: Key,
        bytes: usize,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<bool> {
        check()?;
        if self.options.cache_slots == 0 || bytes > self.options.max_cache_entry_bytes {
            return Ok(false);
        }
        let eligible = {
            let tables = self.lock();
            if tables.entry_slot(key).is_some() {
                false
            } else {
                let mut available = self
                    .quota
                    .limit
                    .saturating_sub(self.quota.used.load(Ordering::Acquire));
                let mut slot_available = !tables.free.is_empty();
                if !slot_available || bytes > available {
                    for entry in tables.entries.iter().flatten() {
                        if entry.strong_count() == 1 {
                            slot_available = true;
                            available = available.saturating_add(entry.data.capacity());
                            if bytes <= available {
                                break;
                            }
                        }
                    }
                }
                slot_available && bytes <= available
            }
        };
        check()?;
        Ok(eligible)
    }

    pub fn note_decode(&self) {
        let mut tables = self.lock();
        tables.decodes = tables.decodes.saturating_add(1);
    }

    fn note_hit(&self) {
        let mut tables = self.lock();
        tables.hits = tables.hits.saturating_add(1);
    }

    pub(super) fn cached_plan(&self, key: Key, id: ObjectId) -> Option<DecodePlan> {
        let tables = self.lock();
        let entry = tables.entries[tables.entry_slot(key)?].as_ref()?;
        (entry.id == id).then_some(entry.plan)
    }

    pub fn pin(
        self: &Arc<Self>,
        key: Key,
        id: ObjectId,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<Option<CachedObject>> {
        let Some(entry) = self.lookup(key, check)? else {
            return Ok(None);
        };
        if entry.id != id {
            return Err(gix_error::corruption("decoder cache object identity mismatch").into());
        }
        // Only verified publication can create an Entry; no mutable storage escapes
        // publication. Keep the identity and stop checks, not a redundant hash.
        check()?;
        self.note_hit();
        Ok(Some(CachedObject {
            entry,
            _owner: self.clone(),
            freshly_transferred: false,
        }))
    }

    pub fn stats(&self, control: &Control) -> Result<DecoderCacheStats> {
        control.check()?;
        let tables = self.lock();
        // Both fixed arrays have a constructor-enforced 4096-slot bound. No
        // user callbacks, allocation or byte scans run while their lock is held.
        Ok(DecoderCacheStats {
            entries: tables.entries.iter().flatten().count(),
            pinned_entries: tables
                .entries
                .iter()
                .flatten()
                .filter(|entry| entry.strong_count() > 1)
                .count(),
            entry_bytes: self.quota.used.load(Ordering::Acquire),
            header_entries: tables.headers.iter().flatten().count(),
            workspace_capacity: tables.workspace.as_ref().map_or(0, AdmittedVec::capacity),
            hits: tables.hits,
            header_hits: tables.header_hits,
            decodes: tables.decodes,
        })
    }

    fn take_workspace(&self) -> Option<AdmittedVec> {
        self.lock().workspace.take()
    }
    fn return_workspace(&self, mut buffer: AdmittedVec) {
        if buffer.capacity() > self.options.retained_workspace_bytes {
            return;
        }
        let old = {
            let mut tables = self.lock();
            if let Some(old) = &mut tables.workspace {
                if old.capacity() < buffer.capacity() {
                    std::mem::swap(old, &mut buffer);
                }
                Some(buffer)
            } else {
                tables.workspace = Some(buffer);
                None
            }
        };
        drop(old);
    }
}

pub(super) struct Workspace {
    buffer: Option<AdmittedVec>,
    runtime: Option<Arc<Runtime>>,
}
impl Workspace {
    pub fn new(
        runtime: Option<&Arc<Runtime>>,
        budget: &CapacityBudget,
        needed: usize,
        control: &Control,
    ) -> Result<Self> {
        control.check()?;
        // Scratch has no live contents to relocate. Drop an undersized backing
        // and its charge before admitting a larger one or evicting cached bodies.
        let cached = runtime
            .and_then(|runtime| runtime.take_workspace())
            .filter(|buffer| buffer.capacity() >= needed);
        let mut buffer = match cached {
            Some(buffer) => buffer,
            None => Runtime::required(runtime.map(Arc::as_ref), control, || {
                AdmittedVec::new(budget, needed)
            })?,
        };
        buffer.resize(0, control)?;
        Ok(Self {
            buffer: Some(buffer),
            runtime: runtime.cloned(),
        })
    }
    pub fn buffer(&mut self) -> &mut AdmittedVec {
        self.buffer
            .as_mut()
            .expect("workspace always has an admitted buffer")
    }
    pub fn bytes(&self) -> &[u8] {
        self.buffer
            .as_ref()
            .expect("workspace always has an admitted buffer")
            .as_slice()
    }
}
impl Drop for Workspace {
    fn drop(&mut self) {
        if let (Some(runtime), Some(buffer)) = (&self.runtime, self.buffer.take()) {
            runtime.return_workspace(buffer);
        }
    }
}

pub(super) struct EntryCache<'a> {
    pub runtime: Option<Arc<Runtime>>,
    pub key: Key,
    pub plan: DecodePlan,
    pub bundle: &'a gix_pack::Bundle,
    pub prepared: &'a super::Prepared,
}
impl gix_pack::cache::DecodeEntry for EntryCache<'_> {
    fn get_controlled(
        &mut self,
        _pack_id: gix_pack::cache::Id,
        offset: u64,
        out: &mut Vec<u8>,
        limit: usize,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result<Option<(Kind, usize)>> {
        check()?;
        let Some(runtime) = &self.runtime else {
            return Ok(None);
        };
        let Some(entry) = runtime.lookup(
            Key {
                pack: self.bundle.pack.id,
                offset,
            },
            check,
        )?
        else {
            return Ok(None);
        };
        let bytes = entry.data.as_slice();
        if bytes.len() > limit || bytes.len() > out.capacity() {
            return Err(
                gix_error::corruption("cached base exceeds admitted decode workspace").into(),
            );
        }
        runtime.note_hit();
        out.clear();
        for chunk in bytes.chunks(32 * 1024) {
            check()?;
            out.extend_from_slice(chunk);
        }
        check()?;
        Ok(Some((entry.plan.header.kind, entry.compressed)))
    }
    fn put_controlled(
        &mut self,
        _pack_id: gix_pack::cache::Id,
        offset: u64,
        data: &[u8],
        kind: Kind,
        compressed: usize,
        check: &dyn Fn() -> gix_error::Result,
    ) -> gix_error::Result {
        check()?;
        // A callback belongs to one open bundle. The opaque library key is
        // process-local; this cache and its admitted plans use snapshot ordinals.
        let key = Key {
            pack: self.bundle.pack.id,
            offset,
        };
        if key != self.key {
            let Some(runtime) = &self.runtime else {
                return Ok(());
            };
            if !runtime.may_store_intermediate(key, data.len(), check)? {
                return Ok(());
            }
            // Prepared metadata is bounded by admitted chain depth. Bind the
            // decoder's data offset to this physical entry and its original full
            // chain plan, not the requested target's resource summary.
            for prepared in &self.prepared.plans {
                check()?;
                if prepared.key != key || !prepared.is_ofs_delta {
                    continue;
                }
                if kind != prepared.plan.header.kind
                    || data.len() as u64 != prepared.plan.header.size
                {
                    return Err(gix_error::corruption(
                        "decoded intermediate disagrees with its preflight header",
                    )
                    .into());
                }
                // First protect the root's mandatory returned backing. Then
                // admit this optional entry's actual allocation and metadata
                // before hashing: repeated global-admission misses do no hash
                // work and cannot consume the caller's result capacity.
                if !self.prepared.protect_output(&runtime.budget, check)? {
                    return Ok(());
                }
                let Some(mut storage) = runtime.entry_storage(data.len(), check)? else {
                    return Ok(());
                };
                let id = super::hash_object_with(
                    self.bundle.index.object_hash(),
                    kind,
                    data,
                    check,
                    |_| {},
                )?;
                // No reverse index or caller-provided proof is needed: only a
                // digest indexed at this exact physical location may be sealed.
                let Some(position) = self.bundle.index.lookup(id.as_ref()) else {
                    return Ok(());
                };
                if self.bundle.index.pack_offset_at_index(position)? != prepared.location.offset {
                    return Ok(());
                }
                check()?;
                Runtime::copy_entry(data, &mut storage.data, check)?;
                let candidate = Runtime::entry(key, id, prepared.plan, compressed, storage);
                runtime.publish(&candidate, check)?;
                return Ok(());
            }
            return Ok(());
        }
        if kind != self.plan.header.kind || data.len() as u64 != self.plan.header.size {
            return Err(gix_error::corruption(
                "decoded object disagrees with its preflight header",
            )
            .into());
        }
        // The maintained decoder may call this before it returns its final
        // outcome. Publication belongs after decode_at validates that outcome
        // and verifies the object hash, including when optional admission fails.
        Ok(())
    }
    // Legacy entrypoints intentionally never perform hidden uncontrolled work.
    fn get(&mut self, _: gix_pack::cache::Id, _: u64, _: &mut Vec<u8>) -> Option<(Kind, usize)> {
        None
    }
    fn put(&mut self, _: gix_pack::cache::Id, _: u64, _: &[u8], _: Kind, _: usize) {}
}
