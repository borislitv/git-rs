//! Immutable object-store ranges, not a mapped temporary repository. Index bytes
//! are authenticated by the source adapter; every returned object is rehashed.
//! Only a requested entry and its bounded delta dependencies are reconstructed.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    ops::Deref,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use gix_hash::{ObjectId, oid};
use sha2::{Digest, Sha256};

use super::{
    DecodeLimit, DecodePlan, DecoderCacheStats, DecoderOptions, PackLocation, Runtime,
    acceleration::Key,
};
use crate::{
    CapacityBudget, CapacityBuffer, CapacityReservation, Control, Object, ReadLimits,
    SnapshotIdentity, VerifiedObjectProvider,
    objects::{Result, VerifiedObject, invalid},
    storage::{Set, sort_controlled},
};

const DEFAULT_INDEX_OBJECTS: usize = 4_000_000;

/// Replacements must still fit a default cold reader, independently of any
/// larger input catalog a particular deployment can read.
pub fn check_index_object_count(count: usize) -> Result<()> {
    check_index_limit(count, DEFAULT_INDEX_OBJECTS)
}

fn check_index_limit(count: usize, limit: usize) -> Result<()> {
    if count > limit {
        return Err(invalid("range-backed index object count exceeded"));
    }
    Ok(())
}

/// An authorized immutable catalog with a source hold owned by the implementor.
/// Index acquisition must verify its complete catalog digest. Range reads must
/// return exactly the requested bytes or fail, enforce an absolute deadline and
/// never interpret keys/configuration as local paths or executable programs.
pub trait PackSource {
    fn pack_count(&self) -> usize;
    fn pack_size(&self, pack: usize) -> Result<u64>;
    fn pack_hash(&self, pack: usize) -> Result<ObjectId>;
    fn pack_digest(&self, pack: usize) -> Result<[u8; 32]>;

    /// Discard optional cached ranges after a physical source read/validation
    /// fails. This is bounded local cleanup, never network I/O or authorization.
    /// Existing pins must retain their backing/admission until their last owner.
    fn discard_cached(&self, _pack: usize) {}
    fn index(
        &self,
        pack: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<CapacityBuffer>;
    /// Optional, authenticated by the same catalog digest as `index`. The
    /// adapter must count a hit against the same source index byte limit.
    fn shared_index(&self, _pack: usize, _control: &Control) -> Result<Option<Arc<SharedIndex>>> {
        Ok(None)
    }
    fn read_exact(
        &self,
        pack: usize,
        offset: u64,
        output: &mut [u8],
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<()>;

    /// An immutable owner, never a detached/unadmitted Vec. Adapters can return a
    /// cache pin without copying; the default owns exact job-admitted backing.
    fn read_shared(
        &self,
        pack: usize,
        offset: u64,
        length: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<SharedRange> {
        let mut bytes = budget.buffer(length)?;
        bytes.resize_controlled(length, 0, control)?;
        self.read_exact(pack, offset, bytes.as_mut_slice(), control, budget)?;
        Ok(SharedRange::new(Arc::new(bytes)))
    }
}

/// A source that can bind each verified index to an immutable catalog entry.
/// The returned digest must be the one checked by `PackSource::index`.
pub trait IndexedSource: PackSource {
    fn index_identity(&self, pack: usize) -> Result<(u64, [u8; 32])>;
}

trait RangeBytes: AsRef<[u8]> + Send + Sync {}
impl<T: AsRef<[u8]> + Send + Sync> RangeBytes for T {}

#[derive(Clone)]
pub struct SharedRange(Arc<dyn RangeBytes>);
impl SharedRange {
    pub fn new<T: AsRef<[u8]> + Send + Sync + 'static>(owner: Arc<T>) -> Self {
        Self(owner)
    }
}
impl Deref for SharedRange {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.0.as_ref().as_ref()
    }
}

// Scan in store-sized ranges, but don't rehash an entire range on every
// random access. Power-of-two leaves divide a scan exactly; even the largest
// pack needs no more digests or resident block bytes than the original scan.
const SCAN_BYTES: u64 = 4 * 1024 * 1024;
const MIN_PROOF_BYTES: u64 = 64 * 1024;
const VERIFIED_BLOCK_SLOTS: usize = 4;
const MAX_SOURCE_PACK: u64 = 12 * 1024 * 1024 * 1024;
const MAX_PROOF_BLOCKS: u64 = MAX_SOURCE_PACK / SCAN_BYTES;

struct PackProof {
    size: u64,
    digest: [u8; 32],
    block_bytes: u64,
    blocks: Vec<[u8; 32]>,
    _capacity: CapacityReservation,
}

#[derive(Clone)]
struct VerifiedBlock {
    pack: usize,
    offset: u64,
    bytes: Arc<CapacityBuffer>,
}

/// Exact encoded bytes from a catalog-SHA-256-verified pack and independently
/// authenticated index. Its private construction is separate from source/want
/// authorization. Re-encoding OFS headers still requires the output base ID.
pub struct PackedObject {
    pub(crate) id: ObjectId,
    pub(crate) entry: gix_pack::data::Entry,
    pub(crate) base: Option<ObjectId>,
    pub(crate) bytes: CapacityBuffer,
    plan: DecodePlan,
}

impl PackedObject {
    pub(crate) fn validate_transfer(&self, limits: ReadLimits) -> Result<()> {
        self.plan.validate_transfer(limits)
    }
}

/// A parsed index belongs to the exact immutable input, not a pack ordinal or
/// a request. The parsed file pins only the bytes, never this memo or a lease.
pub struct SharedIndex {
    bytes: Arc<CapacityBuffer>,
    parsed: OnceLock<Arc<Index>>,
    budget: CapacityBudget,
    _capacity: CapacityReservation,
}

impl SharedIndex {
    pub fn new(bytes: Arc<CapacityBuffer>, budget: &CapacityBudget) -> Option<Arc<Self>> {
        let charge = std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>();
        Some(Arc::new(Self {
            bytes,
            parsed: OnceLock::new(),
            budget: budget.clone(),
            _capacity: budget.reservation(charge).ok()?,
        }))
    }
}

enum IndexBytes {
    Private(CapacityBuffer),
    Shared(Arc<CapacityBuffer>),
}
impl Deref for IndexBytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Private(bytes) => bytes.as_slice(),
            Self::Shared(bytes) => bytes.as_slice(),
        }
    }
}

// On 64-bit targets the mask occupies the former padding in (u64, u32).
// The offset and ordinal are sorted physically. Masks are independent buckets
// populated after sorting from the full, verified index, never an authority.
#[derive(Clone, Copy)]
struct Physical {
    offset: u64,
    position: u32,
    mask: u32,
}

#[derive(Clone, Copy)]
struct Probe {
    prefix: u32,
    mask: u32,
}

impl Probe {
    fn new(id: &oid) -> Self {
        let b = id.as_bytes();
        Self {
            prefix: u32::from_be_bytes([b[0], b[1], b[2], b[3]]),
            mask: (1 << (b[4] & 31)) | (1 << (b[5] & 31)),
        }
    }

    fn bucket(self, count: usize) -> usize {
        ((u64::from(self.prefix) * count as u64) >> 32) as usize
    }
}

struct Index {
    file: gix_pack::index::File<IndexBytes>,
    offsets: Vec<Physical>,
    pack_size: u64,
    _capacity: CapacityReservation,
}

/// One job's immutable catalog, without a lease, provider, cancellation flag
/// or mutable decode plan. A lane supplies its own held source each time.
pub struct SharedCatalog {
    indexes: Vec<Option<Arc<Index>>>,
    fingerprint: [u8; 32],
    runtime: Arc<Runtime>,
    identity: SnapshotIdentity,
    budget: CapacityBudget,
    limits: ReadLimits,
    max_index_objects: usize,
    _capacity: CapacityReservation,
}

fn fingerprint(source: &impl IndexedSource, control: &Control) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    for ordinal in 0..source.pack_count() {
        control.check()?;
        hash.update(source.pack_size(ordinal)?.to_be_bytes());
        hash.update(source.pack_digest(ordinal)?);
        hash.update(source.pack_hash(ordinal)?.as_slice());
        let (size, digest) = source.index_identity(ordinal)?;
        hash.update(size.to_be_bytes());
        hash.update(digest);
    }
    Ok(hash.finalize().into())
}

impl SharedCatalog {
    pub fn lane<S: IndexedSource>(
        &self,
        source: S,
        expected: &SnapshotIdentity,
        control: &Control,
    ) -> Result<RangePackSet<S>> {
        control.check()?;
        if expected != &self.identity
            || self.indexes.len() != source.pack_count()
            || self.fingerprint != fingerprint(&source, control)?
        {
            return Err(invalid("shared decoder catalog changed"));
        }
        let mut lane = RangePackSet::from_runtime(
            source,
            expected.clone(),
            self.budget.clone(),
            self.limits,
            self.max_index_objects,
            self.runtime.clone(),
            control,
        )?;
        lane.indexes.get_mut().clone_from_slice(&self.indexes);
        Ok(lane)
    }

    pub fn statistics(&self, control: &Control) -> Result<DecoderCacheStats> {
        self.runtime.stats(control)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Frame {
    location: PackLocation,
    id: ObjectId,
    end: u64,
}

const JOURNAL_SLOTS: usize = 1 << 18;
const JOURNAL_PROBES: usize = 32;

#[derive(Clone, Copy, Debug, Default)]
pub struct VerificationStats {
    pub sha1_calls: u64,
    pub sha1_bytes: u64,
    pub sha1_time: Duration,
    pub sha256_bytes: u64,
    pub sha256_time: Duration,
    pub journal_records: u64,
    pub recorded_sha1_bytes: u64,
    pub journal_hits: u64,
    pub avoided_sha1_bytes: u64,
    /// Successful full verifications that did not produce a reusable record;
    /// these can include repeat visits if admission is exhausted.
    pub unrecorded_sha1_calls: u64,
    pub journal_mismatches: u64,
    pub journal_capacity_bytes: usize,
    pub authenticated_scan_bytes: u64,
    pub authenticated_scan_time: Duration,
    pub authenticated_block_bytes: u64,
    pub authenticated_block_time: Duration,
    pub authenticated_span_bytes: u64,
}

impl<S: PackSource> crate::objects::SnapshotSession<RangePackSet<S>> {
    /// Snapshot of verification work performed by this range provider only.
    pub fn range_verification_stats(&self) -> VerificationStats {
        self.provider.verification_stats()
    }
}

#[derive(Clone, Copy)]
struct VerificationRecord {
    frame: Frame,
    base: Option<Frame>,
    plan: DecodePlan,
    encoded: [u8; 32],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JournalScope {
    All,
    Blobs,
}

// The provider owns the held catalog and authenticated indexes. No entries
// cross providers or controls. Slots never evict or replace a successful proof.
struct VerificationJournal {
    scope: JournalScope,
    slots: Vec<Option<VerificationRecord>>,
    _capacity: CapacityReservation,
    control: Control,
}

impl VerificationJournal {
    fn probe(&self, location: PackLocation) -> Option<(usize, Option<VerificationRecord>)> {
        let hash = location.offset.wrapping_mul(0x9e3779b97f4a7c15)
            ^ (location.pack as u64).wrapping_mul(0xbf58476d1ce4e5b9);
        let start = (hash >> (64 - JOURNAL_SLOTS.ilog2())) as usize;
        for offset in 0..JOURNAL_PROBES {
            let slot = (start + offset) & (JOURNAL_SLOTS - 1);
            let record = self.slots[slot];
            if record.is_none_or(|r| r.frame.location == location) {
                return Some((slot, record));
            }
        }
        None
    }
}

#[derive(Clone, Copy)]
enum PlanUse<'a> {
    Decode,
    ComparePhysical,
    Retained(&'a BTreeSet<usize>),
    TransferHeader,
    AuthenticatedCopy,
}

// The complete entry is still read and compared against `entry` by `inflate`.
struct PreparedEntry {
    frame: Frame,
    source: PreparedSource,
    plan: DecodePlan,
}

enum PreparedSource {
    Packed(gix_pack::data::Entry),
    Verified,
}

struct PendingRead {
    entries: Vec<Option<PreparedEntry>>,
    _capacity: CapacityReservation,
    control: Control,
}

impl PendingRead {
    fn matches(&self, id: &oid, location: PackLocation, control: &Control) -> bool {
        let root = self.entries[0].as_ref().expect("prepared root");
        root.frame.id.as_ref() == id
            && root.frame.location == location
            && self.control.deadline() == control.deadline()
            && std::ptr::eq(
                self.control.cancellation_flag(),
                control.cancellation_flag(),
            )
    }
}

/// One admitted job's range-backed physical provider. All indexes, decoder
/// caches and temporary backing drop before the source hold. No network operation
/// is performed with a state/cache lock or RefCell borrow held.
pub struct RangePackSet<S> {
    indexes: RefCell<Vec<Option<Arc<Index>>>>,
    proofs: RefCell<Vec<Option<PackProof>>>,
    verified_blocks: RefCell<[Option<VerifiedBlock>; VERIFIED_BLOCK_SLOTS]>,
    last_location: Cell<Option<(ObjectId, PackLocation)>>,
    discards: Cell<(u64, usize)>,
    prepare_next_read: bool,
    stream_requested_blobs: bool,
    pending_read: RefCell<Option<PendingRead>>,
    journal: RefCell<Option<VerificationJournal>>,
    verification: Option<Cell<VerificationStats>>,
    runtime: Arc<Runtime>,
    identity: SnapshotIdentity,
    budget: CapacityBudget,
    limits: ReadLimits,
    max_index_objects: usize,
    _capacity: CapacityReservation,
    source: S,
}

impl<S: PackSource> RangePackSet<S> {
    pub fn new(
        source: S,
        identity: SnapshotIdentity,
        budget: CapacityBudget,
        limits: ReadLimits,
        options: DecoderOptions,
        control: &Control,
    ) -> Result<Self> {
        Self::new_with_index_limit(
            source,
            identity,
            budget,
            limits,
            DEFAULT_INDEX_OBJECTS,
            options,
            control,
        )
    }

    /// Opt in per reader, not per cached index. A shared job's lanes inherit
    /// the same validated bound along with its decoder and capacity budget.
    pub fn new_with_index_limit(
        source: S,
        identity: SnapshotIdentity,
        budget: CapacityBudget,
        limits: ReadLimits,
        max_index_objects: usize,
        options: DecoderOptions,
        control: &Control,
    ) -> Result<Self> {
        control.check()?;
        if !(1..=64_000_000).contains(&max_index_objects) {
            return Err(invalid("invalid range-backed index object limit"));
        }
        let runtime = Runtime::new(options, budget.clone(), control)?;
        Self::from_runtime(
            source,
            identity,
            budget,
            limits,
            max_index_objects,
            runtime,
            control,
        )
    }

    pub fn into_shared(self, control: &Control) -> Result<SharedCatalog>
    where
        S: IndexedSource,
    {
        let fingerprint = fingerprint(&self.source, control)?;
        for pack in 0..self.source.pack_count() {
            self.index(pack, control)?;
        }
        Ok(SharedCatalog {
            indexes: self.indexes.into_inner(),
            fingerprint,
            runtime: self.runtime,
            identity: self.identity,
            budget: self.budget,
            limits: self.limits,
            max_index_objects: self.max_index_objects,
            _capacity: self._capacity,
        })
    }

    fn from_runtime(
        source: S,
        identity: SnapshotIdentity,
        budget: CapacityBudget,
        limits: ReadLimits,
        max_index_objects: usize,
        runtime: Arc<Runtime>,
        control: &Control,
    ) -> Result<Self> {
        control.check()?;
        limits.validate()?;
        let count = source.pack_count();
        if count > 4096 || count > limits.max_graph_objects {
            return Err(invalid("range-backed source pack count exceeded"));
        }
        let mut capacity = budget.reservation(
            count
                * (std::mem::size_of::<Option<Arc<Index>>>()
                    + std::mem::size_of::<Option<PackProof>>()),
        )?;
        let mut indexes = Vec::new();
        indexes.try_reserve_exact(count)?;
        indexes.resize_with(count, || None);
        let mut proofs = Vec::new();
        proofs.try_reserve_exact(count)?;
        proofs.resize_with(count, || None);
        capacity.resize(
            indexes.capacity() * std::mem::size_of::<Option<Arc<Index>>>()
                + proofs.capacity() * std::mem::size_of::<Option<PackProof>>(),
        )?;
        Ok(Self {
            indexes: RefCell::new(indexes),
            proofs: RefCell::new(proofs),
            verified_blocks: RefCell::new(std::array::from_fn(|_| None)),
            last_location: Cell::new(None),
            discards: Cell::new((0, 0)),
            prepare_next_read: false,
            stream_requested_blobs: false,
            pending_read: RefCell::new(None),
            journal: RefCell::new(None),
            verification: None,
            runtime,
            identity,
            budget,
            limits,
            max_index_objects,
            _capacity: capacity,
            source,
        })
    }

    /// Retain at most one chain from a cold header lookup for the next matching
    /// header or object lookup. The caller must perform its source authorization
    /// and operation checks even if a header no longer has to read a range.
    pub fn with_prepared_reads(mut self) -> Self {
        self.prepare_next_read = true;
        self
    }

    /// For a caller streaming distinct blobs, keep new requested blob bodies
    /// from displacing shared delta bases. Previously cached bases still hit
    /// when requested directly; lookup and verification are unchanged.
    pub fn with_streamed_blobs(mut self) -> Self {
        self.stream_requested_blobs = true;
        self
    }

    pub fn with_verification_stats(mut self) -> Self {
        self.enable_verification_stats();
        self
    }

    pub fn enable_verification_stats(&mut self) {
        self.verification.get_or_insert_with(Default::default);
    }

    /// Enable request-local reuse of successful physical SHA1DC proofs. A
    /// denied allocation or full probe window falls back to the original verifier.
    pub fn with_verification_journal(self, control: &Control) -> Result<Self> {
        self.with_journal(control, JournalScope::All)
    }

    /// Reserve the same bounded journal for blobs and their delta bases.
    /// Other kinds still undergo full verification on every decode.
    pub fn with_blob_verification_journal(self, control: &Control) -> Result<Self> {
        self.with_journal(control, JournalScope::Blobs)
    }

    fn with_journal(mut self, control: &Control, scope: JournalScope) -> Result<Self> {
        self.enable_verification_stats();
        control.check()?;
        if self.identity.object_hash != gix_hash::Kind::Sha1 {
            return Ok(self);
        }
        if let Some(journal) = self.journal.get_mut()
            && journal.scope != scope
        {
            // Start a fresh journal in the existing reservation. A second
            // allocation could be denied, leaving the wrong policy active.
            for chunk in journal.slots.chunks_mut(1024) {
                control.check()?;
                chunk.fill(None);
            }
            control.check()?;
            journal.scope = scope;
            journal.control = control.clone();
            return Ok(self);
        }
        let width = std::mem::size_of::<Option<VerificationRecord>>();
        let Ok(mut capacity) = self.budget.reservation(JOURNAL_SLOTS * width) else {
            return Ok(self);
        };
        let mut slots = Vec::new();
        if slots.try_reserve_exact(JOURNAL_SLOTS).is_err()
            || capacity.resize(slots.capacity() * width).is_err()
        {
            return Ok(self);
        }
        for len in (1024..=JOURNAL_SLOTS).step_by(1024) {
            control.check()?;
            slots.resize(len, None);
        }
        control.check()?;
        self.update_verification(|s| s.journal_capacity_bytes = slots.capacity() * width);
        *self.journal.get_mut() = Some(VerificationJournal {
            scope,
            slots,
            _capacity: capacity,
            control: control.clone(),
        });
        Ok(self)
    }

    /// Closed numeric counters also readable after cancellation.
    pub fn verification_stats(&self) -> VerificationStats {
        self.verification
            .as_ref()
            .map_or_else(Default::default, Cell::get)
    }

    fn update_verification(&self, update: impl FnOnce(&mut VerificationStats)) {
        if let Some(stats) = &self.verification {
            let mut value = stats.get();
            update(&mut value);
            stats.set(value);
        }
    }

    fn journal_probe(
        &self,
        location: PackLocation,
        kind: gix_object::Kind,
    ) -> Option<(usize, Option<VerificationRecord>)> {
        let journal = self.journal.borrow();
        let journal = journal.as_ref()?;
        // Never hide an existing proof if a changed physical header now
        // claims another kind. Only filter admission to empty slots.
        journal.probe(location).filter(|(_, record)| {
            record.is_some() || journal.scope == JournalScope::All || kind == gix_object::Kind::Blob
        })
    }

    fn retain_prepared(
        &self,
        entries: impl Iterator<Item = Option<PreparedEntry>>,
        len: usize,
        control: &Control,
    ) -> Result<()> {
        let entry_bytes = std::mem::size_of::<Option<PreparedEntry>>();
        let Ok(mut capacity) = self.budget.reservation(len * entry_bytes) else {
            return Ok(control.check()?);
        };
        let mut owned = Vec::new();
        if owned.try_reserve_exact(len).is_err()
            || capacity.resize(owned.capacity() * entry_bytes).is_err()
        {
            return Ok(control.check()?);
        }
        owned.extend(entries.take(len));
        control.check()?;
        *self.pending_read.borrow_mut() = Some(PendingRead {
            entries: owned,
            _capacity: capacity,
            control: control.clone(),
        });
        Ok(())
    }

    fn index(&self, pack: usize, control: &Control) -> Result<()> {
        self.source_read(pack, control, || self.load_index(pack, control))
    }

    fn source_read<T>(
        &self,
        pack: usize,
        control: &Control,
        read: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let before = self.discards.get().0;
        let result = read();
        // Any REF on a failing cross-pack chain may itself be corrupt.
        // Coalesce nested discards of the same pack, never distinct packs.
        let (after, last_pack) = self.discards.get();
        if let Err(error) = &result
            && (before == after || last_pack != pack)
            && control.check().is_ok()
            && !error.is::<crate::CapacityError>()
            && !error.is::<std::collections::TryReserveError>()
        {
            self.discards.set((after.wrapping_add(1), pack));
            self.source.discard_cached(pack);
        }
        result
    }

    fn load_index(&self, pack: usize, control: &Control) -> Result<()> {
        control.check()?;
        if self.indexes.borrow().get(pack).is_none() {
            return Err(invalid("range-backed pack ordinal is out of bounds"));
        }
        if self.indexes.borrow()[pack].is_some() {
            return Ok(());
        }
        let shared = self.source.shared_index(pack, control)?;
        let size = self.source.pack_size(pack)?;
        if let Some(index) = shared.as_ref().and_then(|input| input.parsed.get()) {
            if size != index.pack_size {
                return Err(invalid("pack size changed for cached index"));
            }
            self.check_pack(pack, size, &index.file, control)?;
            self.indexes.borrow_mut()[pack] = Some(index.clone());
            return Ok(());
        }
        let bytes = match &shared {
            Some(input) => IndexBytes::Shared(input.bytes.clone()),
            None => IndexBytes::Private(self.source.index(pack, control, &self.budget)?),
        };
        let len = bytes.len();
        let hash_len = self.identity.object_hash.len_in_bytes();
        if len < hash_len * 2 {
            return Err(invalid("range-backed index is truncated"));
        }
        let mut hash = gix_hash::hasher(self.identity.object_hash);
        for chunk in bytes[..len - hash_len].chunks(32 * 1024) {
            control.check()?;
            hash.update(chunk);
        }
        if hash.try_finalize()?.as_slice() != &bytes[len - hash_len..] {
            return Err(invalid("range-backed index checksum mismatch"));
        }
        let file = gix_pack::index::File::from_data_controlled(
            bytes,
            Default::default(),
            self.identity.object_hash,
            &|| check(control),
        )?;
        let count = file.num_objects() as usize;
        let end = size
            .checked_sub(hash_len as u64)
            .filter(|end| *end >= 12)
            .ok_or_else(|| invalid("range-backed pack is truncated"))?;
        self.check_pack(pack, size, &file, control)?;
        let metadata_bytes = count
            .checked_mul(std::mem::size_of::<Physical>())
            .ok_or_else(|| invalid("range-backed index metadata overflow"))?;
        let mut owner = std::mem::size_of::<Index>() + 2 * std::mem::size_of::<usize>();
        if shared.is_some() {
            // A reader may outlive eviction of the enclosing source cache slot.
            owner += std::mem::size_of::<CapacityBuffer>() + 2 * std::mem::size_of::<usize>();
        }
        let charge = metadata_bytes + owner;
        let retained = shared
            .as_ref()
            .and_then(|input| input.budget.reservation(charge).ok());
        let (mut capacity, keep) = match retained {
            Some(capacity) => (capacity, true),
            None => (self.budget.reservation(charge)?, false),
        };
        let mut offsets = Vec::new();
        offsets.try_reserve_exact(count)?;
        capacity.resize(offsets.capacity() * std::mem::size_of::<Physical>() + owner)?;
        let mut previous: Option<ObjectId> = None;
        for position in 0..file.num_objects() {
            if position % 1024 == 0 {
                control.check()?;
            }
            let id = file.oid_at_index(position);
            if previous.is_some_and(|before| before.as_ref() >= id) {
                return Err(invalid("pack index object IDs are not strictly ordered"));
            }
            previous = Some(id.to_owned());
            let offset = file.pack_offset_at_index(position)?;
            if offset < 12 || offset >= end {
                return Err(invalid("pack index points outside its physical entries"));
            }
            offsets.push(Physical {
                offset,
                position,
                mask: 0,
            });
        }
        sort_controlled(&mut offsets, &self.budget, control, |a, b| {
            a.offset.cmp(&b.offset)
        })?;
        if offsets.first().is_some_and(|p| p.offset != 12) || (count == 0 && end != 12) {
            return Err(invalid(
                "pack index has inconsistent physical entry offsets",
            ));
        }
        for pos in 0..count {
            if pos % 1024 == 0 {
                control.check()?;
            }
            if pos != 0 && offsets[pos - 1].offset == offsets[pos].offset {
                return Err(invalid("pack index has duplicate physical entry offsets"));
            }
            let probe = Probe::new(file.oid_at_index(pos as u32));
            offsets[probe.bucket(count)].mask |= probe.mask;
        }
        control.check()?;
        let index = Arc::new(Index {
            file,
            offsets,
            pack_size: size,
            _capacity: capacity,
        });
        if keep && let Some(input) = shared {
            let _ = input.parsed.set(index.clone());
        }
        self.indexes.borrow_mut()[pack] = Some(index);
        Ok(())
    }

    fn check_pack(
        &self,
        pack: usize,
        size: u64,
        file: &gix_pack::index::File<IndexBytes>,
        control: &Control,
    ) -> Result<()> {
        // Both cold parses and hits in a process-wide SharedIndex pass here.
        check_index_limit(file.num_objects() as usize, self.max_index_objects)?;
        let checksum = file.pack_checksum();
        if checksum.kind() != self.identity.object_hash
            || checksum != self.source.pack_hash(pack)?
        {
            return Err(invalid("index does not belong to the catalog pack"));
        }
        let mut header = [0u8; 12];
        self.source
            .read_exact(pack, 0, &mut header, control, &self.budget)?;
        let (_, physical_count) = gix_pack::data::header::decode(&header)?;
        if physical_count != file.num_objects() {
            return Err(invalid("pack header and index object counts disagree"));
        }
        let mut trailer = gix_hash::Kind::buf();
        let hash_len = checksum.as_slice().len();
        let end = size - hash_len as u64;
        self.source
            .read_exact(pack, end, &mut trailer[..hash_len], control, &self.budget)?;
        if &trailer[..hash_len] != checksum.as_slice() {
            return Err(invalid("pack trailer and catalog identity disagree"));
        }
        Ok(control.check()?)
    }

    fn authenticate_pack(&self, pack: usize, control: &Control) -> Result<()> {
        self.source_read(pack, control, || self.authenticate_source(pack, control))
    }

    fn authenticate_source(&self, pack: usize, control: &Control) -> Result<()> {
        control.check()?;
        let size = self.source.pack_size(pack)?;
        let digest = self.source.pack_digest(pack)?;
        if let Some(proof) = self.proofs.borrow()[pack].as_ref() {
            if proof.size != size || proof.digest != digest {
                return Err(invalid(
                    "immutable source pack identity changed after authentication",
                ));
            }
            return Ok(());
        }
        if size > MAX_SOURCE_PACK {
            return Err(invalid("source pack exceeds authenticated range profile"));
        }
        let block_bytes = size
            .div_ceil(MAX_PROOF_BLOCKS)
            .next_power_of_two()
            .max(MIN_PROOF_BYTES);
        let count = usize::try_from(size.div_ceil(block_bytes))?;
        let mut capacity = self
            .budget
            .reservation(count * std::mem::size_of::<[u8; 32]>())?;
        let mut blocks = Vec::new();
        blocks.try_reserve_exact(count)?;
        capacity.resize(blocks.capacity() * std::mem::size_of::<[u8; 32]>())?;
        let started = self.verification.as_ref().map(|_| Instant::now());
        let mut full = Sha256::new();
        // Controlled resize changes length only. Admit one reusable block,
        // charging only the actual pack size when it is smaller than a block.
        let mut bytes = self.budget.buffer(usize::try_from(size.min(SCAN_BYTES))?)?;
        for offset in (0..size).step_by(SCAN_BYTES as usize) {
            control.check()?;
            let length = usize::try_from((size - offset).min(SCAN_BYTES))?;
            bytes.resize_controlled(length, 0, control)?;
            self.source
                .read_exact(pack, offset, bytes.as_mut_slice(), control, &self.budget)?;
            for leaf in bytes.as_slice().chunks(block_bytes as usize) {
                let mut block = Sha256::new();
                for chunk in leaf.chunks(32 * 1024) {
                    control.check()?;
                    full.update(chunk);
                    block.update(chunk);
                }
                blocks.push(block.finalize().into());
            }
        }
        let actual: [u8; 32] = full.finalize().into();
        if actual != digest
            || digest != self.source.pack_digest(pack)?
            || size != self.source.pack_size(pack)?
        {
            return Err(invalid("complete immutable source pack digest mismatch"));
        }
        control.check()?;
        self.proofs.borrow_mut()[pack] = Some(PackProof {
            size,
            digest,
            block_bytes,
            blocks,
            _capacity: capacity,
        });
        if let Some(started) = started {
            self.update_verification(|s| {
                s.authenticated_scan_bytes = s.authenticated_scan_bytes.saturating_add(size);
                s.authenticated_scan_time =
                    s.authenticated_scan_time.saturating_add(started.elapsed());
            });
        }
        Ok(())
    }

    fn authenticated_bytes(&self, frame: Frame, control: &Control) -> Result<CapacityBuffer> {
        self.source_read(frame.location.pack, control, || {
            self.read_authenticated_bytes(frame, control)
        })
    }

    fn read_authenticated_bytes(&self, frame: Frame, control: &Control) -> Result<CapacityBuffer> {
        self.authenticate_pack(frame.location.pack, control)?;
        let (size, block_bytes) = {
            let proofs = self.proofs.borrow();
            let proof = proofs[frame.location.pack]
                .as_ref()
                .expect("authenticated pack");
            (proof.size, proof.block_bytes)
        };
        let length = frame
            .end
            .checked_sub(frame.location.offset)
            .filter(|_| frame.end <= size)
            .ok_or_else(|| invalid("authenticated range lies outside pack"))?;
        let length = usize::try_from(length)?;
        let max = self
            .limits
            .max_decode_bytes
            .checked_add(self.limits.max_decode_bytes / 1000)
            .and_then(|n| n.checked_add(65536))
            .ok_or_else(|| invalid("encoded entry limit overflow"))?;
        if length > max {
            return Err(invalid("encoded entry exceeds bounded copy profile"));
        }
        let mut output = self.budget.buffer(length)?;
        output.resize_controlled(length, 0, control)?;
        let mut offset = frame.location.offset;
        let mut written = 0;
        while offset < frame.end {
            control.check()?;
            let start = offset / block_bytes * block_bytes;
            let existing = {
                let mut slots = self.verified_blocks.borrow_mut();
                let hit = slots.iter().position(|slot| {
                    slot.as_ref().is_some_and(|block| {
                        block.pack == frame.location.pack
                            && (block.offset..block.offset + block.bytes.as_slice().len() as u64)
                                .contains(&offset)
                    })
                });
                hit.and_then(|index| {
                    slots[..=index].rotate_right(1);
                    slots[0].clone()
                })
            };
            let block = if let Some(block) = existing {
                block
            } else {
                let started = self.verification.as_ref().map(|_| Instant::now());
                // Keep contiguous bodies coalesced even when the adapter has
                // no cache. Never straddle an underlying store range.
                let scan_end = start / SCAN_BYTES * SCAN_BYTES + SCAN_BYTES;
                let end = frame
                    .end
                    .next_multiple_of(block_bytes)
                    .min(scan_end)
                    .min(size);
                let length = usize::try_from(end - start)?;
                // Drop the LRU before admitting another block. The bytes we
                // hash are provider-owned and have no external mutable owner.
                self.verified_blocks.borrow_mut()[VERIFIED_BLOCK_SLOTS - 1] = None;
                let mut bytes = self.budget.buffer(length)?;
                bytes.resize_controlled(length, 0, control)?;
                self.source.read_exact(
                    frame.location.pack,
                    start,
                    bytes.as_mut_slice(),
                    control,
                    &self.budget,
                )?;
                let first = usize::try_from(start / block_bytes)?;
                for (i, leaf) in bytes.as_slice().chunks(block_bytes as usize).enumerate() {
                    let mut hash = Sha256::new();
                    for chunk in leaf.chunks(32 * 1024) {
                        control.check()?;
                        hash.update(chunk);
                    }
                    let actual: [u8; 32] = hash.finalize().into();
                    let expected = self.proofs.borrow()[frame.location.pack]
                        .as_ref()
                        .expect("complete pack digest was verified")
                        .blocks[first + i];
                    if actual != expected {
                        return Err(invalid(
                            "immutable source range changed after authentication",
                        ));
                    }
                }
                let block = VerifiedBlock {
                    pack: frame.location.pack,
                    offset: start,
                    bytes: Arc::new(bytes),
                };
                let mut slots = self.verified_blocks.borrow_mut();
                slots.rotate_right(1);
                slots[0] = Some(block.clone());
                if let Some(started) = started {
                    self.update_verification(|s| {
                        s.authenticated_block_bytes =
                            s.authenticated_block_bytes.saturating_add(length as u64);
                        s.authenticated_block_time =
                            s.authenticated_block_time.saturating_add(started.elapsed());
                    });
                }
                block
            };
            let within = usize::try_from(offset - block.offset)?;
            let bytes = block.bytes.as_slice();
            let count = usize::try_from(frame.end - offset)?.min(bytes.len() - within);
            for (source, destination) in bytes[within..within + count]
                .chunks(32 * 1024)
                .zip(output.as_mut_slice()[written..written + count].chunks_mut(32 * 1024))
            {
                control.check()?;
                destination.copy_from_slice(source);
            }
            written += count;
            offset += count as u64;
        }
        Ok(output)
    }

    pub fn packed_object(&self, id: &oid, control: &Control) -> Result<Option<PackedObject>> {
        self.packed_with_bases(id, control, None)
    }

    fn packed_with_bases(
        &self,
        id: &oid,
        control: &Control,
        output: Option<&crate::selection::ObjectSelection>,
    ) -> Result<Option<PackedObject>> {
        drop(self.pending_read.take());
        let Some(location) = self.locate(id, control)? else {
            return Ok(None);
        };
        let mut chain = [None, None];
        let plan = self.prepare(
            location,
            control,
            self.limits,
            &mut [None; 65],
            0,
            PlanUse::AuthenticatedCopy,
            &mut chain,
        )?;
        let [Some(root), parent] = chain else {
            return Err(invalid("missing authenticated entry plan"));
        };
        if let (Some(output), Some(base)) = (output, &parent)
            && !output.contains(&base.frame.id)
        {
            // This entry must be reconstructed from its physical chain. An
            // unrelated first-match encoding won't participate in that read.
            return Ok(None);
        }
        let bytes = self.authenticated_bytes(root.frame, control)?;
        let entry = gix_pack::data::Entry::from_bytes(
            bytes.as_slice(),
            location.offset,
            self.identity.object_hash,
        )?;
        if !matches!(root.source, PreparedSource::Packed(expected) if entry == expected) {
            return Err(invalid("authenticated entry header changed"));
        }
        let base = match entry.header {
            gix_pack::data::entry::Header::RefDelta { base_id } => Some(base_id),
            gix_pack::data::entry::Header::OfsDelta { .. } => {
                let base = parent.ok_or_else(|| invalid("missing authenticated base plan"))?;
                // Output uses REF and the first encoding of each OID. Keep
                // depth strictly decreasing along each substituted edge. Neither
                // workspace component nor cumulative decode bytes may grow:
                // compaction must preserve the ability to reconstruct the result.
                // This permits equivalent duplicate deltas without splicing
                // two physically valid chains into a cycle or a longer chain.
                if location.pack != 0 {
                    let winner = self
                        .locate(&base.frame.id, control)?
                        .ok_or_else(|| invalid("missing output delta base"))?;
                    if winner != base.frame.location {
                        let first = self.prepare(
                            winner,
                            control,
                            self.limits,
                            &mut [None; 65],
                            0,
                            PlanUse::AuthenticatedCopy,
                            &mut [],
                        )?;
                        if !first.can_replace(base.plan) {
                            return Ok(None);
                        }
                    }
                }
                Some(base.frame.id)
            }
            _ => None,
        };
        control.check()?;
        Ok(Some(PackedObject {
            id: id.to_owned(),
            entry,
            base,
            bytes,
            plan,
        }))
    }

    pub fn locate(&self, id: &oid, control: &Control) -> Result<Option<PackLocation>> {
        control.check()?;
        // A header read is normally followed by a read of the same object.
        // Reuse only a positive, first-match result for this immutable catalog;
        // retained subsets and alternate physical copies always use locate_in.
        if let Some((previous, location)) = self.last_location.get()
            && previous.as_ref() == id
        {
            return Ok(Some(location));
        }
        let count = self.indexes.borrow().len();
        let found = self.locate_in(id, control, 0..count)?;
        if let Some(location) = found {
            self.last_location.set(Some((id.to_owned(), location)));
        }
        Ok(found)
    }

    fn locate_in(
        &self,
        id: &oid,
        control: &Control,
        packs: impl IntoIterator<Item = usize>,
    ) -> Result<Option<PackLocation>> {
        control.check()?;
        if id.kind() != self.identity.object_hash {
            return Err(invalid("range-backed object hash format mismatch"));
        }
        let probe = (self.indexes.borrow().len() > 1).then(|| Probe::new(id));
        for (ordinal, pack) in packs.into_iter().enumerate() {
            if ordinal % 32 == 31 {
                control.check()?;
            }
            let mut indexes = self.indexes.borrow();
            if pack >= indexes.len() {
                return Err(invalid("pack ordinal outside held catalog"));
            }
            if indexes[pack].is_none() {
                drop(indexes);
                self.index(pack, control)?;
                indexes = self.indexes.borrow();
            }
            let index = indexes[pack].as_ref().expect("index was acquired");
            if let Some(probe) = probe
                && index
                    .offsets
                    .get(probe.bucket(index.offsets.len()))
                    .is_none_or(|entry| entry.mask & probe.mask != probe.mask)
            {
                continue;
            }
            if let Some(position) = index.file.lookup(id) {
                control.check()?;
                return Ok(Some(PackLocation {
                    pack,
                    offset: index.file.pack_offset_at_index(position)?,
                }));
            }
        }
        control.check()?;
        Ok(None)
    }

    fn frame(&self, location: PackLocation, control: &Control) -> Result<Frame> {
        self.index(location.pack, control)?;
        let indexes = self.indexes.borrow();
        let index = indexes[location.pack].as_ref().expect("index was acquired");
        let position = index
            .offsets
            .binary_search_by_key(&location.offset, |entry| entry.offset)
            .map_err(|_| invalid("delta base does not point to a physical entry"))?;
        let end = match index.offsets.get(position + 1) {
            Some(entry) => entry.offset,
            None => index.pack_size - self.identity.object_hash.len_in_bytes() as u64,
        };
        Ok(Frame {
            location,
            id: index
                .file
                .oid_at_index(index.offsets[position].position)
                .to_owned(),
            end,
        })
    }

    fn entry(&self, frame: Frame, control: &Control) -> Result<gix_pack::data::Entry> {
        let mut header = [0; 64];
        let count = usize::try_from((frame.end - frame.location.offset).min(header.len() as u64))?;
        if self.proofs.borrow()[frame.location.pack].is_some() {
            let bytes = self.authenticated_bytes(
                Frame {
                    end: frame.location.offset + count as u64,
                    ..frame
                },
                control,
            )?;
            header[..count].copy_from_slice(bytes.as_slice());
        } else {
            self.source.read_exact(
                frame.location.pack,
                frame.location.offset,
                &mut header[..count],
                control,
                &self.budget,
            )?;
        }
        Ok(gix_pack::data::Entry::from_bytes(
            &header[..count],
            frame.location.offset,
            self.identity.object_hash,
        )?)
    }

    fn delta_sizes(
        &self,
        frame: Frame,
        entry: &gix_pack::data::Entry,
        control: &Control,
    ) -> Result<(u64, u64)> {
        let _workspace = self.runtime.inflate_workspace(control)?;
        let mut decoder = gix_zlib::Decompress::default();
        let mut output = [0; 32];
        let mut input = [0; 32 * 1024];
        let (mut offset, mut have, mut consumed, mut written) = (entry.data_offset, 0, 0, 0);
        loop {
            control.check()?;
            if consumed == have && offset < frame.end {
                have = usize::try_from((frame.end - offset).min(input.len() as u64))?;
                if self.proofs.borrow()[frame.location.pack].is_some() {
                    let bytes = self.authenticated_bytes(
                        Frame {
                            location: PackLocation {
                                pack: frame.location.pack,
                                offset,
                            },
                            end: offset + have as u64,
                            ..frame
                        },
                        control,
                    )?;
                    input[..have].copy_from_slice(bytes.as_slice());
                } else {
                    self.source.read_exact(
                        frame.location.pack,
                        offset,
                        &mut input[..have],
                        control,
                        &self.budget,
                    )?;
                }
                offset += have as u64;
                consumed = 0;
            }
            let before_in = decoder.total_in();
            let before_out = decoder.total_out();
            let status = decoder.decompress(&input[consumed..have], &mut output[written..])?;
            let read = usize::try_from(decoder.total_in() - before_in)?;
            let produced = usize::try_from(decoder.total_out() - before_out)?;
            consumed += read;
            written += produced;
            if written as u64 > entry.decompressed_size {
                return Err(invalid(
                    "delta prefix exceeds the physical instruction size",
                ));
            }
            if let Ok((base, prefix)) =
                gix_pack::data::delta::decode_header_size(&output[..written])
                && let Ok((result, _)) =
                    gix_pack::data::delta::decode_header_size(&output[prefix..written])
            {
                return Ok((base, result));
            }
            if written == output.len()
                || status == gix_zlib::Status::StreamEnd
                || (read == 0 && produced == 0)
            {
                return Err(invalid("invalid range-backed delta size prefix"));
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare(
        &self,
        location: PackLocation,
        control: &Control,
        limits: ReadLimits,
        active: &mut [Option<PackLocation>; 65],
        depth: usize,
        usage: PlanUse<'_>,
        prepared: &mut [Option<PreparedEntry>],
    ) -> Result<DecodePlan> {
        control.check()?;
        // No physical read here. Invalidate the referring frames as their
        // source_read scopes unwind, not a destination we never visited.
        if active[..depth].contains(&Some(location)) {
            return Err(invalid("range-backed delta depth or cycle limit exceeded"));
        }
        if depth > limits.max_delta_depth {
            return Err(Box::new(DecodeLimit(
                "range-backed delta depth or cycle limit exceeded",
            )));
        }
        self.source_read(location.pack, control, || {
            self.prepare_source(location, control, limits, active, depth, usage, prepared)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_source(
        &self,
        location: PackLocation,
        control: &Control,
        limits: ReadLimits,
        active: &mut [Option<PackLocation>; 65],
        depth: usize,
        usage: PlanUse<'_>,
        prepared: &mut [Option<PreparedEntry>],
    ) -> Result<DecodePlan> {
        active[depth] = Some(location);
        if matches!(usage, PlanUse::AuthenticatedCopy | PlanUse::Retained(_)) {
            self.authenticate_pack(location.pack, control)?;
        }
        let frame = self.frame(location, control)?;
        // A verified base carries its physical plan. Leave its bytes evictable
        // while inflating descendants; mandatory work has priority over reuse.
        if depth != 0 && matches!(usage, PlanUse::Decode) {
            let key = Key {
                pack: u32::try_from(location.pack)?,
                offset: location.offset,
            };
            if let Some(plan) = self.runtime.cached_plan(key, frame.id) {
                control.check()?;
                // This is never the root. The referring frame validates all
                // cumulative limits and owns a potentially corrupt REF.
                active[depth] = None;
                if let Some(slot) = prepared.get_mut(depth) {
                    *slot = Some(PreparedEntry {
                        frame,
                        source: PreparedSource::Verified,
                        plan,
                    });
                }
                return Ok(plan);
            }
        }
        let entry = self.entry(frame, control)?;
        let size = usize::try_from(entry.decompressed_size)?;
        if entry.header.is_base() && size > limits.max_object_bytes {
            return Err(Box::new(super::ObjectSizeLimit {
                size: entry.decompressed_size,
                limit: limits.max_object_bytes,
            }));
        }
        if size > limits.max_decode_bytes {
            return Err(Box::new(DecodeLimit(
                "range-backed instruction byte budget exceeded",
            )));
        }
        let plan = if let Some(kind) = entry.header.as_kind() {
            DecodePlan {
                header: gix_object::Header {
                    kind,
                    size: entry.decompressed_size,
                },
                max_object: size,
                expanded: size,
                depth: 0,
                instructions: 0,
                workspace: size,
            }
        } else {
            let (base_size, result_size) = self.delta_sizes(frame, &entry, control)?;
            let result_size = usize::try_from(result_size)?;
            if base_size > limits.max_object_bytes as u64 || result_size > limits.max_object_bytes {
                return Err(Box::new(super::ObjectSizeLimit {
                    size: base_size.max(result_size as u64),
                    limit: limits.max_object_bytes,
                }));
            }
            let base = self.base(location, &entry, control, usage)?;
            let base = self.prepare(base, control, limits, active, depth + 1, usage, prepared)?;
            if base.header.size != base_size {
                return Err(invalid("range-backed delta base size mismatch"));
            }
            let max_object = base.max_object.max(result_size);
            let instructions = base
                .instructions
                .checked_add(size)
                .ok_or_else(|| invalid("range-backed delta instruction size overflow"))?;
            DecodePlan {
                header: gix_object::Header {
                    kind: base.header.kind,
                    size: result_size as u64,
                },
                max_object,
                expanded: base
                    .expanded
                    .checked_add(size)
                    .and_then(|n| n.checked_add(result_size))
                    .ok_or_else(|| invalid("range-backed expanded-byte count overflow"))?,
                depth: base.depth + 1,
                instructions,
                workspace: max_object
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(instructions))
                    .ok_or_else(|| invalid("range-backed delta workspace overflow"))?,
            }
        };
        active[depth] = None;
        match usage {
            PlanUse::Decode | PlanUse::ComparePhysical | PlanUse::Retained(_) => {
                plan.validate(limits)?
            }
            PlanUse::TransferHeader | PlanUse::AuthenticatedCopy => {
                plan.validate_transfer(limits)?
            }
        }
        control.check()?;
        if let Some(slot) = prepared.get_mut(depth) {
            *slot = Some(PreparedEntry {
                frame,
                source: PreparedSource::Packed(entry),
                plan,
            });
        }
        Ok(plan)
    }

    fn base(
        &self,
        location: PackLocation,
        entry: &gix_pack::data::Entry,
        control: &Control,
        usage: PlanUse<'_>,
    ) -> Result<PackLocation> {
        match entry.header {
            gix_pack::data::entry::Header::OfsDelta { base_distance } => {
                let offset = entry
                    .checked_base_pack_offset(base_distance)
                    .filter(|offset| *offset < location.offset)
                    .ok_or_else(|| invalid("range-backed OFS base is not earlier in the pack"))?;
                let base = PackLocation {
                    pack: location.pack,
                    offset,
                };
                Ok(base)
            }
            gix_pack::data::entry::Header::RefDelta { base_id } => match usage {
                PlanUse::Retained(packs) => {
                    self.locate_in(&base_id, control, packs.iter().copied())?
                }
                _ => self.locate(&base_id, control)?,
            }
            .ok_or_else(|| invalid("range-backed REF base is missing")),
            _ => Err(invalid("base requested for a non-delta object")),
        }
    }

    fn inflate(
        &self,
        frame: Frame,
        entry: &gix_pack::data::Entry,
        control: &Control,
        limits: ReadLimits,
        fingerprint: bool,
    ) -> Result<(CapacityBuffer, Option<[u8; 32]>)> {
        let size = usize::try_from(entry.decompressed_size)?;
        if size > limits.max_decode_bytes {
            return Err(Box::new(DecodeLimit(
                "range-backed inflate byte limit exceeded",
            )));
        }
        let length = usize::try_from(frame.end - frame.location.offset)?;
        let max_compressed = limits
            .max_decode_bytes
            .checked_add(limits.max_decode_bytes / 1000)
            .and_then(|n| n.checked_add(65536))
            .ok_or_else(|| invalid("range-backed compressed-size limit overflow"))?;
        if length > max_compressed {
            return Err(Box::new(DecodeLimit(
                "range-backed physical entry byte limit exceeded",
            )));
        }
        let mut input = self.runtime.required_buffer(length, control)?;
        input.resize_controlled(length, 0, control)?;
        self.source.read_exact(
            frame.location.pack,
            frame.location.offset,
            input.as_mut_slice(),
            control,
            &self.budget,
        )?;
        // The complete index has a catalog SHA-256 and its native checksum. The
        // CRC protects a range before inflation; the reconstructed object hash
        // is still mandatory, including when an index has no CRC (version 1).
        let expected = {
            let indexes = self.indexes.borrow();
            let index = indexes[frame.location.pack]
                .as_ref()
                .expect("index was acquired");
            index
                .file
                .lookup(frame.id)
                .and_then(|position| index.file.crc32_at_index(position))
        };
        if let Some(expected) = expected {
            let mut crc = crc32fast::Hasher::new();
            for chunk in input.as_slice().chunks(32 * 1024) {
                control.check()?;
                crc.update(chunk);
            }
            if crc.finalize() != expected {
                return Err(invalid("range-backed entry CRC mismatch"));
            }
        }
        let encoded = if fingerprint {
            let started = Instant::now();
            let mut hashed = 0;
            let result = (|| -> Result<_> {
                let mut hash = Sha256::new();
                for chunk in input.as_slice().chunks(32 * 1024) {
                    control.check()?;
                    hash.update(chunk);
                    hashed += chunk.len() as u64;
                }
                Ok(hash.finalize().into())
            })();
            self.update_verification(|s| {
                s.sha256_bytes = s.sha256_bytes.saturating_add(hashed);
                s.sha256_time = s.sha256_time.saturating_add(started.elapsed());
            });
            Some(result?)
        } else {
            None
        };
        let actual = gix_pack::data::Entry::from_bytes(
            input.as_slice(),
            frame.location.offset,
            self.identity.object_hash,
        )?;
        if &actual != entry {
            return Err(invalid("immutable range-backed entry header changed"));
        }
        let mut output = self.runtime.required_buffer(size, control)?;
        output.resize_controlled(size, 0, control)?;
        let _workspace = self.runtime.inflate_workspace(control)?;
        let header = usize::try_from(entry.data_offset - frame.location.offset)?;
        let (status, consumed, produced) = gix_zlib::Decompress::default().once_controlled(
            &input.as_slice()[header..],
            output.as_mut_slice(),
            &|| check(control),
        )?;
        if status != gix_zlib::Status::StreamEnd || produced != size || consumed != length - header
        {
            return Err(invalid("range-backed physical entry framing mismatch"));
        }
        control.check()?;
        Ok((output, encoded))
    }

    fn decode_at(
        &self,
        control: &Control,
        limits: ReadLimits,
        prepared: &mut [Option<PreparedEntry>],
        depth: usize,
        pin_result: bool,
    ) -> Result<(VerifiedObject, DecodePlan, bool)> {
        control.check()?;
        let step = prepared
            .get_mut(depth)
            .and_then(Option::take)
            .ok_or_else(|| invalid("missing prepared range-backed delta entry"))?;
        self.source_read(step.frame.location.pack, control, || {
            self.decode_source(step, control, limits, prepared, depth, pin_result)
        })
    }

    fn decode_source(
        &self,
        step: PreparedEntry,
        control: &Control,
        limits: ReadLimits,
        prepared: &mut [Option<PreparedEntry>],
        depth: usize,
        pin_result: bool,
    ) -> Result<(VerifiedObject, DecodePlan, bool)> {
        let PreparedEntry {
            frame,
            source,
            plan: expected,
        } = step;
        let location = frame.location;
        let key = Key {
            pack: u32::try_from(location.pack)?,
            offset: location.offset,
        };
        if let Some(pin) = self.runtime.pin(key, frame.id, &|| check(control))? {
            let plan = pin.plan();
            plan.validate(limits)?;
            Self::check_prepared_plan(expected, plan)?;
            control.check()?;
            let recorded = self
                .journal_probe(location, plan.header.kind)
                .and_then(|(_, record)| record);
            if let Some(record) = recorded {
                if record.frame != frame {
                    return Err(invalid("immutable range-backed verification frame changed"));
                }
                Self::check_prepared_plan(record.plan, plan)?;
            }
            if depth != 0 && plan.header.kind == gix_object::Kind::Blob {
                pin.note_base_reuse();
            }
            return Ok((VerifiedObject::from_cached(pin), plan, recorded.is_some()));
        }
        // Prepared plans resolve the inherited kind for every delta frame.
        // The reconstructed plan must match before a proof can be published.
        let entry = match source {
            PreparedSource::Packed(entry) => entry,
            PreparedSource::Verified => {
                // The optional entry was evicted. Re-prepare only the missing
                // suffix with the original depth and physical frame identity.
                let plan = self.prepare(
                    location,
                    control,
                    limits,
                    &mut [None; 65],
                    depth,
                    PlanUse::ComparePhysical,
                    prepared,
                )?;
                Self::check_prepared_plan(expected, plan)?;
                match prepared[depth].take() {
                    Some(PreparedEntry {
                        frame: actual,
                        source: PreparedSource::Packed(entry),
                        ..
                    }) if actual == frame => entry,
                    _ => return Err(invalid("immutable range-backed verification frame changed")),
                }
            }
        };
        let probe = self.journal_probe(location, expected.header.kind);
        let base_step = prepared.get(depth + 1).and_then(Option::as_ref);
        let base_frame = base_step.map(|step| step.frame);
        let (bytes, encoded) = self.inflate(frame, &entry, control, limits, probe.is_some())?;
        let mut exact_base = true;
        let (object, plan) = if let Some(kind) = entry.header.as_kind() {
            let size = bytes.as_slice().len();
            (
                Object { kind, data: bytes },
                DecodePlan {
                    header: gix_object::Header {
                        kind,
                        size: size as u64,
                    },
                    max_object: size,
                    expanded: size,
                    depth: 0,
                    instructions: 0,
                    workspace: size,
                },
            )
        } else {
            let (base_size, prefix) = gix_pack::data::delta::decode_header_size(bytes.as_slice())?;
            let (result_size, _) =
                gix_pack::data::delta::decode_header_size(&bytes.as_slice()[prefix..])?;
            // Preflight charged the size prefix, not an arbitrary later payload.
            // Reject a changed prefix before opening the base or allocating output.
            if result_size != expected.header.size
                || base_step.is_none_or(|step| step.plan.header.size != base_size)
            {
                return Err(invalid("immutable range-backed delta sizes changed"));
            }
            let size = usize::try_from(result_size)?;
            // The prepared child location came from the same physical header
            // that `inflate` just rechecked. Keep a cached base pinned rather
            // than allocating and copying its verified bytes into a second buffer.
            let (base, base_plan, proved) =
                self.decode_at(control, limits, prepared, depth + 1, true)?;
            exact_base = proved;
            let kind = base.header().kind;
            let mut data = self.runtime.required_buffer(size, control)?;
            gix_pack::data::delta::reconstruct_into_controlled(
                base.as_slice(),
                size,
                bytes.as_slice(),
                &|| check(control),
                |chunk| {
                    data.extend_from_slice(chunk)
                        .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))
                },
            )?;
            let max_object = base_plan.max_object.max(size);
            let instructions = base_plan
                .instructions
                .checked_add(bytes.as_slice().len())
                .ok_or_else(|| invalid("range-backed delta instruction size overflow"))?;
            let plan = DecodePlan {
                header: gix_object::Header {
                    kind,
                    size: result_size,
                },
                max_object,
                expanded: base_plan
                    .expanded
                    .checked_add(bytes.as_slice().len())
                    .and_then(|n| n.checked_add(size))
                    .ok_or_else(|| invalid("range-backed expanded-byte count overflow"))?,
                depth: base_plan.depth + 1,
                instructions,
                workspace: max_object
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(instructions))
                    .ok_or_else(|| invalid("range-backed delta workspace overflow"))?,
            };
            (Object { kind, data }, plan)
        };
        plan.validate(limits)?;
        Self::check_prepared_plan(expected, plan)?;
        let recorded = self.verify_decoded(
            frame, base_frame, plan, &object, probe, encoded, exact_base, control,
        )?;
        self.runtime.note_decode();
        let compressed = usize::try_from(frame.end - entry.data_offset)?;
        let object = if self.stream_requested_blobs
            && depth == 0
            && object.kind == gix_object::Kind::Blob
        {
            VerifiedObject::from_pack_verified(&frame.id, object.kind, object.data, plan)
        } else if pin_result {
            self.runtime
                .transfer_verified(key, frame.id, plan, compressed, object.data, &|| {
                    check(control)
                })?
        } else {
            self.runtime
                .returned_verified(key, frame.id, plan, compressed, object.data, &|| {
                    check(control)
                })?
        };
        self.runtime.remember(key, frame.id, plan, control)?;
        control.check()?;
        Ok((object, plan, recorded))
    }

    #[allow(clippy::too_many_arguments)]
    fn verify_decoded(
        &self,
        frame: Frame,
        base: Option<Frame>,
        plan: DecodePlan,
        object: &Object,
        probe: Option<(usize, Option<VerificationRecord>)>,
        encoded: Option<[u8; 32]>,
        exact_base: bool,
        control: &Control,
    ) -> Result<bool> {
        control.check()?;
        let previous = probe.and_then(|(_, record)| record);
        let bytes = object.data.as_slice();
        if let Some(record) = previous
            && record.frame == frame
            && record.base == base
            && exact_base
            && encoded == Some(record.encoded)
            && Self::check_prepared_plan(record.plan, plan).is_ok()
        {
            let header = gix_object::encode::loose_header(object.kind, bytes.len() as u64);
            self.update_verification(|s| {
                s.journal_hits = s.journal_hits.saturating_add(1);
                s.avoided_sha1_bytes = s
                    .avoided_sha1_bytes
                    .saturating_add((header.len() + bytes.len()) as u64);
            });
            return Ok(true);
        }
        if previous.is_some() {
            self.update_verification(|s| {
                s.journal_mismatches = s.journal_mismatches.saturating_add(1)
            });
        }
        if self.verification.is_some() && frame.id.kind() == gix_hash::Kind::Sha1 {
            let started = Instant::now();
            let mut hashed = 0u64;
            let result = super::verify_hash_observed(
                &frame.id,
                object.kind,
                bytes,
                &|| check(control),
                |len| hashed += len as u64,
            );
            self.update_verification(|s| {
                if hashed != 0 {
                    s.sha1_calls = s.sha1_calls.saturating_add(1);
                    s.sha1_bytes = s.sha1_bytes.saturating_add(hashed);
                }
                s.sha1_time = s.sha1_time.saturating_add(started.elapsed());
            });
            result?;
        } else {
            super::verify_hash_with(&frame.id, object.kind, bytes, &|| check(control))?;
        }
        if previous.is_some() {
            // Preserve the original verifier's collision/OID/stop errors. Even
            // a different encoding of the same OID violates this held source.
            return Err(invalid(
                "immutable range-backed verification inputs changed",
            ));
        }
        if exact_base
            && let Some(encoded) = encoded
            && let Some(journal) = self.journal.borrow_mut().as_mut()
            && let Some((slot, None)) = journal.probe(frame.location)
        {
            journal.slots[slot] = Some(VerificationRecord {
                frame,
                base,
                plan,
                encoded,
            });
            let header = gix_object::encode::loose_header(object.kind, bytes.len() as u64);
            self.update_verification(|s| {
                s.journal_records = s.journal_records.saturating_add(1);
                s.recorded_sha1_bytes = s
                    .recorded_sha1_bytes
                    .saturating_add((header.len() + bytes.len()) as u64);
            });
            return Ok(true);
        }
        if frame.id.kind() == gix_hash::Kind::Sha1 {
            self.update_verification(|s| {
                s.unrecorded_sha1_calls = s.unrecorded_sha1_calls.saturating_add(1)
            });
        }
        Ok(false)
    }

    fn check_prepared_plan(expected: DecodePlan, actual: DecodePlan) -> Result<()> {
        if expected.header.kind != actual.header.kind
            || expected.header.size != actual.header.size
            || expected.max_object != actual.max_object
            || expected.expanded != actual.expanded
            || expected.depth != actual.depth
            || expected.instructions != actual.instructions
            || expected.workspace != actual.workspace
        {
            return Err(invalid("immutable range-backed decode plan changed"));
        }
        Ok(())
    }

    pub fn cache_stats(&self, control: &Control) -> Result<DecoderCacheStats> {
        self.runtime.stats(control)
    }

    /// Enumerate every catalog index entry, including unreachable objects. The
    /// callback owns deduplication/admission if it retains IDs. No index borrow
    /// spans the callback, so it can resolve objects through this same provider.
    pub fn for_each_object(
        &self,
        control: &Control,
        visit: impl FnMut(ObjectId) -> Result<()>,
    ) -> Result<()> {
        self.for_each_object_in(control, |_| true, visit)
    }

    pub(crate) fn for_each_object_in(
        &self,
        control: &Control,
        include: impl Fn(usize) -> bool,
        mut visit: impl FnMut(ObjectId) -> Result<()>,
    ) -> Result<()> {
        for pack in 0..self.source.pack_count() {
            control.check()?;
            if !include(pack) {
                continue;
            }
            self.index(pack, control)?;
            let count = self.indexes.borrow()[pack]
                .as_ref()
                .expect("index was acquired")
                .file
                .num_objects();
            for position in 0..count {
                control.check()?;
                let id = self.indexes.borrow()[pack]
                    .as_ref()
                    .expect("index was acquired")
                    .file
                    .oid_at_index(position)
                    .to_owned();
                visit(id)?;
            }
        }
        control.check()?;
        Ok(())
    }
}

impl<S: PackSource> crate::SnapshotSession<RangePackSet<S>> {
    /// Retain only independently proven packs. Do not copy their OIDs into a
    /// replacement: its hash may sort on either side of a retained pack,
    /// changing which physical base a REF delta resolves to.
    pub(crate) fn retained_copy(
        &self,
        id: &oid,
        retained: &BTreeSet<usize>,
        checked: &mut Set<usize>,
    ) -> Result<bool> {
        if retained.is_empty() {
            return Ok(false);
        }
        let Some(location) =
            self.provider
                .locate_in(id, &self.control, retained.iter().copied())?
        else {
            return Ok(false);
        };
        self.provider
            .authenticate_pack(location.pack, &self.control)?;
        // If dropping a duplicate changes the selected representation, an
        // authenticated transfer-only chain cannot replace a readable object.
        if let Some(previous) = self
            .provider
            .locate_in(id, &self.control, 0..location.pack)?
        {
            let mut root = [None];
            let next = self.provider.prepare(
                location,
                &self.control,
                self.limits,
                &mut [None; 65],
                0,
                PlanUse::ComparePhysical,
                &mut root,
            )?;
            // A rewritten pack uses REF throughout: even a descendant in
            // this same pack may rely on the cheaper, soon-to-be-removed
            // winner. OFS descendants can rely on it during export if their
            // physical base is a later retained copy.
            let ref_delta = matches!(
                root[0].as_ref().map(|p| &p.source),
                Some(PreparedSource::Packed(entry)) if matches!(entry.header, gix_pack::data::entry::Header::RefDelta { .. })
            );
            if ref_delta
                || (retained.len() > 1
                    && self
                        .provider
                        .locate_in(
                            id,
                            &self.control,
                            retained.range(location.pack + 1..).copied(),
                        )?
                        .is_some())
            {
                let old = self.provider.prepare(
                    previous,
                    &self.control,
                    self.limits,
                    &mut [None; 65],
                    0,
                    PlanUse::AuthenticatedCopy,
                    &mut [],
                )?;
                if next.header != old.header {
                    return Err(invalid("retained duplicate has an incompatible header"));
                }
                if !next.can_replace(old) {
                    // Losing a cheap full copy is safe if all physical chains
                    // that can depend on it still fit after the swap. Each
                    // independent pack with such a child contains the base.
                    for &pack in retained.range(location.pack..) {
                        if checked.contains(&pack)
                            || (pack != location.pack
                                && self
                                    .provider
                                    .locate_in(id, &self.control, [pack])?
                                    .is_none())
                        {
                            continue;
                        }
                        self.check_retained_chains(pack, retained)?;
                        checked.insert(pack, &self.control)?;
                    }
                }
            }
        }
        Ok(true)
    }

    // Visit offsets in physical order and reuse verified blocks. Check plans,
    // not object bodies. The output will be disjoint from every retained OID,
    // so only surviving packs can supply REF bases, in their original order.
    fn check_retained_chains(&self, pack: usize, retained: &BTreeSet<usize>) -> Result<()> {
        let index = self.provider.indexes.borrow()[pack]
            .as_ref()
            .expect("retained copy was located")
            .clone();
        let mut active = [None; 65];
        for &Physical { offset, .. } in &index.offsets {
            self.provider.prepare(
                PackLocation { pack, offset },
                &self.control,
                self.limits,
                &mut active,
                0,
                PlanUse::Retained(retained),
                &mut [],
            )?;
        }
        Ok(())
    }

    /// Search only the supplied held ordinals. A duplicate in an unrelated
    /// pack must not hide a proven copy or inherit its proof.
    pub fn in_authenticated_packs(
        &self,
        id: &oid,
        packs: impl IntoIterator<Item = usize>,
    ) -> Result<bool> {
        let Some(location) = self.provider.locate_in(id, &self.control, packs)? else {
            return Ok(false);
        };
        self.provider
            .authenticate_pack(location.pack, &self.control)?;
        self.control.check()?;
        Ok(true)
    }

    /// Check membership in a selected catalog pack after authenticating both
    /// the index lookup and the complete immutable pack. The selection must
    /// come from the held catalog; this alone says nothing about graph closure.
    pub fn in_authenticated_pack(
        &self,
        id: &oid,
        eligible: impl FnOnce(usize) -> bool,
    ) -> Result<bool> {
        let Some(location) = self.pack_location(id)? else {
            return Ok(false);
        };
        if !eligible(location.pack) {
            return Ok(false);
        }
        self.provider
            .authenticate_pack(location.pack, &self.control)?;
        self.control.check()?;
        Ok(true)
    }
}

impl<S: PackSource> VerifiedObjectProvider for RangePackSet<S> {
    fn identity(&self) -> &SnapshotIdentity {
        &self.identity
    }
    fn transfer_header(&self, id: &oid, control: &Control) -> Result<Option<gix_object::Header>> {
        self.transfer_header_with_limits(id, control, self.limits)
    }
    fn transfer_header_with_limits(
        &self,
        id: &oid,
        control: &Control,
        limits: ReadLimits,
    ) -> Result<Option<gix_object::Header>> {
        // Never install a transfer-only plan as a pending decode or memo.
        drop(self.pending_read.take());
        let Some(location) = self.locate(id, control)? else {
            return Ok(None);
        };
        let plan = self.prepare(
            location,
            control,
            self.limits,
            &mut [None; 65],
            0,
            PlanUse::TransferHeader,
            &mut [],
        )?;
        plan.validate_transfer(limits)?;
        Ok(Some(plan.header))
    }
    fn header(&self, id: &oid, control: &Control) -> Result<Option<gix_object::Header>> {
        let pending = self.pending_read.take();
        let Some(location) = self.locate(id, control)? else {
            return Ok(None);
        };
        let key = Key {
            pack: u32::try_from(location.pack)?,
            offset: location.offset,
        };
        if let Some(plan) = self.runtime.memo(key, id.to_owned(), control)? {
            plan.validate(self.limits)?;
            return Ok(Some(plan.header));
        }
        if let Some(pending) = pending.filter(|pending| pending.matches(id, location, control)) {
            let header = pending.entries[0]
                .as_ref()
                .expect("prepared root")
                .plan
                .header;
            control.check()?;
            *self.pending_read.borrow_mut() = Some(pending);
            return Ok(Some(header));
        }
        if !self.prepare_next_read {
            return self
                .prepare(
                    location,
                    control,
                    self.limits,
                    &mut [None; 65],
                    0,
                    PlanUse::Decode,
                    &mut [],
                )
                .map(|plan| Some(plan.header));
        }
        let mut prepared = [const { None }; 65];
        let plan = self.prepare(
            location,
            control,
            self.limits,
            &mut [None; 65],
            0,
            PlanUse::Decode,
            &mut prepared,
        )?;
        let len = prepared.partition_point(Option::is_some);
        self.retain_prepared(prepared.into_iter(), len, control)?;
        Ok(Some(plan.header))
    }
    fn object(
        &self,
        id: &oid,
        control: &Control,
        budget: &CapacityBudget,
        limits: ReadLimits,
    ) -> Result<Option<Object>> {
        self.read_verified(id, control, budget, limits, false)?
            .map(|object| object.into_object(control, budget))
            .transpose()
    }
    fn verified_object(
        &self,
        id: &oid,
        control: &Control,
        budget: &CapacityBudget,
        limits: ReadLimits,
    ) -> Result<Option<VerifiedObject>> {
        self.read_verified(id, control, budget, limits, true)
    }
    fn pack_location(&self, id: &oid, control: &Control) -> Result<Option<PackLocation>> {
        self.locate(id, control)
    }
    fn packed_object(&self, id: &oid, control: &Control) -> Result<Option<PackedObject>> {
        self.packed_object(id, control)
    }
    fn packed_object_for_output(
        &self,
        id: &oid,
        control: &Control,
        output: &crate::selection::ObjectSelection,
    ) -> Result<Option<PackedObject>> {
        self.packed_with_bases(id, control, Some(output))
    }
}

impl<S: PackSource> RangePackSet<S> {
    fn read_verified(
        &self,
        id: &oid,
        control: &Control,
        budget: &CapacityBudget,
        limits: ReadLimits,
        pin_result: bool,
    ) -> Result<Option<VerifiedObject>> {
        let pending = self.pending_read.take();
        control.check()?;
        if self.journal.borrow().as_ref().is_some_and(|j| {
            j.control.deadline() != control.deadline()
                || !std::ptr::eq(j.control.cancellation_flag(), control.cancellation_flag())
        }) {
            // A foreign control may continue via the original verifier, but
            // its cache writes cannot later satisfy this request's proofs.
            drop(self.journal.take());
        }
        limits.validate()?;
        if !budget.shares_with(&self.budget)
            || limits.max_decode_bytes > self.limits.max_decode_bytes
        {
            return Err(invalid(
                "range-backed provider budget/limit identity mismatch",
            ));
        }
        let Some(location) = self.locate(id, control)? else {
            return Ok(None);
        };
        let key = Key {
            pack: u32::try_from(location.pack)?,
            offset: location.offset,
        };
        if let Some(pin) = self.runtime.pin(key, id.to_owned(), &|| check(control))? {
            pin.plan().validate(limits)?;
            return Ok(Some(VerifiedObject::from_cached(pin)));
        }
        let mut prepared = [const { None }; 65];
        if let Some(mut pending) = pending.filter(|pending| pending.matches(id, location, control))
        {
            // Check every frame's original physical plan, not just the returned
            // size. The chain comes from this provider's authenticated indexes,
            // with the original OFS and first-match REF base resolutions.
            for (dst, step) in prepared.iter_mut().zip(pending.entries.drain(..)) {
                control.check()?;
                step.as_ref()
                    .expect("prepared chain")
                    .plan
                    .validate(limits)?;
                *dst = step;
            }
            // Drop the optional heap owner before admitting required decode buffers.
        } else {
            self.prepare(
                location,
                control,
                limits,
                &mut [None; 65],
                0,
                PlanUse::Decode,
                &mut prepared,
            )?;
        }
        let (object, _, _) = self.decode_at(control, limits, &mut prepared, 0, pin_result)?;
        Ok(Some(object))
    }
}

fn check(control: &Control) -> gix_error::Result {
    control
        .check()
        .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))
}
