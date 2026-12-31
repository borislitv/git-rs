//! Authorized catalog/source ownership and bounded immutable object-store ranges.
//! Serving owns Rust buffers; no bare repository, local index path or tmpfs is
//! part of this adapter's contract.

use crate::{
    Result, blob::Store, cache::Cache, capacity_limits::Limits, invalid, metadata, process,
};
use git_rs_core::{
    CapacityBudget, CapacityBuffer, CapacityReservation, Control, ReadLimits, SnapshotIdentity,
    pack::{
        DecoderOptions,
        ranges::{
            IndexedSource, PackSource, RangePackSet, SharedCatalog, SharedIndex, SharedRange,
        },
    },
};
use std::{cell::Cell, sync::Arc};

pub(crate) const MAX_PACKS: usize = 4096;
pub(crate) const SOURCE_METADATA_BYTES: usize = 128 * 1024 * 1024;
const BLOCK_BYTES: u64 = 4 * 1024 * 1024;

// A SHA-1 index needs at least 24 bytes per physical entry (v1: offset
// and OID; v2 adds a CRC). No complete export can have more distinct
// objects than the catalog. Keep the existing floor for smaller snapshots.
// The count is a ceiling, not a reservation: the job still charges every
// live allocation, limits edges/output separately and checks its deadline.
fn export_limits(index_bytes: u64, limits: &Limits) -> ReadLimits {
    ReadLimits {
        max_graph_objects: (index_bytes.min(limits.index_bytes) / 24).max(1_000_000) as usize,
        max_graph_edges: limits.export_edges,
        max_object_bytes: limits.object_bytes,
        max_decode_bytes: limits.decode_bytes,
        ..ReadLimits::default()
    }
}

pub(crate) struct Source {
    pub snapshot: metadata::Snapshot,
    lease: metadata::Barrier,
    principal: String,
    job: Option<Arc<crate::maintenance::queue::Job>>,
    limits: Limits,
    strict_generation: bool,
    pub operation: Arc<process::Operation>,
    _metadata: CapacityReservation,
}

pub(crate) struct WarmSource {
    pub source: Arc<Source>,
    pub principal: String,
    pub path: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(crate) enum Reader<'a> {
    Principal(&'a str),
    Anonymous,
}

impl Source {
    pub(crate) fn export_limits(&self) -> ReadLimits {
        // held_by bounds each index and the pack count before constructing Source.
        export_limits(
            self.snapshot.packs.iter().map(|p| p.idx_size).sum(),
            &self.limits,
        )
    }

    pub(crate) fn export_pack_limits(&self) -> git_rs_core::write_pack::PackWriteLimits {
        git_rs_core::write_pack::PackWriteLimits {
            max_output_bytes: self.limits.export_bytes,
        }
    }

    pub(crate) fn acquire_warm(
        target: metadata::warm::Target<'_>,
        operation: Arc<process::Operation>,
        budget: &CapacityBudget,
    ) -> Result<Option<WarmSource>> {
        let capacity = budget.reservation(SOURCE_METADATA_BYTES)?;
        let Some(target) = metadata::warm::acquire(target)? else {
            return Ok(None);
        };
        // The read-only IAM policy is the outer boundary. Also reject a catalog
        // that would make this process read an object from another repository.
        let prefix = format!("repos/{}/operations/", target.snapshot.id);
        if target
            .snapshot
            .packs
            .iter()
            .any(|pack| !pack.pack_key.starts_with(&prefix) || !pack.idx_key.starts_with(&prefix))
        {
            return Err(invalid("warm source pack is outside the repository"));
        }
        let source = Self::held_by(
            target.snapshot,
            target.lease,
            &target.principal,
            true,
            operation,
            capacity,
            None,
            *crate::capacity_limits::get(),
        )?;
        source.check()?;
        Ok(Some(WarmSource {
            source,
            principal: target.principal,
            path: target.path,
        }))
    }

    pub fn acquire(
        slug: &str,
        principal: &str,
        write: bool,
        operation: Arc<process::Operation>,
        budget: &CapacityBudget,
    ) -> Result<Arc<Self>> {
        crate::metrics::measure(
            crate::metrics::Metric::Phase(crate::metrics::Phase::Snapshot),
            || {
                let metadata = budget.reservation(SOURCE_METADATA_BYTES)?;
                let (snapshot, lease) = metadata::leased_snapshot(slug, principal, write)?;
                let limits = if write {
                    Limits::default()
                } else {
                    *crate::capacity_limits::get()
                };
                Self::held_by(
                    snapshot, lease, principal, !write, operation, metadata, None, limits,
                )
            },
        )
    }

    /// Export an immutable held snapshot even while ordinary pushes advance refs.
    /// Current permission, storage epoch and live reader lease remain mandatory.
    pub fn acquire_snapshot(
        slug: &str,
        reader: Reader<'_>,
        operation: Arc<process::Operation>,
        budget: &CapacityBudget,
    ) -> Result<Arc<Self>> {
        Self::acquire_snapshot_with_limits(slug, reader, operation, budget, Limits::default())
    }

    pub(crate) fn acquire_snapshot_with_limits(
        slug: &str,
        reader: Reader<'_>,
        operation: Arc<process::Operation>,
        budget: &CapacityBudget,
        limits: Limits,
    ) -> Result<Arc<Self>> {
        crate::metrics::measure(
            crate::metrics::Metric::Phase(crate::metrics::Phase::Snapshot),
            || {
                let metadata = budget.reservation(SOURCE_METADATA_BYTES)?;
                let (principal, (snapshot, lease)) = match reader {
                    Reader::Principal(id) => (id, metadata::leased_snapshot(slug, id, false)?),
                    Reader::Anonymous => (
                        crate::access::ANONYMOUS,
                        metadata::anonymous_snapshot(slug)?,
                    ),
                };
                Self::held_by(
                    snapshot, lease, principal, false, operation, metadata, None, limits,
                )
            },
        )
    }

    /// Receive reads existing indexes under the configured catalog bounds.
    /// Its incoming pack, graph validation and job budget stay independent.
    pub(crate) fn held_for_receive(
        snapshot: metadata::Snapshot,
        lease: metadata::Barrier,
        principal: &str,
        operation: Arc<process::Operation>,
        metadata: CapacityReservation,
    ) -> Result<Arc<Self>> {
        Self::held_by(
            snapshot,
            lease,
            principal,
            false,
            operation,
            metadata,
            None,
            crate::capacity_limits::catalog(),
        )
    }

    pub(crate) fn held(
        snapshot: metadata::Snapshot,
        lease: metadata::Barrier,
        principal: &str,
        strict_generation: bool,
        operation: Arc<process::Operation>,
        metadata: CapacityReservation,
    ) -> Result<Arc<Self>> {
        Self::held_by(
            snapshot,
            lease,
            principal,
            strict_generation,
            operation,
            metadata,
            None,
            Limits::default(),
        )
    }

    #[allow(clippy::too_many_arguments)] // Immutable limits accompany the exact leased snapshot.
    fn held_by(
        snapshot: metadata::Snapshot,
        lease: metadata::Barrier,
        principal: &str,
        strict_generation: bool,
        operation: Arc<process::Operation>,
        metadata: CapacityReservation,
        job: Option<Arc<crate::maintenance::queue::Job>>,
        limits: Limits,
    ) -> Result<Arc<Self>> {
        // The leased metadata decoder already bounds the complete retained
        // snapshot. Do not impose the former blame-only aggregate-name quota on
        // supported upload/receive/backup catalogs (10,000 refs of 1,024 bytes).
        if snapshot.packs.len() > MAX_PACKS || snapshot.refs.len() > git_rs_core::MAX_REFS {
            return Err(invalid("source catalog working-set bound exceeded"));
        }
        for pack in &snapshot.packs {
            process::check_operation()?;
            crate::protocol::Oid::parse(pack.hash.as_bytes())?;
            if pack.pack_size < 32
                || pack.idx_size > limits.index_bytes
                || pack.pack_digest.len() != 64
                || pack.idx_digest.len() != 64
            {
                return Err(invalid("invalid immutable source catalog entry"));
            }
        }
        operation.check()?;
        Ok(Arc::new(Self {
            snapshot,
            lease,
            principal: principal.to_owned(),
            strict_generation,
            job,
            limits,
            operation,
            _metadata: metadata,
        }))
    }

    pub(crate) fn maintenance(
        job: Arc<crate::maintenance::queue::Job>,
        operation: Arc<process::Operation>,
        budget: &CapacityBudget,
    ) -> Result<Arc<Self>> {
        job.check()?;
        let capacity = budget.reservation(SOURCE_METADATA_BYTES)?;
        let lease = metadata::Barrier::acquire(&job.repo, false)?;
        let snapshot = metadata::held_snapshot(&job.repo, &lease)?;
        job.check()?;
        let source = Self::held_by(
            snapshot,
            lease,
            "",
            true,
            operation,
            capacity,
            Some(job),
            Limits::default(),
        )?;
        source.check()?;
        Ok(source)
    }

    pub fn check(&self) -> Result<()> {
        process::check_operation()?;
        self.operation.check()?;
        // Keep the actual cancellation owner, not an unrelated operation with
        // only a copied timestamp. A tighter caller may still shorten this check.
        let operation = process::Operation::current()
            .filter(|operation| operation.deadline() <= self.operation.deadline())
            .unwrap_or_else(|| self.operation.clone());
        operation.enter(|| {
            if let Some(check) = metadata::warm::check(&self.lease, &self.snapshot) {
                check?;
                self.operation.check()?;
                return process::check_operation();
            }
            if let Some(job) = &self.job { job.check()?; }
            let s = &self.snapshot;
            let lease = self.lease.ordinary_id(&s.id)?;
            let generation = if self.strict_generation {
                format!("AND r.generation={}", s.generation)
            } else { String::new() };
            let permission = if self.job.is_none() { format!(
                " AND EXISTS(SELECT 1 FROM permissions p WHERE p.repo_id=r.id AND p.principal={})", metadata::text(&self.principal))
            } else { String::new() };
            let found = metadata::sql(&format!(
                "SELECT 1 FROM repositories r JOIN repository_leases l ON l.repo_id=r.id \
                 WHERE r.id={}::uuid {generation} AND r.storage_epoch={}{permission} \
                 AND l.id={}::uuid AND l.expires_at > clock_timestamp();",
                metadata::text(&s.id), s.storage_epoch, metadata::text(lease),
            ))?;
            if found.trim() != "1" { return Err(invalid("source authority changed")); }
            self.operation.check()?;
            process::check_operation()
        })
    }

    pub fn lease(&self) -> &metadata::Barrier {
        &self.lease
    }

    pub fn identity(&self) -> SnapshotIdentity {
        let mut generation = self.snapshot.generation.to_be_bytes().to_vec();
        generation.extend_from_slice(&self.snapshot.storage_epoch.to_be_bytes());
        SnapshotIdentity {
            source: self.snapshot.id.as_bytes().to_vec(),
            generation,
            object_hash: gix_hash::Kind::Sha1,
        }
    }
}

// Bytes can be returned before RangePackSet admits the parsed offsets. A
// retry on the same immutable snapshot must not count that ordinal again.
// This catalog bound is separate from the budget for actual live buffers.
struct IndexUsage {
    limit: u64,
    bytes: Cell<u64>,
    seen: [Cell<u64>; MAX_PACKS.div_ceil(64)],
}

impl IndexUsage {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            bytes: Cell::new(0),
            seen: [const { Cell::new(0) }; MAX_PACKS.div_ceil(64)],
        }
    }

    // Called after pack() has checked the ordinal against the held catalog.
    fn next(&self, ordinal: usize, size: u64) -> Result<u64> {
        if self.seen[ordinal / 64].get() & (1 << (ordinal % 64)) != 0 {
            return Ok(self.bytes.get());
        }
        self.bytes
            .get()
            .checked_add(size)
            .filter(|total| *total <= self.limit)
            .ok_or_else(|| invalid("source index working-set byte limit exceeded"))
    }

    fn record(&self, ordinal: usize, total: u64) {
        let word = &self.seen[ordinal / 64];
        word.set(word.get() | (1 << (ordinal % 64)));
        self.bytes.set(total);
    }
}

pub(crate) struct RangeStore {
    store: Store,
    cache: Arc<Cache>,
    dense_catalog: bool,
    dense_hits: crate::cache::DenseHits,
    indexes: IndexUsage,
    // Source holds outlive the provider's loaded indexes and decoded values.
    source: Arc<Source>,
}

impl RangeStore {
    pub(crate) fn new(source: Arc<Source>, store: Store, cache: Arc<Cache>) -> Self {
        // The catalog and cache capacity are immutable for this reader. Do
        // not scan every pack again for each entry or delta header.
        let packs = &source.snapshot.packs;
        let dense_catalog = cache.fits_catalog(packs.iter().map(|p| (p.pack_size, p.idx_size)));
        Self {
            store,
            cache,
            dense_catalog,
            dense_hits: Default::default(),
            indexes: IndexUsage::new(source.limits.index_bytes),
            source,
        }
    }

    pub(crate) fn shareable(source: &Source) -> bool {
        source
            .snapshot
            .packs
            .iter()
            .try_fold(0u64, |sum, p| sum.checked_add(p.idx_size))
            .is_some_and(|n| n <= source.limits.index_bytes)
    }

    pub(crate) fn lane(
        source: Arc<Source>,
        store: Store,
        cache: Arc<Cache>,
        shared: &SharedCatalog,
        control: &Control,
    ) -> Result<RangePackSet<Self>> {
        let identity = source.identity();
        source.operation.check()?;
        shared.lane(Self::new(source, store, cache), &identity, control)
    }

    pub fn open(
        source: Arc<Source>,
        store: Store,
        cache: Arc<Cache>,
        budget: CapacityBudget,
        limits: ReadLimits,
        control: &Control,
    ) -> Result<RangePackSet<Self>> {
        Self::open_with_decoder_options(
            source,
            store,
            cache,
            budget,
            limits,
            crate::blame::ResourceProfile::BaselineV1.decoder_options(),
            control,
        )
    }

    #[allow(clippy::too_many_arguments)] // Explicit source, capacity and decoder policy boundary.
    pub(crate) fn open_with_decoder_options(
        source: Arc<Source>,
        store: Store,
        cache: Arc<Cache>,
        budget: CapacityBudget,
        limits: ReadLimits,
        decoder: DecoderOptions,
        control: &Control,
    ) -> Result<RangePackSet<Self>> {
        let identity = source.identity();
        let max_index_objects = source.limits.pack_objects;
        RangePackSet::new_with_index_limit(
            Self::new(source, store, cache),
            identity,
            budget,
            limits,
            max_index_objects,
            decoder,
            control,
        )
    }

    pub(crate) fn held(&self) -> &Arc<Source> {
        &self.source
    }

    /// Keep ordinal accounting and physical decoder identity across bounded,
    /// overlapping holds. No previous authority may stay in a decoder.
    pub(crate) fn handoff(&mut self, next: Arc<Source>) -> Result<()> {
        if self.source.identity() != next.identity()
            || self.source.snapshot.packs != next.snapshot.packs
        {
            return Err(invalid("graph source changed during handoff"));
        }
        self.source.check()?;
        next.check()?;
        self.source = next;
        Ok(())
    }

    pub(crate) fn is_dense(&self) -> bool {
        self.dense_catalog
    }

    pub(crate) fn dense_key(id: &str, pack: &metadata::Pack) -> String {
        format!(
            "{id}:{}:{}:{}:full",
            pack.pack_key, pack.pack_digest, pack.pack_size
        )
    }

    /// One verified, pinned copy per immutable pack for a dense history scan.
    /// A sparse client never opts in. Do not repeatedly fetch a catalog that
    /// cannot fit as a whole; the regular range path handles it instead.
    fn dense(
        &self,
        ordinal: usize,
        pack: &metadata::Pack,
        control: &Control,
    ) -> Result<Option<Arc<crate::cache::CachedBytes>>> {
        if !self.dense_catalog {
            return Ok(None);
        }
        self.dense_hits.get(&self.cache, ordinal, control, || {
            let key = Self::dense_key(&self.source.snapshot.id, pack);
            self.cache
                .get_or_load_controlled(&key, pack.pack_size.try_into()?, control, |output| {
                    self.store
                        .source_into(&pack.pack_key, &pack.pack_digest, output, control)?;
                    crate::metrics::timing_details(format_args!(
                        "warm_dense_pack loaded_bytes={}",
                        pack.pack_size
                    ));
                    Ok(())
                })
        })
    }

    fn index_info(
        &self,
        ordinal: usize,
        control: &Control,
    ) -> Result<(&metadata::Pack, u64, String)> {
        control.check()?;
        self.source.operation.check()?;
        let pack = self.pack(ordinal)?;
        let next = self.indexes.next(ordinal, pack.idx_size)?;
        let key = format!(
            "{}:{}:{}:{}",
            self.source.snapshot.id, pack.idx_key, pack.idx_digest, pack.idx_size
        );
        Ok((pack, next, key))
    }

    fn pack(&self, pack: usize) -> Result<&metadata::Pack> {
        self.source
            .snapshot
            .packs
            .get(pack)
            .ok_or_else(|| invalid("source pack ordinal is out of bounds"))
    }
}

struct DenseSlice {
    parent: Arc<crate::cache::CachedBytes>,
    range: std::ops::Range<usize>,
}
impl AsRef<[u8]> for DenseSlice {
    fn as_ref(&self) -> &[u8] {
        &self.parent[self.range.clone()]
    }
}

impl IndexedSource for RangeStore {
    fn index_identity(&self, ordinal: usize) -> Result<(u64, [u8; 32])> {
        let pack = self.pack(ordinal)?;
        Ok((
            pack.idx_size,
            crate::protocol::unhex(pack.idx_digest.as_bytes())?
                .try_into()
                .map_err(|_| invalid("source index digest length is invalid"))?,
        ))
    }
}

impl PackSource for RangeStore {
    fn pack_count(&self) -> usize {
        self.source.snapshot.packs.len()
    }
    fn discard_cached(&self, ordinal: usize) {
        if let Some(pack) = self.source.snapshot.packs.get(ordinal) {
            for key in [&pack.pack_key, &pack.idx_key] {
                self.cache
                    .invalidate_prefix(&format!("{}:{key}:", self.source.snapshot.id));
            }
        }
    }
    fn pack_size(&self, pack: usize) -> Result<u64> {
        Ok(self.pack(pack)?.pack_size)
    }
    fn pack_hash(&self, pack: usize) -> Result<gix_hash::ObjectId> {
        Ok(gix_hash::ObjectId::from(
            crate::protocol::Oid::parse(self.pack(pack)?.hash.as_bytes())?.0,
        ))
    }
    fn pack_digest(&self, pack: usize) -> Result<[u8; 32]> {
        crate::protocol::unhex(self.pack(pack)?.pack_digest.as_bytes())?
            .try_into()
            .map_err(|_| invalid("source pack digest length is invalid"))
    }
    fn read_shared(
        &self,
        ordinal: usize,
        offset: u64,
        length: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<SharedRange> {
        control.check()?;
        self.source.operation.check()?;
        let pack = self.pack(ordinal)?;
        if length == 0
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > pack.pack_size)
        {
            return Err(invalid("shared source range exceeds catalog pack size"));
        }
        if let Some(parent) = self.dense(ordinal, pack, control)? {
            let start = usize::try_from(offset)?;
            return Ok(SharedRange::new(Arc::new(DenseSlice {
                parent,
                range: start..start + length,
            })));
        }
        let key = format!(
            "{}:{}:{}:{}:{offset}:{length}",
            self.source.snapshot.id, pack.pack_key, pack.pack_digest, pack.pack_size
        );
        if let Some(bytes) = self
            .cache
            .get_or_load_controlled(&key, length, control, |bytes| {
                self.store
                    .source_range(&pack.pack_key, pack.pack_size, offset, bytes, control)
            })?
        {
            return Ok(SharedRange::new(bytes));
        }
        let mut bytes = budget.buffer(length)?;
        bytes.resize_controlled(length, 0, control)?;
        self.store.source_range(
            &pack.pack_key,
            pack.pack_size,
            offset,
            bytes.as_mut_slice(),
            control,
        )?;
        Ok(SharedRange::new(Arc::new(bytes)))
    }
    fn shared_index(&self, ordinal: usize, control: &Control) -> Result<Option<Arc<SharedIndex>>> {
        let (pack, next, key) = self.index_info(ordinal, control)?;
        let input = self.cache.get_or_load_controlled(
            &key,
            usize::try_from(pack.idx_size)?,
            control,
            |output| {
                self.store
                    .source_into(&pack.idx_key, &pack.idx_digest, output, control)
            },
        )?;
        let parsed = input.and_then(|bytes| self.cache.index(&bytes));
        if parsed.is_some() {
            self.indexes.record(ordinal, next);
        }
        Ok(parsed)
    }

    fn index(
        &self,
        ordinal: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<CapacityBuffer> {
        let (pack, next, _) = self.index_info(ordinal, control)?;
        let bytes = self.store.source_bytes(
            &pack.idx_key,
            pack.idx_size,
            &pack.idx_digest,
            control,
            budget,
        )?;
        self.indexes.record(ordinal, next);
        control.check()?;
        Ok(bytes)
    }
    fn read_exact(
        &self,
        ordinal: usize,
        mut offset: u64,
        mut output: &mut [u8],
        control: &Control,
        _budget: &CapacityBudget,
    ) -> Result<()> {
        let pack = self.pack(ordinal)?;
        if offset
            .checked_add(output.len() as u64)
            .is_none_or(|end| end > pack.pack_size)
        {
            return Err(invalid("source range exceeds catalog pack size"));
        }
        if !output.is_empty()
            && let Some(data) = self.dense(ordinal, pack, control)?
        {
            let start = usize::try_from(offset)?;
            for (dst, src) in output.chunks_mut(32768).zip(data[start..].chunks(32768)) {
                self.source.operation.check()?;
                control.check()?;
                dst.copy_from_slice(&src[..dst.len()]);
            }
            return Ok(());
        }
        while !output.is_empty() {
            control.check()?;
            self.source.operation.check()?;
            let start = offset / BLOCK_BYTES * BLOCK_BYTES;
            let length = (pack.pack_size - start).min(BLOCK_BYTES) as usize;
            let key = format!(
                "{}:{}:{}:{}:{start}:{length}",
                self.source.snapshot.id, pack.pack_key, pack.pack_digest, pack.pack_size
            );
            let cached = self
                .cache
                .get_or_load_controlled(&key, length, control, |bytes| {
                    self.store
                        .source_range(&pack.pack_key, pack.pack_size, start, bytes, control)
                })?;
            let within = usize::try_from(offset - start)?;
            let count = output.len().min(length - within);
            let (destination, rest) = output.split_at_mut(count);
            if let Some(bytes) = cached {
                for (destination, source) in destination
                    .chunks_mut(32 * 1024)
                    .zip(bytes[within..within + count].chunks(32 * 1024))
                {
                    control.check()?;
                    destination.copy_from_slice(source);
                }
            } else {
                // Bypass fills only the already-admitted destination; it cannot
                // allocate a second complete pack or an uncharged block buffer.
                self.store.source_range(
                    &pack.pack_key,
                    pack.pack_size,
                    offset,
                    destination,
                    control,
                )?;
            }
            output = rest;
            offset += count as u64;
        }
        control.check()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{IndexUsage, Limits, MAX_PACKS, export_limits};

    #[test]
    fn export_covers_all_indexed_objects_with_a_finite_catalog_ceiling() {
        let baseline = Limits::default();
        let read = |size| export_limits(size, &baseline);
        assert_eq!(read(0).max_graph_objects, 1_000_000);
        assert_eq!(read(24_000_024).max_graph_objects, 1_000_001);
        assert_eq!(read(28_001_072).max_graph_objects, 1_166_711);
        assert_eq!(read(u64::MAX).max_graph_objects, 5_592_405);
        assert_eq!(read(u64::MAX).max_graph_edges, 10_000_000);
    }

    #[test]
    fn larger_catalog_charges_distinct_indexes_and_caps_the_export_graph() {
        let limits = Limits {
            index_bytes: 512 << 20,
            export_edges: 100_000_000,
            object_bytes: 256 << 20,
            decode_bytes: 512 << 20,
            ..Limits::default()
        };
        let usage = IndexUsage::new(limits.index_bytes);
        let big = 300 << 20;
        assert!(
            IndexUsage::new(Limits::default().index_bytes)
                .next(0, big)
                .is_err()
        );
        usage.record(0, usage.next(0, big).unwrap());
        assert_eq!(usage.next(0, big).unwrap(), big);
        let rest = limits.index_bytes - big;
        assert!(usage.next(1, rest + 1).is_err());
        let total = usage.next(1, rest).unwrap();
        let read = export_limits(total, &limits);
        assert_eq!(read.max_graph_objects, (total / 24) as usize);
        assert_eq!(
            export_limits(total + 24, &limits).max_graph_objects,
            read.max_graph_objects
        );
        assert_eq!(read.max_graph_edges, limits.export_edges);
        assert_eq!(read.max_object_bytes, limits.object_bytes);
        assert_eq!(read.max_decode_bytes, limits.decode_bytes);
    }

    #[test]
    fn index_retry_at_the_limit_does_not_spend_another_catalog_slot() {
        let limit = Limits::default().index_bytes;
        let usage = IndexUsage::new(limit);
        let last = MAX_PACKS - 1;
        let acquire = |ordinal, bytes| {
            let total = usage.next(ordinal, bytes).unwrap();
            usage.record(ordinal, total);
            total
        };
        acquire(0, 110 << 20);
        acquire(last, 12 << 20);
        assert_eq!(acquire(last, 12 << 20), 122 << 20);
        assert_eq!(acquire(64, 6 << 20), limit);
        assert_eq!(acquire(0, 110 << 20), limit);
        assert!(usage.next(63, 1).is_err());
    }
}
