//! Bounded authenticated complete units, never a suspended blame frontier.
use crate::{
    Result,
    derived_cache::{ArtifactKey, CacheConfig},
    invalid,
};
use git_rs_core::{
    CapacityBudget, CapacityBuffer, CapacityReservation, Control, objects::VerifiedObject,
};
use gix_hash::ObjectId;
use gix_object::Kind;
use openssl::{
    hash::MessageDigest,
    pkey::{PKey, Private},
    sign::Signer,
};
use std::{
    collections::hash_map::RandomState, fs, hash::BuildHasher, io::Read, mem::size_of,
    os::unix::fs::MetadataExt, path::Path,
};

pub(super) const WORK_BYTES: usize = 16 * 1024 * 1024;
pub(super) const UNIT_BYTES: usize = 4 * 1024 * 1024;
pub(super) const OBJECT_BYTES: usize = 1024 * 1024;
const RECORDS: usize = 3072;
pub(super) const MAX_MAPPINGS: usize = 2048;
const KEY_BYTES: usize = 112;
const RECORD_HEADER: usize = KEY_BYTES + 4 + 32;
const HEADER: usize = 184;
const TRAILER: usize = 32;
const MAGIC: &[u8; 8] = b"BLMSET01";

/// A checksum/valid partition is NOT proof of the canonical Myers tie choice.
/// Only a dedicated producer writer with this signing key may supply mappings.
/// The cache DB/S3 credentials alone cannot repair/re-sign a forged checkpoint.
/// Share this key only among the exact authorized producer instances; key
/// rotation safely makes old snapshots misses. Never expose it in Debug/logs.
#[derive(Clone)]
pub struct WriterProof {
    // Sharing ends at signer/configuration rotation, even in the same process.
    pub(super) groups: std::sync::Arc<super::hot::Cache>,
    namespace: [u8; 36],
    writer: [u8; 36],
    key: PKey<Private>,
}
impl WriterProof {
    pub fn from_key(config: &CacheConfig, key: &[u8]) -> Result<Self> {
        config.validate()?;
        if key.len() != 32 {
            return Err(invalid(
                "checkpoint signing key must be exactly 32 random bytes",
            ));
        }
        Ok(Self {
            groups: Default::default(),
            namespace: config.namespace.as_bytes().try_into()?,
            writer: config.owner.as_bytes().try_into()?,
            key: PKey::hmac(key)?,
        })
    }
    pub fn load(config: &CacheConfig, path: &Path) -> Result<Self> {
        with_protected_seed(path, |key| Self::from_key(config, key))
    }
}

/// Shared file validation only; the consuming signers have separate keys and domains.
pub(crate) fn with_protected_seed<T>(
    path: &Path,
    consume: impl FnOnce(&[u8; 32]) -> Result<T>,
) -> Result<T> {
    if !path.is_absolute() {
        return Err(invalid("checkpoint key path must be absolute"));
    }
    let uid = fs::metadata("/proc/self")?.uid();
    for ancestor in path.ancestors().skip(1) {
        let m = fs::symlink_metadata(ancestor)?;
        if !m.is_dir() || (m.uid() != 0 && m.uid() != uid) || m.mode() & 0o022 != 0 {
            return Err(invalid(
                "checkpoint key ancestors must be protected real directories",
            ));
        }
    }
    let before = fs::symlink_metadata(path)?;
    if !before.is_file()
        || (before.uid() != 0 && before.uid() != uid)
        || before.mode() & 0o077 != 0
        || before.len() != 32
    {
        return Err(invalid(
            "checkpoint key must be a private owner-readable regular 32-byte file",
        ));
    }
    let mut file = fs::File::open(path)?;
    let opened = file.metadata()?;
    if (
        before.dev(),
        before.ino(),
        before.len(),
        before.mode(),
        before.uid(),
        before.ctime(),
        before.ctime_nsec(),
    ) != (
        opened.dev(),
        opened.ino(),
        opened.len(),
        opened.mode(),
        opened.uid(),
        opened.ctime(),
        opened.ctime_nsec(),
    ) {
        return Err(invalid("checkpoint key changed while opening"));
    }
    let mut key = [0; 32];
    if let Err(error) = file.read_exact(&mut key) {
        key.fill(0);
        return Err(error.into());
    }
    let after = file.metadata()?;
    if (
        opened.len(),
        opened.mtime(),
        opened.mtime_nsec(),
        opened.ctime(),
        opened.ctime_nsec(),
        opened.mode(),
        opened.uid(),
    ) != (
        after.len(),
        after.mtime(),
        after.mtime_nsec(),
        after.ctime(),
        after.ctime_nsec(),
        after.mode(),
        after.uid(),
    ) {
        key.fill(0);
        return Err(invalid("checkpoint key changed while reading"));
    }
    let proof = consume(&key);
    key.fill(0); // best effort only; not a claim of allocator/native zeroization
    proof
}

impl WriterProof {
    /// Compute the MAC for a complete-body descriptor; publication signs only
    /// locally derived porcelain. The MAC binds namespace, writer, the full
    /// canonical key (including storage epoch, not ref generation in v2), and
    /// the descriptor's kind, format and ordered chunk lengths/digests.
    pub(super) fn body_tag(
        &self,
        key: &ArtifactKey,
        manifest: &[u8],
        control: &Control,
    ) -> Result<[u8; 32]> {
        self.artifact_tag(
            b"git-rs/authorized-complete-body/v1\0",
            key,
            manifest,
            control,
        )
    }

    pub(super) fn history_tag(
        &self,
        key: &ArtifactKey,
        data: &[u8],
        control: &Control,
    ) -> Result<[u8; 32]> {
        self.artifact_tag(b"git-rs/history-index/v1\0", key, data, control)
    }

    pub(super) fn lineage_tag(
        &self,
        key: &ArtifactKey,
        data: &[u8],
        control: &Control,
    ) -> Result<[u8; 32]> {
        self.artifact_tag(b"git-rs/lineage-block/v1\0", key, data, control)
    }

    fn artifact_tag(
        &self,
        domain: &[u8],
        key: &ArtifactKey,
        manifest: &[u8],
        control: &Control,
    ) -> Result<[u8; 32]> {
        control.check()?;
        let mut signer = Signer::new(MessageDigest::sha256(), &self.key)?;
        signer.update(domain)?;
        for field in [
            self.namespace.as_slice(),
            self.writer.as_slice(),
            &key.canonical,
            manifest,
        ] {
            signer.update(&(field.len() as u64).to_be_bytes())?;
            for part in field.chunks(32 * 1024) {
                control.check()?;
                signer.update(part)?;
            }
        }
        let mut tag = [0; 32];
        if signer.sign(&mut tag)? != tag.len() {
            return Err(invalid("invalid artifact authentication tag size"));
        }
        control.check()?;
        Ok(tag)
    }
    pub(super) fn verify_body(
        &self,
        key: &ArtifactKey,
        manifest: &[u8],
        tag: &[u8; 32],
        control: &Control,
    ) -> Result<()> {
        let expected = self.body_tag(key, manifest, control)?;
        if !openssl::memcmp::eq(&expected, tag) {
            return Err(invalid("unauthorized complete body or repaired cache data"));
        }
        control.check()?;
        Ok(())
    }
    fn tag(&self, chunks: &[&[u8]], length: usize, control: &Control) -> Result<[u8; 32]> {
        let mut signer = Signer::new(MessageDigest::sha256(), &self.key)?;
        signer.update(b"git-rs/authorized-completed-work/v1\0")?;
        let mut left = length;
        for chunk in chunks {
            for part in chunk.chunks(32 * 1024) {
                control.check()?;
                let n = left.min(part.len());
                signer.update(&part[..n])?;
                left -= n;
                if left == 0 {
                    break;
                }
            }
            if left == 0 {
                break;
            }
        }
        if left != 0 {
            return Err(invalid("truncated checkpoint authentication input"));
        }
        let mut tag = [0; 32];
        if signer.sign(&mut tag)? != tag.len() {
            return Err(invalid("invalid checkpoint authentication tag size"));
        }
        control.check()?;
        Ok(tag)
    }
}

#[derive(Clone)]
pub(super) struct Scope {
    pub key: ArtifactKey,
    pub producer: [u8; 32],
    pub options: [u8; 32],
    pub writer: WriterProof,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum UnitKey {
    Object {
        oid: ObjectId,
        kind: Kind,
    },
    // Mapping wire v1 already embeds BOTH complete byte-line partitions. Do not
    // pretend its interner IDs are standalone reusable line/token artifacts.
    Mapping {
        before: ObjectId,
        after: ObjectId,
        tuning: u8,
        producer: [u8; 32],
        options: [u8; 32],
    },
}
impl UnitKey {
    fn wire(self) -> [u8; KEY_BYTES] {
        let mut key = [0; KEY_BYTES];
        match self {
            Self::Object { oid, kind } => {
                key[0] = 1;
                key[1] = kind_tag(kind);
                key[2..22].copy_from_slice(oid.as_bytes());
            }
            Self::Mapping {
                before,
                after,
                tuning,
                producer,
                options,
            } => {
                key[0] = 2;
                key[1..21].copy_from_slice(before.as_bytes());
                key[21..41].copy_from_slice(after.as_bytes());
                key[41] = tuning;
                key[42..74].copy_from_slice(&producer);
                key[74..106].copy_from_slice(&options);
            }
        }
        key
    }
    fn decode(bytes: [u8; KEY_BYTES], scope: &Scope) -> Result<Self> {
        let key = match bytes[0] {
            1 => Self::Object {
                oid: ObjectId::from(<[u8; 20]>::try_from(&bytes[2..22])?),
                kind: tag_kind(bytes[1])?,
            },
            2 => Self::Mapping {
                before: ObjectId::from(<[u8; 20]>::try_from(&bytes[1..21])?),
                after: ObjectId::from(<[u8; 20]>::try_from(&bytes[21..41])?),
                tuning: bytes[41],
                producer: bytes[42..74].try_into()?,
                options: bytes[74..106].try_into()?,
            },
            _ => return Err(invalid("unknown reusable unit")),
        };
        if key.wire() != bytes {
            return Err(invalid("noncanonical reusable unit identity"));
        }
        if let Self::Mapping {
            tuning,
            producer,
            options,
            ..
        } = key
            && (tuning & !31 != 0 || producer != scope.producer || options != scope.options)
        {
            return Err(invalid("foreign mapping producer/options"));
        }
        Ok(key)
    }
}
fn kind_tag(kind: Kind) -> u8 {
    match kind {
        Kind::Commit => 1,
        Kind::Tree => 2,
        Kind::Blob => 3,
        Kind::Tag => 4,
    }
}
fn tag_kind(tag: u8) -> Result<Kind> {
    match tag {
        1 => Ok(Kind::Commit),
        2 => Ok(Kind::Tree),
        3 => Ok(Kind::Blob),
        4 => Ok(Kind::Tag),
        _ => Err(invalid("unknown object kind")),
    }
}

struct Record {
    key: UnitKey,
    bytes: CapacityBuffer,
    imported: bool,
}

// Fixed slots: bucket heads and collision links never resize or accumulate
// tombstones. Vacant slots reuse their collision link for the free list.
const NONE: u16 = RECORDS as u16;
const _: () = assert!(RECORDS <= 64 * 64);
const VICTIM: usize = 0;
const EXPORT: usize = 1;

#[derive(Clone, Copy)]
struct Links {
    prev: u16,
    next: u16,
}
struct Slot {
    head: u16,
    next: u16,
    links: [Links; 2],
}

// A local record participates in two distinct orders: FIFO within its
// eviction class and wire order across both classes. Replacement unlinks
// arbitrary slots from both, without moving any surviving record.
struct Queue<const ORDER: usize> {
    first: u16,
    last: u16,
    len: usize,
}
impl<const ORDER: usize> Queue<ORDER> {
    fn new() -> Self {
        Self {
            first: NONE,
            last: NONE,
            len: 0,
        }
    }

    fn push(&mut self, slots: &mut [Slot], id: u16) {
        slots[id as usize].links[ORDER] = Links {
            prev: self.last,
            next: NONE,
        };
        if self.last == NONE {
            self.first = id;
        } else {
            slots[self.last as usize].links[ORDER].next = id;
        }
        self.last = id;
        self.len += 1;
    }

    fn remove(&mut self, slots: &mut [Slot], id: u16) {
        let Links { prev, next } = slots[id as usize].links[ORDER];
        if prev == NONE {
            self.first = next;
        } else {
            slots[prev as usize].links[ORDER].next = next;
        }
        if next == NONE {
            self.last = prev;
        } else {
            slots[next as usize].links[ORDER].prev = prev;
        }
        self.len -= 1;
    }
}

struct Victims {
    mappings: Queue<VICTIM>,
    imports: Queue<VICTIM>,
    objects: Queue<VICTIM>,
    // Import fills consecutive slots once, before any local insertions.
    // First use unlocks an object in *import*, not access, order. The
    // summary selects the oldest non-empty word without scanning imports.
    used: [u64; RECORDS.div_ceil(64)],
    nonempty: u64,
}
impl Victims {
    fn queue(&mut self, record: &Record) -> &mut Queue<VICTIM> {
        if matches!(record.key, UnitKey::Mapping { .. }) {
            &mut self.mappings
        } else if record.imported {
            &mut self.imports
        } else {
            &mut self.objects
        }
    }

    fn mark_used(&mut self, id: u16) {
        let word = id as usize / 64;
        self.used[word] |= 1 << (id % 64);
        self.nonempty |= 1 << word;
    }

    fn remove(&mut self, slots: &mut [Slot], id: u16, record: &Record) {
        self.queue(record).remove(slots, id);
        if record.imported && matches!(record.key, UnitKey::Object { .. }) {
            let word = id as usize / 64;
            self.used[word] &= !(1 << (id % 64));
            if self.used[word] == 0 {
                self.nonempty &= !(1 << word);
            }
        }
    }

    fn oldest(&self, mapping: bool) -> u16 {
        if mapping && self.mappings.len >= MAX_MAPPINGS {
            self.mappings.first
        } else if self.nonempty != 0 {
            let word = self.nonempty.trailing_zeros() as usize;
            (word * 64 + self.used[word].trailing_zeros() as usize) as u16
        } else if !mapping || self.objects.first != NONE {
            // Metadata alone cannot evict unused imports or mappings.
            self.objects.first
        } else if self.imports.first != NONE {
            self.imports.first
        } else {
            self.mappings.first
        }
    }
}

/// Complete typed records only. Metadata/backings share the derivation budget.
/// Field ordering frees every record backing before refunding metadata capacity.
pub(crate) struct BatchSnapshot {
    records: Vec<Option<Record>>,
    slots: Vec<Slot>,
    hash: RandomState,
    free: u16,
    victims: Victims,
    local: Queue<EXPORT>,
    local_mappings: usize,
    _metadata: CapacityReservation,
    budget: CapacityBudget,
    occupied: usize,
    // Count at installation, independent of subsequent in-memory eviction.
    imported_mappings: usize,
    pub revision: u64,
    pub objects_reused: u64,
    pub mappings_inserted: u64,
    pub imported_objects_reused: u64,
    pub imported_mapping_loads: u64,
}
impl BatchSnapshot {
    pub fn new(budget: CapacityBudget) -> Result<Self> {
        let mut charge = budget.reservation(
            size_of::<Self>() + RECORDS * (size_of::<Option<Record>>() + size_of::<Slot>()),
        )?;
        let mut records = Vec::new();
        let mut slots = Vec::new();
        records.try_reserve_exact(RECORDS)?;
        slots.try_reserve_exact(RECORDS)?;
        charge.resize(
            size_of::<Self>()
                + records.capacity() * size_of::<Option<Record>>()
                + slots.capacity() * size_of::<Slot>(),
        )?;
        // Initialize only the small index. Materialize record slots on demand.
        for id in 0..NONE {
            slots.push(Slot {
                head: NONE,
                next: id + 1,
                links: [Links {
                    prev: NONE,
                    next: NONE,
                }; 2],
            });
        }
        Ok(Self {
            records,
            slots,
            hash: RandomState::new(),
            free: 0,
            victims: Victims {
                mappings: Queue::new(),
                imports: Queue::new(),
                objects: Queue::new(),
                used: [0; RECORDS.div_ceil(64)],
                nonempty: 0,
            },
            local: Queue::new(),
            local_mappings: 0,
            _metadata: charge,
            budget,
            occupied: HEADER + TRAILER,
            imported_mappings: 0,
            revision: 0,
            objects_reused: 0,
            mappings_inserted: 0,
            imported_objects_reused: 0,
            imported_mapping_loads: 0,
        })
    }
    pub fn budget(&self) -> &CapacityBudget {
        &self.budget
    }
    fn len(&self) -> usize {
        self.victims.objects.len + self.victims.imports.len + self.mapping_count()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn mapping_count(&self) -> usize {
        self.victims.mappings.len
    }

    fn bucket(&self, key: &UnitKey) -> usize {
        let hash = match key {
            UnitKey::Object { oid, kind } => self.hash.hash_one((oid.as_bytes(), kind_tag(*kind))),
            UnitKey::Mapping { .. } => self.hash.hash_one(key.wire()),
        };
        hash as usize % RECORDS
    }

    fn record(&self, id: u16) -> &Record {
        self.records[id as usize].as_ref().expect("occupied slot")
    }

    fn find(&self, key: &UnitKey) -> (usize, Option<u16>) {
        let bucket = self.bucket(key);
        let mut id = self.slots[bucket].head;
        while id != NONE {
            if &self.record(id).key == key {
                return (bucket, Some(id));
            }
            id = self.slots[id as usize].next;
        }
        (bucket, None)
    }

    pub fn load(
        &mut self,
        key: UnitKey,
        into: &mut [u8],
        control: &Control,
    ) -> Result<Option<usize>> {
        control.check()?;
        let (_, Some(id)) = self.find(&key) else {
            return Ok(None);
        };
        let record = self.record(id);
        if record.bytes.as_slice().len() > into.len() {
            return Ok(None);
        }
        copy(
            &mut into[..record.bytes.as_slice().len()],
            record.bytes.as_slice(),
            control,
        )?;
        let length = record.bytes.as_slice().len();
        if record.imported {
            if matches!(key, UnitKey::Mapping { .. }) {
                self.imported_mapping_loads = self.imported_mapping_loads.saturating_add(1);
            } else {
                self.victims.mark_used(id);
            }
        }
        Ok(Some(length))
    }
    pub fn object(
        &mut self,
        oid: ObjectId,
        kind: Kind,
        control: &Control,
    ) -> Result<Option<git_rs_core::Object>> {
        control.check()?;
        let key = UnitKey::Object { oid, kind };
        let (_, Some(id)) = self.find(&key) else {
            return Ok(None);
        };
        let record = self.record(id);
        let bytes = record.bytes.as_slice();
        let mut data = match self.budget.buffer(bytes.len()) {
            Ok(data) => data,
            Err(git_rs_core::CapacityError::Exhausted | git_rs_core::CapacityError::Allocation) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        data.resize_controlled(bytes.len(), 0, control)?;
        copy(data.as_mut_slice(), bytes, control)?;
        if record.imported {
            self.victims.mark_used(id);
            self.imported_objects_reused = self.imported_objects_reused.saturating_add(1);
        }
        self.objects_reused = self.objects_reused.saturating_add(1);
        Ok(Some(git_rs_core::Object { kind, data }))
    }
    /// Optional storage policy: oversized units or full optional budget are skips.
    /// A successful retained copy is always charged by its ACTUAL capacity.
    pub fn insert(&mut self, key: UnitKey, bytes: &[u8], control: &Control) -> Result<bool> {
        control.check()?;
        let cap = if matches!(key, UnitKey::Object { .. }) {
            OBJECT_BYTES
        } else {
            UNIT_BYTES
        };
        if bytes.len() > cap {
            return Ok(false);
        }
        if let UnitKey::Object { oid, kind } = key {
            verify_object(oid, kind, bytes, control)?;
        }
        self.store(key, bytes, control)
    }

    // Only the opaque immutable core witness binds kind, id and bytes together.
    // Copy, never retain a decoder pin. Mutable inserts and frame import still
    // verify the physical hash independently; replay seals a fresh owned copy.
    pub(crate) fn insert_verified(
        &mut self,
        requested: &gix_hash::oid,
        object: &VerifiedObject,
        control: &Control,
    ) -> Result<bool> {
        control.check()?;
        if object.id() != requested {
            return Err(invalid("reusable physical object OID mismatch"));
        }
        let bytes = object.as_slice();
        if bytes.len() > OBJECT_BYTES {
            return Ok(false);
        }
        let key = UnitKey::Object {
            oid: requested.to_owned(),
            kind: object.header().kind,
        };
        self.store(key, bytes, control)
    }

    fn store(&mut self, key: UnitKey, bytes: &[u8], control: &Control) -> Result<bool> {
        let (bucket, existing) = self.find(&key);
        if let Some(id) = existing {
            if self.record(id).bytes.as_slice() == bytes {
                control.check()?;
                return Ok(false);
            }
            self.evict(id, bucket);
        }
        let mapping = matches!(key, UnitKey::Mapping { .. });
        while self.free == NONE
            || self.occupied + RECORD_HEADER + bytes.len() > WORK_BYTES
            || (mapping && self.mapping_count() >= MAX_MAPPINGS)
        {
            control.check()?;
            let victim = self.victims.oldest(mapping);
            if victim == NONE {
                return Ok(false);
            }
            self.evict(victim, self.bucket(&self.record(victim).key));
        }
        let mut stored = match self.budget.buffer(bytes.len()) {
            Ok(stored) => stored,
            Err(git_rs_core::CapacityError::Exhausted | git_rs_core::CapacityError::Allocation) => {
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        if self.occupied + RECORD_HEADER + stored.capacity() > WORK_BYTES {
            return Ok(false);
        }
        stored.resize_controlled(bytes.len(), 0, control)?;
        copy(stored.as_mut_slice(), bytes, control)?;
        self.install(
            bucket,
            Record {
                key,
                bytes: stored,
                imported: false,
            },
        );
        if mapping {
            self.mappings_inserted = self.mappings_inserted.saturating_add(1);
        }
        self.revision = self.revision.saturating_add(1);
        Ok(true)
    }

    fn install(&mut self, bucket: usize, record: Record) {
        let id = self.free;
        let index = id as usize;
        self.free = self.slots[index].next;
        self.slots[index].next = self.slots[bucket].head;
        self.slots[bucket].head = id;
        self.victims.queue(&record).push(&mut self.slots, id);
        if !record.imported {
            self.local.push(&mut self.slots, id);
            self.local_mappings += usize::from(matches!(record.key, UnitKey::Mapping { .. }));
        }
        self.occupied += RECORD_HEADER + record.bytes.capacity();
        if index == self.records.len() {
            self.records.push(Some(record));
        } else {
            self.records[index] = Some(record);
        }
    }

    fn evict(&mut self, id: u16, bucket: usize) {
        let index = id as usize;
        let record = self.records[index].take().expect("occupied victim");
        let next = self.slots[index].next;
        let mut current = self.slots[bucket].head;
        if current == id {
            self.slots[bucket].head = next;
        } else {
            while self.slots[current as usize].next != id {
                current = self.slots[current as usize].next;
            }
            self.slots[current as usize].next = next;
        }
        self.slots[index].next = self.free;
        self.free = id;
        self.victims.remove(&mut self.slots, id, &record);
        if !record.imported {
            self.local.remove(&mut self.slots, id);
            self.local_mappings -= usize::from(matches!(record.key, UnitKey::Mapping { .. }));
        }
        self.occupied -= RECORD_HEADER + record.bytes.capacity();
        drop(record); // free storage before its reservation is refunded
        self.revision = self.revision.saturating_add(1);
    }

    fn local_records(&self) -> impl Iterator<Item = &Record> + Clone {
        let mut id = self.local.first;
        std::iter::from_fn(move || {
            if id == NONE {
                return None;
            }
            let record = self.record(id);
            id = self.slots[id as usize].links[EXPORT].next;
            Some(record)
        })
    }

    // A v1 frame has one owner. Do not trade a usable imported mapping set
    // for an empty roll, streamed metadata alone, or a smaller local prefix.
    pub(super) fn can_checkpoint(&self) -> bool {
        self.local.len != 0 && self.local_mappings >= self.imported_mappings
    }

    pub(super) fn encode(&self, scope: &Scope, control: &Control) -> Result<CapacityBuffer> {
        control.check()?;
        // Loading or copying a record never transfers producer ownership.
        // Size, count and write the very same local subset without staging it.
        let records = self.local_records();
        let length = HEADER
            + TRAILER
            + records
                .clone()
                .map(|r| RECORD_HEADER + r.bytes.as_slice().len())
                .sum::<usize>();
        if length > WORK_BYTES {
            return Err(invalid("workset frame exceeds bound"));
        }
        let mut frame = self.budget.buffer(length)?;
        frame.resize_controlled(length, 0, control)?;
        let out = frame.as_mut_slice();
        out[..8].copy_from_slice(MAGIC);
        out[8..12].copy_from_slice(&1u32.to_le_bytes());
        out[12..44].copy_from_slice(scope.key.digest());
        out[44..80].copy_from_slice(&scope.writer.namespace);
        out[80..116].copy_from_slice(&scope.writer.writer);
        out[116..148].copy_from_slice(&scope.producer);
        out[148..180].copy_from_slice(&scope.options);
        out[180..184].copy_from_slice(&(self.local.len as u32).to_le_bytes());
        let mut offset = HEADER;
        for record in records {
            control.check()?;
            let data = record.bytes.as_slice();
            out[offset..offset + KEY_BYTES].copy_from_slice(&record.key.wire());
            offset += KEY_BYTES;
            out[offset..offset + 4].copy_from_slice(&(data.len() as u32).to_le_bytes());
            offset += 4;
            out[offset..offset + 32].copy_from_slice(&digest(data, control)?);
            offset += 32;
            copy(&mut out[offset..offset + data.len()], data, control)?;
            offset += data.len();
        }
        let tag = scope.writer.tag(&[&out[..offset]], offset, control)?;
        out[offset..].copy_from_slice(&tag);
        Ok(frame)
    }
    /// Decode into a TEMPORARY owner. Caller MUST install only after the OUTER
    /// CompleteCheckpoint::with_chunks returns AND a fresh source fence passes.
    pub(super) fn decode(
        parts: &[&[u8]],
        scope: &Scope,
        budget: CapacityBudget,
        control: &Control,
    ) -> Result<Self> {
        control.check()?;
        if parts.len() > 64 {
            return Err(invalid("too many checkpoint frame parts"));
        }
        let mut reader = Reader::new(parts)?;
        if reader.remaining < HEADER + TRAILER || reader.remaining > WORK_BYTES {
            return Err(invalid("invalid workset frame size"));
        }
        let length = reader.remaining;
        let expected = scope.writer.tag(parts, length - TRAILER, control)?;
        let mut trailer = Reader::new(parts)?;
        trailer.skip(length - TRAILER)?;
        if !openssl::memcmp::eq(&trailer.array::<32>()?, &expected) {
            return Err(invalid("unauthorized checkpoint writer or repaired data"));
        }
        let header = reader.array::<HEADER>()?;
        if &header[..8] != MAGIC
            || header[8..12] != 1u32.to_le_bytes()
            || header[12..44] != scope.key.digest()[..]
            || header[44..80] != scope.writer.namespace
            || header[80..116] != scope.writer.writer
            || header[116..148] != scope.producer
            || header[148..180] != scope.options
        {
            return Err(invalid("foreign workset scope/profile"));
        }
        let count = u32::from_le_bytes(header[180..184].try_into()?) as usize;
        if count > RECORDS {
            return Err(invalid("too many reusable records"));
        }
        let mut batch = Self::new(budget)?;
        for _ in 0..count {
            control.check()?;
            let key = UnitKey::decode(reader.array()?, scope)?;
            let (bucket, existing) = batch.find(&key);
            if existing.is_some() {
                return Err(invalid("duplicate reusable identity"));
            }
            let length = u32::from_le_bytes(reader.array()?) as usize;
            let digest_expected = reader.array::<32>()?;
            let bound = if matches!(key, UnitKey::Object { .. }) {
                OBJECT_BYTES
            } else {
                UNIT_BYTES
            };
            if length > bound || length > reader.remaining.saturating_sub(TRAILER) {
                return Err(invalid("truncated or oversized complete unit"));
            }
            let mut data = batch.budget.buffer(length)?;
            data.resize_controlled(length, 0, control)?;
            for chunk in data.as_mut_slice().chunks_mut(32 * 1024) {
                control.check()?;
                reader.read(chunk)?;
            }
            if digest(data.as_slice(), control)? != digest_expected {
                return Err(invalid("unit digest mismatch"));
            }
            if let UnitKey::Object { oid, kind } = key {
                verify_object(oid, kind, data.as_slice(), control)?;
            }
            if batch.occupied + RECORD_HEADER + data.capacity() > WORK_BYTES {
                return Err(invalid("import backing exceeds workset bound"));
            }
            batch.install(
                bucket,
                Record {
                    key,
                    bytes: data,
                    imported: true,
                },
            );
        }
        batch.imported_mappings = batch.mapping_count();
        if reader.remaining != TRAILER || batch.imported_mappings > MAX_MAPPINGS {
            return Err(invalid("incomplete/trailing workset records"));
        }
        control.check()?;
        Ok(batch)
    }
}

pub(crate) fn verify_object(
    oid: ObjectId,
    kind: Kind,
    bytes: &[u8],
    control: &Control,
) -> Result<()> {
    let mut hash = gix_hash::hasher(oid.kind());
    hash.update(&gix_object::encode::loose_header(kind, bytes.len() as u64));
    for part in bytes.chunks(32 * 1024) {
        control.check()?;
        hash.update(part);
    }
    if hash.try_finalize()?.as_ref() != oid.as_ref() {
        return Err(invalid("reusable physical object OID mismatch"));
    }
    control.check()?;
    Ok(())
}
pub(super) fn digest(bytes: &[u8], control: &Control) -> Result<[u8; 32]> {
    let mut hash = openssl::sha::Sha256::new();
    for part in bytes.chunks(32 * 1024) {
        control.check()?;
        hash.update(part);
    }
    control.check()?;
    Ok(hash.finish())
}
fn copy(out: &mut [u8], bytes: &[u8], control: &Control) -> Result<()> {
    for (out, bytes) in out.chunks_mut(32 * 1024).zip(bytes.chunks(32 * 1024)) {
        control.check()?;
        out.copy_from_slice(bytes);
    }
    control.check()?;
    Ok(())
}
struct Reader<'a> {
    parts: &'a [&'a [u8]],
    part: usize,
    offset: usize,
    remaining: usize,
}
impl<'a> Reader<'a> {
    fn new(parts: &'a [&'a [u8]]) -> Result<Self> {
        let remaining = parts
            .iter()
            .try_fold(0usize, |n, p| n.checked_add(p.len()))
            .ok_or_else(|| invalid("checkpoint size overflow"))?;
        Ok(Self {
            parts,
            part: 0,
            offset: 0,
            remaining,
        })
    }
    fn skip(&mut self, mut length: usize) -> Result<()> {
        if length > self.remaining {
            return Err(invalid("truncated checkpoint"));
        }
        self.remaining -= length;
        while length != 0 {
            let n = length.min(self.parts[self.part].len() - self.offset);
            self.offset += n;
            length -= n;
            if self.offset == self.parts[self.part].len() {
                self.part += 1;
                self.offset = 0;
            }
        }
        Ok(())
    }
    fn read(&mut self, mut out: &mut [u8]) -> Result<()> {
        if out.len() > self.remaining {
            return Err(invalid("truncated checkpoint"));
        }
        while !out.is_empty() {
            let n = out.len().min(self.parts[self.part].len() - self.offset);
            out[..n].copy_from_slice(&self.parts[self.part][self.offset..self.offset + n]);
            self.skip(n)?;
            if n == 0 {
                self.part += 1;
                self.offset = 0;
            }
            out = &mut out[n..];
        }
        Ok(())
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut out = [0; N];
        self.read(&mut out)?;
        Ok(out)
    }
}

#[cfg(test)]
#[path = "blame_batch_tests.rs"]
mod tests;

#[cfg(test)]
mod index_tests {
    use super::*;
    use crate::derived_cache::KeyParts;
    use std::time::{Duration, Instant};

    fn scope() -> Scope {
        let config = CacheConfig::new(
            "11111111-1111-1111-1111-111111111111".into(),
            "22222222-2222-2222-2222-222222222222".into(),
        );
        Scope {
            key: ArtifactKey::new(KeyParts {
                repository: b"fixture",
                security: b"alice",
                object_format: "sha1",
                kind: "complete-blame-workset",
                inputs: &[b"generation-1", b"epoch-1", b"commit", b"path"],
                options: b"native",
                representation: "authenticated-complete-units-v1",
                producer: "fixture-producer",
            })
            .unwrap(),
            producer: [3; 32],
            options: [4; 32],
            writer: WriterProof::from_key(&config, &[7; 32]).unwrap(),
        }
    }

    fn bytes(n: usize) -> [u8; 4] {
        (n as u32).to_be_bytes()
    }

    fn blob(n: usize) -> UnitKey {
        let mut loose = *b"blob 4\0....";
        loose[7..].copy_from_slice(&bytes(n));
        UnitKey::Object {
            oid: ObjectId::from(openssl::sha::sha1(&loose)),
            kind: Kind::Blob,
        }
    }

    #[test]
    fn full_import_unlocks_in_fifo_order_and_owned_witness_survives_slot_reuse() {
        let control = Control::new(Instant::now() + Duration::from_secs(30));
        let budget = CapacityBudget::new(4 << 20);
        let scope = scope();
        let mut original = BatchSnapshot::new(budget.clone()).unwrap();
        for n in 0..RECORDS {
            assert!(original.insert(blob(n), &bytes(n), &control).unwrap());
        }
        let frame = original.encode(&scope, &control).unwrap();
        drop(original);
        let mut live =
            BatchSnapshot::decode(&[frame.as_slice()], &scope, budget.clone(), &control).unwrap();
        drop(frame);

        let insert =
            |live: &mut BatchSnapshot, n| live.insert(blob(n), &bytes(n), &control).unwrap();
        let load = |live: &mut BatchSnapshot, n| {
            let mut out = [0; 4];
            live.load(blob(n), &mut out, &control).unwrap().map(|_| out)
        };
        assert_eq!(live.load(blob(0), &mut [0; 3], &control).unwrap(), None);
        assert!(!insert(&mut live, RECORDS), "no successful import use yet");

        // A later slot was used first, and a failed short read must not have
        // unlocked slot zero. Reusing the older slot must clear its use bit.
        let last = RECORDS - 1;
        assert_eq!(load(&mut live, last), Some(bytes(last)));
        let older = 65;
        let UnitKey::Object { oid, kind } = blob(older) else {
            unreachable!()
        };
        let object = live.object(oid, kind, &control).unwrap().unwrap();
        let id = oid.as_ref();
        let witness = VerifiedObject::verify(
            id,
            object,
            &control,
            &budget,
            git_rs_core::ReadLimits::default(),
        )
        .unwrap();
        let wrong = ObjectId::from([1; 20]);
        assert!(
            live.insert_verified(wrong.as_ref(), &witness, &control)
                .is_err()
        );
        assert!(!live.insert_verified(id, &witness, &control).unwrap());
        assert_eq!(live.revision, 0);
        assert!(insert(&mut live, RECORDS));
        assert_eq!(load(&mut live, older), None);
        assert_eq!(load(&mut live, last), Some(bytes(last)));
        assert!(live.insert_verified(id, &witness, &control).unwrap());
        assert_eq!(load(&mut live, last), None);
        assert!(insert(&mut live, RECORDS + 1));
        assert_eq!(load(&mut live, RECORDS), None);

        for n in (0..last).rev() {
            assert_eq!(load(&mut live, n), Some(bytes(n)));
        }
        let retained = budget.used();
        for n in RECORDS + 2..3 * RECORDS {
            assert!(insert(&mut live, n));
        }
        assert_eq!(budget.used(), retained);
        let frame = live.encode(&scope, &control).unwrap();
        let payload = &frame.as_slice()[HEADER..frame.as_slice().len() - TRAILER];
        assert_eq!(payload.len(), RECORDS * (RECORD_HEADER + 4));
        for (i, row) in payload
            .as_chunks::<{ RECORD_HEADER + 4 }>()
            .0
            .iter()
            .enumerate()
        {
            let n = 2 * RECORDS + i;
            assert_eq!(&row[RECORD_HEADER..], &bytes(n));
            assert_eq!(load(&mut live, n), Some(bytes(n)));
        }
        control.cancel();
        assert!(live.insert_verified(id, &witness, &control).is_err());
        drop(frame);
        drop(live);
        assert_eq!(witness.as_slice(), &bytes(older));
        assert_eq!(budget.used(), witness.capacity());
        drop(witness);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn replacement_moves_only_changed_mapping_and_signed_duplicates_fail_import() {
        let control = Control::new(Instant::now() + Duration::from_secs(30));
        let budget = CapacityBudget::new(4 << 20);
        let scope = scope();
        let mapping = |n| {
            let mut before = [0; 20];
            before[16..].copy_from_slice(&bytes(n));
            UnitKey::Mapping {
                before: ObjectId::from(before),
                after: ObjectId::from([2; 20]),
                tuning: 0,
                producer: scope.producer,
                options: scope.options,
            }
        };
        let mut live = BatchSnapshot::new(budget.clone()).unwrap();
        for n in 0..MAX_MAPPINGS {
            assert!(live.insert(mapping(n), &bytes(n), &control).unwrap());
        }
        assert!(live.insert(blob(0), &bytes(0), &control).unwrap());
        assert!(!live.insert(mapping(0), &bytes(0), &control).unwrap());
        assert!(live.insert(mapping(1), b"edit", &control).unwrap());
        for n in MAX_MAPPINGS..MAX_MAPPINGS + 2 {
            assert!(live.insert(mapping(n), &bytes(n), &control).unwrap());
        }
        let mut out = [0; 4];
        assert_eq!(live.load(mapping(0), &mut out, &control).unwrap(), None);
        assert_eq!(live.load(mapping(2), &mut out, &control).unwrap(), None);
        assert_eq!(live.load(mapping(1), &mut out, &control).unwrap(), Some(4));
        assert_eq!(&out, b"edit");
        let mut frame = live.encode(&scope, &control).unwrap();
        drop(live);
        let length = frame.as_slice().len() - TRAILER;
        let rows = &mut frame.as_mut_slice()[HEADER..length];
        let stride = RECORD_HEADER + 4;
        let object = (MAX_MAPPINGS - 3) * stride;
        assert_eq!(&rows[object..object + KEY_BYTES], &blob(0).wire());
        let changed = object + stride;
        assert_eq!(&rows[changed..changed + KEY_BYTES], &mapping(1).wire());

        // Authenticate a duplicate key at the very end. All earlier import
        // backing and index charges must be released on rejection.
        rows.copy_within(0..KEY_BYTES, MAX_MAPPINGS * stride);
        let tag = scope
            .writer
            .tag(&[frame.as_slice()], length, &control)
            .unwrap();
        frame.as_mut_slice()[length..].copy_from_slice(&tag);
        let retained = budget.used();
        let error = BatchSnapshot::decode(&[frame.as_slice()], &scope, budget.clone(), &control)
            .err()
            .expect("duplicate authenticated identity");
        assert_eq!(error.to_string(), "duplicate reusable identity");
        assert_eq!(budget.used(), retained);
        drop(frame);
        assert_eq!(budget.used(), 0);
    }
}
