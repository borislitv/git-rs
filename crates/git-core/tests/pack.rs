use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use git_rs_core::objects::Result as CoreResult;
use git_rs_core::pack::{DecoderOptions, PackSet};
use git_rs_core::{CapacityBudget, Control, ReadLimits};

// Keep the non-codec headroom of mapped decoder fixtures explicit. An inline
// OFS chain uses one codec, each live external REF resolution needs another.
const INFLATE: usize = gix_zlib::Workspace::ZLIB_RS_0_6_8.entry_inflate;

#[test]
fn replacement_pack_must_fit_one_range_index() {
    use git_rs_core::pack::ranges::check_index_object_count;
    check_index_object_count(4_000_000).unwrap();
    assert!(check_index_object_count(4_000_001).is_err());
}

// Tiny synthetic pack fixtures. These writers intentionally use fixed Git v2
// entry headers and v1 indexes; product decoding remains entirely in gix-pack.
// Stored DEFLATE blocks keep corruption/offset fixtures independently readable.
fn compressed(bytes: &[u8]) -> Vec<u8> {
    let length = u16::try_from(bytes.len()).unwrap();
    let mut out = vec![0x78, 0x01, 0x01];
    out.extend_from_slice(&length.to_le_bytes());
    out.extend_from_slice(&(!length).to_le_bytes());
    out.extend_from_slice(bytes);
    let (mut a, mut b) = (1u32, 0u32);
    for byte in bytes {
        a = (a + u32::from(*byte)) % 65521;
        b = (b + a) % 65521;
    }
    out.extend_from_slice(&((b << 16) | a).to_be_bytes());
    out
}

fn checksum(bytes: &[u8]) -> gix_hash::ObjectId {
    let mut hash = gix_hash::hasher(gix_hash::Kind::Sha1);
    hash.update(bytes);
    hash.try_finalize().unwrap()
}

struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "git-core-pack-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn write(&self, name: &str, entries: &[(gix_hash::ObjectId, Vec<u8>)]) -> std::path::PathBuf {
        let mut pack =
            gix_pack::data::header::encode(gix_pack::data::Version::V2, entries.len() as u32)
                .to_vec();
        let mut offsets = Vec::new();
        for (id, entry) in entries {
            offsets.push((*id, pack.len() as u32));
            pack.extend_from_slice(entry);
        }
        let pack_hash = checksum(&pack);
        pack.extend_from_slice(pack_hash.as_slice());
        offsets.sort_by_key(|(id, _)| *id);
        let mut index = Vec::new();
        for byte in 0..256 {
            let count = offsets
                .iter()
                .filter(|(id, _)| usize::from(id.as_slice()[0]) <= byte)
                .count() as u32;
            index.extend_from_slice(&count.to_be_bytes());
        }
        for (id, offset) in offsets {
            index.extend_from_slice(&offset.to_be_bytes());
            index.extend_from_slice(id.as_slice());
        }
        index.extend_from_slice(pack_hash.as_slice());
        let index_hash = checksum(&index);
        index.extend_from_slice(index_hash.as_slice());
        let path = self.0.join(name).with_extension("idx");
        std::fs::write(&path, index).unwrap();
        std::fs::write(path.with_extension("pack"), pack).unwrap();
        path
    }

    #[track_caller]
    fn open_cached(
        self,
        indexes: impl IntoIterator<Item = std::path::PathBuf>,
        control: &Control,
        budget: &CapacityBudget,
        limits: ReadLimits,
        options: DecoderOptions,
    ) -> PackSet<Self> {
        PackSet::open_with_options(
            indexes,
            self,
            gix_hash::Kind::Sha1,
            control,
            limits,
            options,
            budget.clone(),
        )
        .unwrap()
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

fn blob(bytes: &[u8]) -> gix_hash::ObjectId {
    gix_object::compute_hash(gix_hash::Kind::Sha1, gix_object::Kind::Blob, bytes).unwrap()
}

fn full_hello() -> Vec<u8> {
    let mut entry = vec![0x35]; // blob, five bytes
    entry.extend_from_slice(&compressed(b"hello"));
    entry
}

fn ref_delta(base: gix_hash::ObjectId) -> Vec<u8> {
    let mut entry = vec![0x76]; // REF_DELTA, six instruction bytes
    entry.extend_from_slice(base.as_slice());
    entry.extend_from_slice(&compressed(&[5, 6, 0x90, 5, 1, b'!']));
    entry
}

#[test]
fn range_reconstruction_reuses_prepared_headers_and_keeps_strict_limits() {
    use git_rs_core::objects::Result;
    use git_rs_core::pack::ranges::{PackSource, RangePackSet};
    use git_rs_core::{CapacityBuffer, SnapshotIdentity, VerifiedObjectProvider};
    use gix_hash::ObjectId;
    use std::cell::{Cell, RefCell};

    #[derive(Clone, Copy)]
    enum PayloadFault {
        None,
        ReadError,
        ChangedHeader,
        ChangedSizes([u8; 6]),
    }

    struct Source<'a> {
        pack: Vec<u8>,
        index: Vec<u8>,
        reads: &'a RefCell<Vec<u64>>,
        target_offset: u64,
        target_fault: &'a Cell<PayloadFault>,
        discards: &'a Cell<usize>,
    }

    impl PackSource for Source<'_> {
        fn pack_count(&self) -> usize {
            1
        }
        fn pack_size(&self, _: usize) -> Result<u64> {
            Ok(self.pack.len() as u64)
        }
        fn pack_hash(&self, _: usize) -> Result<ObjectId> {
            Ok(checksum(&self.pack[..self.pack.len() - 20]))
        }
        fn discard_cached(&self, pack: usize) {
            assert_eq!(pack, 0);
            self.discards.set(self.discards.get() + 1);
        }
        fn pack_digest(&self, _: usize) -> Result<[u8; 32]> {
            use sha2::{Digest, Sha256};
            Ok(Sha256::digest(&self.pack).into())
        }
        fn index(
            &self,
            _: usize,
            control: &Control,
            budget: &CapacityBudget,
        ) -> Result<CapacityBuffer> {
            let mut bytes = budget.buffer(self.index.len())?;
            bytes.resize_controlled(self.index.len(), 0, control)?;
            bytes.as_mut_slice().copy_from_slice(&self.index);
            Ok(bytes)
        }
        fn read_exact(
            &self,
            _: usize,
            offset: u64,
            output: &mut [u8],
            control: &Control,
            _: &CapacityBudget,
        ) -> Result<()> {
            control.check()?;
            let mut reads = self.reads.borrow_mut();
            let target_already_read = reads.contains(&self.target_offset);
            reads.push(offset);
            let start = usize::try_from(offset)?;
            output.copy_from_slice(&self.pack[start..start + output.len()]);
            if offset == self.target_offset && target_already_read {
                match self.target_fault.get() {
                    PayloadFault::None => {}
                    PayloadFault::ReadError => {
                        return Err(std::io::Error::other("synthetic source read failed").into());
                    }
                    // Change the size encoded in the otherwise valid REF header.
                    PayloadFault::ChangedHeader => output[0] ^= 1,
                    PayloadFault::ChangedSizes(data) => {
                        output[2..].copy_from_slice(&compressed(&data));
                    }
                }
            }
            Ok(())
        }
    }

    let root = Directory::new();
    let base = blob(b"hello");
    let target = blob(b"hello!");
    let full = full_hello();
    let target_offset = 12 + full.len() as u64;
    let idx = root.write("range-delta", &[(base, full), (target, ref_delta(base))]);
    let reads = RefCell::new(Vec::new());
    let target_fault = Cell::new(PayloadFault::None);
    let discards = Cell::new(0);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    const CAPACITY: usize = 8 * 1024 * 1024;
    let budget = CapacityBudget::new(CAPACITY);
    let limits = ReadLimits::default();
    let packs = RangePackSet::new(
        Source {
            pack: std::fs::read(idx.with_extension("pack")).unwrap(),
            index: std::fs::read(idx).unwrap(),
            reads: &reads,
            target_offset,
            target_fault: &target_fault,
            discards: &discards,
        },
        SnapshotIdentity {
            source: b"counted-synthetic-range".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        },
        budget.clone(),
        limits,
        acceleration(),
        &control,
    )
    .unwrap();

    let held_base = packs
        .verified_object(&base, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(held_base.as_slice(), b"hello");
    let small = ReadLimits {
        max_decode_bytes: 16,
        ..limits
    };
    assert!(matches!(
        packs.verified_object(&target, &control, &budget, small),
        Err(err) if err.to_string().contains("decoded-byte budget")
    ));
    // A cold delta declaration that cannot be verified may be corrupt.
    assert_eq!(discards.replace(0), 1);
    let pressure = budget.reservation(CAPACITY - budget.used()).unwrap();
    assert!(matches!(
        packs.verified_object(&target, &control, &budget, limits),
        Err(err) if err.is::<git_rs_core::CapacityError>()
    ));
    drop(pressure);
    assert_eq!(
        discards.get(),
        0,
        "local capacity pressure must not flush shared ranges"
    );
    reads.borrow_mut().clear();

    for (fault, message) in [
        (PayloadFault::ReadError, "synthetic source read failed"),
        (
            PayloadFault::ChangedHeader,
            "immutable range-backed entry header changed",
        ),
    ] {
        target_fault.set(fault);
        assert!(matches!(
            packs.verified_object(&target, &control, &budget, limits),
            Err(err) if err.to_string() == message
        ));
        reads.borrow_mut().clear();
    }
    assert_eq!(
        discards.get(),
        2,
        "one invalidation per actual physical failure"
    );
    target_fault.set(PayloadFault::None);

    let value = packs
        .verified_object(&target, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(value.id(), target.as_ref());
    assert_eq!(value.as_slice(), b"hello!");
    let count_at = |offset| {
        reads
            .borrow()
            .iter()
            .filter(|&&read| read == offset)
            .count()
    };
    assert_eq!(
        count_at(target_offset),
        2,
        "one header and one complete payload read"
    );
    assert_eq!(
        count_at(12),
        0,
        "a pinned verified base also supplies its complete physical plan"
    );
    drop(value);

    reads.borrow_mut().clear();
    let strict = ReadLimits {
        max_decode_bytes: 16,
        ..limits
    };
    // 5 base bytes + 6 delta instructions + 6 result bytes = 17 expanded bytes.
    assert!(matches!(
        packs.verified_object(&target, &control, &budget, strict),
        Err(err) if err.to_string().contains("decoded-byte budget")
    ));
    assert!(
        reads.borrow().is_empty(),
        "the verified hit must retain the original physical plan"
    );

    control.cancel();
    assert!(
        packs
            .verified_object(&target, &control, &budget, limits)
            .is_err()
    );
    assert!(reads.borrow().is_empty());
    drop(packs);
    assert_eq!(held_base.as_slice(), b"hello");
    drop(held_base);
    assert_eq!(budget.used(), 0);

    // Two deltas, with both base lookup forms exercised. Keep the index warm
    // but disable the verified object/header caches to isolate cold planning.
    let middle = target;
    let target = blob(b"hello!!");
    let full = full_hello();
    let middle_offset = 12 + full.len() as u64;
    let ref_entry = ref_delta(base);
    let target_offset = middle_offset + ref_entry.len() as u64;
    let ofs_entry = ofs_delta(ref_entry.len(), 6, 7);
    let idx = root.write(
        "prepared-chain",
        &[(base, full), (middle, ref_entry), (target, ofs_entry)],
    );
    let open = |control: &Control, reuse: bool, fault_offset| {
        let packs = RangePackSet::new(
            Source {
                pack: std::fs::read(idx.with_extension("pack")).unwrap(),
                index: std::fs::read(&idx).unwrap(),
                reads: &reads,
                target_offset: fault_offset,
                target_fault: &target_fault,
                discards: &discards,
            },
            SnapshotIdentity {
                source: b"counted-synthetic-range".to_vec(),
                generation: b"two".to_vec(),
                object_hash: gix_hash::Kind::Sha1,
            },
            budget.clone(),
            limits,
            DecoderOptions {
                cache_slots: 0,
                cache_bytes: 0,
                max_cache_entry_bytes: 0,
                header_slots: 0,
                ..acceleration()
            },
            control,
        )
        .unwrap();
        let packs = if reuse {
            packs.with_prepared_reads()
        } else {
            packs
        };
        assert!(packs.locate(&target, control).unwrap().is_some());
        reads.borrow_mut().clear();
        packs
    };
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    for (reuse, expected_reads) in [(false, [5, 5, 8]), (true, [5, 0, 3])] {
        let packs = open(&control, reuse, target_offset);
        let base_charge = budget.used();
        let mut elapsed = [Duration::ZERO; 3];
        let mut pending_bytes = 0;
        for (attempt, expected) in expected_reads.into_iter().enumerate() {
            reads.borrow_mut().clear();
            let started = Instant::now();
            if attempt < 2 {
                let header = packs.header(&target, &control).unwrap().unwrap();
                elapsed[attempt] = started.elapsed();
                assert_eq!(header.kind, gix_object::Kind::Blob);
                assert_eq!(header.size, 7);
                let charged = budget.used() - base_charge;
                if attempt == 0 {
                    pending_bytes = charged;
                    assert_eq!(pending_bytes > 0, reuse);
                } else {
                    assert_eq!(charged, pending_bytes, "no second plan allocation retained");
                }
            } else {
                let value = packs
                    .verified_object(&target, &control, &budget, limits)
                    .unwrap()
                    .unwrap();
                elapsed[attempt] = started.elapsed();
                assert_eq!(value.id(), target.as_ref());
                assert_eq!(value.as_slice(), b"hello!!");
            }
            assert_eq!(
                reads.borrow().len(),
                expected,
                "reuse={reuse}, attempt={attempt}"
            );
        }
        eprintln!(
            "prepared={reuse}: range reads={expected_reads:?}, elapsed={elapsed:?}, pending backing bytes={pending_bytes}"
        );
        assert_eq!(
            budget.used(),
            base_charge,
            "consumed witness must release its charge"
        );
    }

    for (limit, message) in [
        (
            ReadLimits {
                max_delta_depth: 1,
                ..limits
            },
            "delta depth limit exceeded",
        ),
        (
            ReadLimits {
                max_decode_bytes: 29,
                ..limits
            },
            "delta decoded-byte budget exceeded",
        ),
    ] {
        let packs = open(&control, true, target_offset);
        let base_charge = budget.used();
        packs.header(&target, &control).unwrap().unwrap();
        reads.borrow_mut().clear();
        assert!(
            matches!(packs.verified_object(&target, &control, &budget, limit),
            Err(err) if err.to_string().contains(message))
        );
        assert!(
            reads.borrow().is_empty(),
            "reject the complete plan before decode"
        );
        assert_eq!(budget.used(), base_charge);
    }

    // Same physical header and instruction length, but the result or base
    // would exceed or contradict the plan. Never open the base in this case.
    for data in [[6, 12, 0x90, 6, 0x90, 6], [5, 7, 0x90, 5, 0x90, 2]] {
        let packs = open(&control, true, target_offset);
        let base_charge = budget.used();
        packs.header(&target, &control).unwrap().unwrap();
        let planned = reads.borrow().len();
        target_fault.set(PayloadFault::ChangedSizes(data));
        let tight = ReadLimits {
            max_decode_bytes: 30,
            ..limits
        };
        let error = packs
            .verified_object(&target, &control, &budget, tight)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "immutable range-backed delta sizes changed"
        );
        assert_eq!(&reads.borrow()[planned..], &[target_offset]);
        assert_eq!(budget.used(), base_charge);
        target_fault.set(PayloadFault::None);
    }

    // Fault either the target or an intermediate frame after preparation.
    for (fault_offset, fault, message) in [
        (
            target_offset,
            PayloadFault::ReadError,
            "synthetic source read failed",
        ),
        (
            target_offset,
            PayloadFault::ChangedHeader,
            "immutable range-backed entry header changed",
        ),
        (
            middle_offset,
            PayloadFault::ChangedHeader,
            "immutable range-backed entry header changed",
        ),
    ] {
        let packs = open(&control, true, fault_offset);
        let base_charge = budget.used();
        packs.header(&target, &control).unwrap().unwrap();
        target_fault.set(fault);
        assert!(
            matches!(packs.verified_object(&target, &control, &budget, limits),
            Err(err) if err.to_string() == message)
        );
        assert_eq!(budget.used(), base_charge);
        target_fault.set(PayloadFault::None);
    }

    {
        let packs = open(&control, true, target_offset);
        packs.header(&target, &control).unwrap().unwrap();
        packs.header(&middle, &control).unwrap().unwrap();
        reads.borrow_mut().clear();
        packs.header(&target, &control).unwrap().unwrap();
        assert_eq!(reads.borrow().len(), 5, "only one chain is retained");
        reads.borrow_mut().clear();
        let other_request = Control::new(control.deadline());
        packs.header(&target, &other_request).unwrap().unwrap();
        assert_eq!(
            reads.borrow().len(),
            5,
            "different control cannot reuse a plan"
        );
    }

    let packs = open(&control, true, target_offset);
    let base_charge = budget.used();
    packs.header(&target, &control).unwrap().unwrap();
    reads.borrow_mut().clear();
    control.cancel();
    assert!(
        matches!(packs.verified_object(&target, &control, &budget, limits),
        Err(err) if err.downcast_ref::<git_rs_core::StopReason>() == Some(&git_rs_core::StopReason::Cancelled))
    );
    assert!(reads.borrow().is_empty());
    assert_eq!(budget.used(), base_charge);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

struct SlicePack<'a, F> {
    pack: &'a [u8],
    index: &'a [u8],
    after_read: F,
}

impl<F: Fn(u64, &mut [u8], &Control)> git_rs_core::pack::ranges::PackSource for SlicePack<'_, F> {
    fn pack_count(&self) -> usize {
        1
    }
    fn pack_size(&self, _: usize) -> CoreResult<u64> {
        Ok(self.pack.len() as u64)
    }
    fn pack_hash(&self, _: usize) -> CoreResult<gix_hash::ObjectId> {
        Ok(gix_hash::ObjectId::from_bytes_or_panic(
            &self.pack[self.pack.len() - 20..],
        ))
    }
    fn pack_digest(&self, _: usize) -> CoreResult<[u8; 32]> {
        use sha2::{Digest, Sha256};
        Ok(Sha256::digest(self.pack).into())
    }
    fn index(
        &self,
        _: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> CoreResult<git_rs_core::CapacityBuffer> {
        let mut bytes = budget.buffer(self.index.len())?;
        bytes.resize_controlled(self.index.len(), 0, control)?;
        bytes.as_mut_slice().copy_from_slice(self.index);
        Ok(bytes)
    }
    fn read_exact(
        &self,
        _: usize,
        offset: u64,
        output: &mut [u8],
        control: &Control,
        _: &CapacityBudget,
    ) -> CoreResult<()> {
        control.check()?;
        let start = usize::try_from(offset)?;
        output.copy_from_slice(&self.pack[start..start + output.len()]);
        (self.after_read)(offset, output, control);
        Ok(())
    }
}

// Pack/index pairs in catalog lookup order, including independently encoded
// copies of one OID in distinct packs. Reopen writer output without the inputs.
struct TestCatalog(Vec<(Vec<u8>, Vec<u8>)>);

impl TestCatalog {
    fn from_files(paths: &[std::path::PathBuf]) -> CoreResult<Self> {
        let mut pairs = Vec::new();
        for path in paths {
            pairs.push((
                std::fs::read(path.with_extension("pack"))?,
                std::fs::read(path)?,
            ));
        }
        Ok(Self(pairs))
    }

    fn open(
        self,
        control: &Control,
        budget: &CapacityBudget,
        source_limits: ReadLimits,
        session_limits: ReadLimits,
        options: DecoderOptions,
    ) -> CoreResult<git_rs_core::SnapshotSession<git_rs_core::pack::ranges::RangePackSet<Self>>>
    {
        let identity = git_rs_core::SnapshotIdentity {
            source: b"test-catalog".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        };
        let provider = git_rs_core::pack::ranges::RangePackSet::new(
            self,
            identity.clone(),
            budget.clone(),
            source_limits,
            options,
            control,
        )?;
        git_rs_core::SnapshotSession::open(
            provider,
            &identity,
            control.clone(),
            budget.clone(),
            session_limits,
        )
    }
}

impl git_rs_core::pack::ranges::PackSource for TestCatalog {
    fn pack_count(&self) -> usize {
        self.0.len()
    }
    fn pack_size(&self, pack: usize) -> CoreResult<u64> {
        Ok(self.0[pack].0.len() as u64)
    }
    fn pack_hash(&self, pack: usize) -> CoreResult<gix_hash::ObjectId> {
        let bytes = &self.0[pack].0;
        Ok(checksum(&bytes[..bytes.len() - 20]))
    }
    fn pack_digest(&self, pack: usize) -> CoreResult<[u8; 32]> {
        use sha2::{Digest, Sha256};
        Ok(Sha256::digest(&self.0[pack].0).into())
    }
    fn index(
        &self,
        pack: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> CoreResult<git_rs_core::CapacityBuffer> {
        let bytes = &self.0[pack].1;
        let mut out = budget.buffer(bytes.len())?;
        out.extend_controlled(bytes, bytes.len(), control)?;
        Ok(out)
    }
    fn read_exact(
        &self,
        pack: usize,
        offset: u64,
        output: &mut [u8],
        control: &Control,
        _: &CapacityBudget,
    ) -> CoreResult<()> {
        control.check()?;
        let start = usize::try_from(offset)?;
        output.copy_from_slice(&self.0[pack].0[start..start + output.len()]);
        Ok(())
    }
}

#[test]
fn a_bad_cached_ref_can_be_repaired_even_at_the_depth_boundary() -> CoreResult<()> {
    use git_rs_core::pack::ranges::{PackSource, RangePackSet};
    use git_rs_core::{SnapshotIdentity, VerifiedObjectProvider};
    use gix_hash::ObjectId;
    use std::cell::Cell;

    struct Ranges {
        files: TestCatalog,
        bad_ref: Cell<Option<ObjectId>>,
    }
    impl PackSource for Ranges {
        fn pack_count(&self) -> usize {
            self.files.pack_count()
        }
        fn pack_size(&self, pack: usize) -> CoreResult<u64> {
            self.files.pack_size(pack)
        }
        fn pack_hash(&self, pack: usize) -> CoreResult<ObjectId> {
            self.files.pack_hash(pack)
        }
        fn pack_digest(&self, pack: usize) -> CoreResult<[u8; 32]> {
            self.files.pack_digest(pack)
        }
        fn index(
            &self,
            pack: usize,
            control: &Control,
            budget: &CapacityBudget,
        ) -> CoreResult<git_rs_core::CapacityBuffer> {
            self.files.index(pack, control, budget)
        }
        fn discard_cached(&self, pack: usize) {
            if pack == 1 {
                self.bad_ref.set(None);
            }
        }
        fn read_exact(
            &self,
            pack: usize,
            offset: u64,
            out: &mut [u8],
            control: &Control,
            budget: &CapacityBudget,
        ) -> CoreResult<()> {
            self.files.read_exact(pack, offset, out, control, budget)?;
            if pack == 1
                && offset == 12
                && let Some(id) = self.bad_ref.get()
            {
                out[1..21].copy_from_slice(id.as_slice());
            }
            Ok(())
        }
    }

    let dir = Directory::new();
    let [base, parent, tip] = [blob(b"hello"), blob(b"hello!"), blob(b"hello!!")];
    let mut delta = vec![0x76];
    delta.extend_from_slice(parent.as_slice());
    delta.extend(compressed(&[6, 7, 0x90, 6, 1, b'!']));
    let paths = [
        dir.write("tip", &[(tip, delta)]),
        dir.write("parent", &[(parent, ref_delta(base))]),
        dir.write("base", &[(base, full_hello())]),
    ];
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(4 << 20);
    let limits = ReadLimits::default();
    let provider = RangePackSet::new(
        Ranges {
            files: TestCatalog::from_files(&paths)?,
            bad_ref: Cell::new(Some(tip)),
        },
        SnapshotIdentity {
            source: b"cached-ref".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        },
        budget.clone(),
        limits,
        acceleration(),
        &control,
    )?;
    let shallow = ReadLimits {
        max_delta_depth: 1,
        ..limits
    };
    assert!(
        matches!(provider.verified_object(&tip, &control, &budget, shallow),
        Err(e) if e.to_string().contains("cycle"))
    );
    assert_eq!(
        provider
            .verified_object(&tip, &control, &budget, limits)?
            .unwrap()
            .as_slice(),
        b"hello!!"
    );
    Ok(())
}

#[test]
fn multi_pack_probes_preserve_first_copy_and_require_an_exact_id() -> CoreResult<()> {
    let dir = Directory::new();
    let entries: Vec<_> = (0u32..1031)
        .rev()
        .map(|n| {
            let data = n.to_le_bytes();
            (blob(&data), full_blob(&data))
        })
        .collect();
    let paths = [
        dir.write("empty", &[]),
        dir.write("early", &entries[..513]),
        dir.write("all", &entries),
    ];
    let budget = CapacityBudget::new(8 << 20);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits::default();
    let session = TestCatalog::from_files(&paths)?.open(
        &control,
        &budget,
        limits,
        limits,
        DecoderOptions::default(),
    )?;
    for (i, (id, _)) in entries.iter().enumerate() {
        let location = session.pack_location(id)?.unwrap();
        assert_eq!(location.pack, if i < 513 { 1 } else { 2 });
        assert!(session.in_authenticated_packs(id, [2])?);
        let mut other: [u8; 20] = id.as_slice().try_into()?;
        other[19] ^= 1;
        assert!(
            session
                .pack_location(&gix_hash::ObjectId::from(other))?
                .is_none()
        );
    }
    drop(session);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn retained_pack_membership_survives_a_duplicate_in_the_compacted_subset() -> CoreResult<()> {
    let dir = Directory::new();
    let [a, b, c] = [blob(b"a"), blob(b"b"), blob(b"c")];
    let budget = CapacityBudget::new(8 << 20);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let source = TestCatalog::from_files(&[
        dir.write("incremental", &[(a, full_blob(b"a")), (b, full_blob(b"b"))]),
        dir.write("retained", &[(a, full_blob(b"a")), (c, full_blob(b"c"))]),
    ])?
    .open(
        &control,
        &budget,
        ReadLimits::default(),
        ReadLimits::default(),
        DecoderOptions::default(),
    )?;
    let nested = std::iter::once_with(|| source.pack_location(&a).unwrap().unwrap().pack);
    assert!(source.in_authenticated_packs(&a, nested)?);
    assert_eq!(source.pack_location(&a)?.unwrap().pack, 0);
    assert!(source.in_authenticated_packs(&a, [1])?);
    assert!(!source.in_authenticated_packs(&b, [1])?);
    assert!(source.in_authenticated_packs(&a, [2]).is_err());
    let selected = source.catalog_objects_except(&[1].into())?;
    assert_eq!(selected.iter().collect::<Vec<_>>(), [b]);
    Ok(())
}

#[test]
fn compaction_cannot_rebind_a_delta_to_a_retained_duplicate() -> CoreResult<()> {
    let dir = Directory::new();
    let [a, b, c] = [blob(b"hello"), blob(b"hello!"), blob(b"hello!!")];
    let full = full_hello();
    let delta = ofs_delta(full.len(), 5, 6);
    let retained = dir.write("retained", &[(a, full), (b, delta)]);
    let full = full_blob(b"hello!");
    let delta = ofs_delta(full.len(), 6, 7);
    let replaced = dir.write("replaced", &[(b, full), (c, delta)]);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let budget = CapacityBudget::new(8 << 20);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let open = |catalog: TestCatalog| {
        catalog.open(&control, &budget, limits, limits, DecoderOptions::default())
    };
    let source = open(TestCatalog::from_files(&[replaced, retained.clone()])?)?;
    let selected = source.catalog_objects_except(&[1].into())?;
    let mut pack = Vec::new();
    let mut index = Vec::new();
    source
        .write_pack(&selected, &mut pack, Default::default())?
        .write_index(&mut index)?;
    // The retained encoding of B would exceed the depth limit under REF(B).
    // Check both possible post-swap catalog orders and all physical IDs.
    for pos in [0, 1] {
        let mut catalog = TestCatalog::from_files(std::slice::from_ref(&retained))?;
        catalog.0.insert(pos, (pack.clone(), index.clone()));
        let restored = open(catalog)?;
        for id in [a, b, c] {
            assert_eq!(
                restored.verified_object(&id)?.unwrap().as_slice(),
                source.verified_object(&id)?.unwrap().as_slice()
            );
        }
    }
    Ok(())
}

#[test]
fn retaining_a_ref_pack_cannot_make_its_own_descendant_unreadable() -> CoreResult<()> {
    for depth in [2, 64] {
        let dir = Directory::new();
        let mut bytes = b"hello".to_vec();
        let mut chain = vec![(blob(&bytes), full_hello())];
        for _ in 0..depth {
            let n = u8::try_from(bytes.len())?;
            let mut delta = vec![0x76];
            delta.extend_from_slice(chain.last().unwrap().0.as_slice());
            delta.extend(compressed(&[n, n + 1, 0x90, n, 1, b'!']));
            bytes.push(b'!');
            chain.push((blob(&bytes), delta));
        }
        let retained = dir.write("retained", &chain);
        let parent = chain[depth - 1].0;
        let child = chain[depth].0;
        let prefix = &bytes[..bytes.len() - 1];
        let winner = dir.write("winner", &[(parent, full_blob(prefix))]);
        let control = Control::new(Instant::now() + Duration::from_secs(10));
        let budget = CapacityBudget::new(8 << 20);
        let open = |catalog: TestCatalog, max_delta_depth| {
            let limits = ReadLimits {
                max_delta_depth,
                ..ReadLimits::default()
            };
            catalog.open(&control, &budget, limits, limits, DecoderOptions::default())
        };
        let inputs = [winner, retained.clone()];
        // Both the parent's retained chain and the child's old chain fit,
        // but the child needs one more step after the full parent is removed.
        let tight = open(TestCatalog::from_files(&inputs)?, depth - 1)?;
        assert_eq!(tight.verified_object(&child)?.unwrap().as_slice(), bytes);
        assert!(tight.catalog_objects_except(&[1].into()).is_err());
        drop(tight);

        let source = open(TestCatalog::from_files(&inputs)?, depth)?;
        let selected = source.catalog_objects_except(&[1].into())?;
        assert!(selected.is_empty());
        let mut pack = Vec::new();
        let mut index = Vec::new();
        source
            .write_pack(&selected, &mut pack, Default::default())?
            .write_index(&mut index)?;
        for pos in [0, 1] {
            let mut catalog = TestCatalog::from_files(std::slice::from_ref(&retained))?;
            catalog.0.insert(pos, (pack.clone(), index.clone()));
            let restored = open(catalog, depth)?;
            assert_eq!(
                restored.verified_object(&parent)?.unwrap().as_slice(),
                prefix
            );
            assert_eq!(restored.verified_object(&child)?.unwrap().as_slice(), bytes);
        }
    }
    Ok(())
}

#[test]
fn output_ofs_conversion_does_not_splice_duplicate_base_chains() -> CoreResult<()> {
    fn shorten(distance: usize, size: u8) -> Vec<u8> {
        let mut entry = vec![0x64, u8::try_from(distance).unwrap()];
        entry.extend(compressed(&[size, size - 1, 0x90, size - 1]));
        entry
    }

    let dir = Directory::new();
    let [a, b, c] = [blob(b"hello!"), blob(b"hello"), blob(b"hello!!")];
    let full_a = full_blob(b"hello!");
    let full_c = full_blob(b"hello!!");
    // P1 has A full and B OFS(A). P0's first-match A is REF(B) (cycle),
    // OFS(C) (depth 2, not 1), or a full duplicate safe for direct reuse.
    let c_to_a = shorten(full_c.len(), 7);
    for (first, depth, reusable) in [
        (vec![(a, ref_delta(b))], 2, false),
        (vec![(c, full_c), (a, c_to_a)], 1, false),
        (vec![(a, full_a.clone())], 1, true),
    ] {
        let second = [(a, full_a.clone()), (b, shorten(full_a.len(), 6))];
        let limits = ReadLimits {
            max_delta_depth: depth,
            ..ReadLimits::default()
        };
        let budget = CapacityBudget::new(8 << 20);
        let control = Control::new(Instant::now() + Duration::from_secs(10));
        let open = |catalog: TestCatalog| {
            catalog.open(&control, &budget, limits, limits, DecoderOptions::default())
        };
        let source = open(TestCatalog::from_files(&[
            dir.write("first", &first),
            dir.write("second", &second),
        ])?)?;
        let selection = source.catalog_objects()?;
        assert_eq!(selection.len(), first.len() + 1);
        let mut pack = Vec::new();
        let mut manifest = source.write_pack(&selection, &mut pack, Default::default())?;
        if reusable {
            let start = 12 + full_a.len();
            assert_eq!(pack[start], 0x74, "REF with four instruction bytes");
            assert_eq!(&pack[start + 1..start + 21], a.as_slice());
        }
        let mut index = Vec::new();
        manifest.write_index(&mut index)?;
        // Reverse the tag roots so the LIFO selection produces this same pack.
        // Read back its envelope, then verify every body using only its index.
        let names = [b"refs/tags/a", b"refs/tags/b", b"refs/tags/c"];
        let mut refs: Vec<_> = selection
            .iter()
            .zip(names)
            .map(|(id, name)| (name.as_slice(), id))
            .collect();
        refs.reverse();
        let mut bundle = Vec::new();
        source
            .export_bundle(refs, b"refs/heads/main", &mut bundle)?
            .verify(&mut bundle.as_slice())?;
        assert!(bundle.ends_with(&pack));
        let restored = open(TestCatalog(vec![(pack, index)]))?;
        for id in selection.iter() {
            let original = source.verified_object(&id)?.unwrap();
            let output = restored.verified_object(&id)?.unwrap();
            assert_eq!(output.as_slice(), original.as_slice());
        }
        drop((source, selection, manifest, restored));
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

#[test]
fn duplicate_delta_does_not_increase_compacted_expansion() -> CoreResult<()> {
    let dir = Directory::new();
    let full = full_blob(b"abcd");
    let x = full_blob(b"abcdX");
    let y = ofs_delta_with_suffix(full.len(), 4, 5, b'Y');
    let z = replace_fifth_byte(y.len(), b'Z');
    let shared = blob(b"abcdY");
    let target = blob(b"abcdZ");
    let other_y = replace_fifth_byte(x.len(), b'Y');
    let first = dir.write("first", &[(blob(b"abcdX"), x), (shared, other_y)]);
    let second = dir.write("second", &[(blob(b"abcd"), full), (shared, y), (target, z)]);
    let winner = dir.write("winner", &[(shared, full_blob(b"abcdY"))]);
    let unrelated = dir.write("unrelated", &[(blob(b"xyz"), full_blob(b"xyz"))]);
    let catalog = TestCatalog::from_files(&[winner, first.clone(), second.clone(), unrelated])?;
    // Both chains need 22 bytes of workspace. The source expands to 26
    // (4+6+5+6+5); using the first Y instead would require 27 after compaction.
    let limits = ReadLimits {
        max_decode_bytes: 26,
        ..ReadLimits::default()
    };
    let budget = CapacityBudget::new(8 << 20);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    // At 25 bytes Z can only be transferred as a delta. Dropping the full
    // Y would leave two retained copies: the first fits decoding on its own,
    // but is more expensive than the physical base of Z in the second pack.
    let tight = ReadLimits {
        max_decode_bytes: 25,
        ..limits
    };
    let before = catalog.open(&control, &budget, tight, tight, DecoderOptions::default())?;
    let transfer = before.select_objects([shared, target], None, &[])?;
    before.write_pack(&transfer, &mut Vec::new(), Default::default())?;
    assert!(before.catalog_objects_except(&[1, 2].into()).is_err());
    drop((before, transfer));
    let open = |catalog: TestCatalog| {
        catalog.open(&control, &budget, limits, limits, DecoderOptions::default())
    };
    let source = open(TestCatalog::from_files(&[first, second])?)?;
    let selected = source.catalog_objects()?;
    assert_eq!(
        source.verified_object(&target)?.unwrap().as_slice(),
        b"abcdZ"
    );
    let mut pack = Vec::new();
    let mut index = Vec::new();
    source
        .write_pack(&selected, &mut pack, Default::default())?
        .write_index(&mut index)?;
    let restored = open(TestCatalog(vec![(pack, index)]))?;
    for id in selected.iter() {
        assert_eq!(
            restored.verified_object(&id)?.unwrap().as_slice(),
            source.verified_object(&id)?.unwrap().as_slice()
        );
    }
    Ok(())
}

fn replace_fifth_byte(distance: usize, suffix: u8) -> Vec<u8> {
    let mut entry = vec![0x66, u8::try_from(distance).unwrap()];
    entry.extend(compressed(&[5, 5, 0x90, 4, 1, suffix]));
    entry
}

#[test]
fn duplicate_delta_outside_selection_does_not_constrain_a_full_write() -> CoreResult<()> {
    let dir = Directory::new();
    let full = full_blob(b"abcd");
    let x = ofs_delta_with_suffix(full.len(), 4, 5, b'X');
    let y = replace_fifth_byte(x.len(), b'Y');
    let shared = blob(b"abcdY");
    let first = dir.write(
        "deep",
        &[(blob(b"abcd"), full), (blob(b"abcdX"), x), (shared, y)],
    );
    let full = full_blob(b"abcdY");
    let z = replace_fifth_byte(full.len(), b'Z');
    let target = blob(b"abcdZ");
    let second = dir.write("shallow", &[(shared, full), (target, z)]);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let budget = CapacityBudget::new(8 << 20);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let open = |catalog: TestCatalog| {
        catalog.open(&control, &budget, limits, limits, DecoderOptions::default())
    };
    let source = open(TestCatalog::from_files(&[first, second])?)?;
    let selected = source.select_objects([target], None, &[])?;
    assert!(!selected.contains(&shared));
    let mut pack = Vec::new();
    let mut index = Vec::new();
    source
        .write_pack(&selected, &mut pack, Default::default())?
        .write_index(&mut index)?;
    let restored = open(TestCatalog(vec![(pack, index)]))?;
    assert_eq!(
        restored.verified_object(&target)?.unwrap().as_slice(),
        b"abcdZ"
    );
    Ok(())
}

#[test]
fn duplicate_delta_with_the_same_chain_preserves_transfer_only_reuse() -> CoreResult<()> {
    let dir = Directory::new();
    let [a, b, c] = [blob(b"hello"), blob(b"hello!"), blob(b"hello!!")];
    let full = full_hello();
    let first = ofs_delta(full.len(), 5, 6);
    let next = ofs_delta(first.len(), 6, 7);
    let entries = [(a, full), (b, first), (c, next)];
    let short = dir.write("short", &entries[..2]);
    let long = dir.write("long", &entries);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(8 << 20);
    // Both B encodings have the same plan. C fits transfer (26) but not
    // reconstruction (30), so falling back would reject a complete pack.
    let limits = ReadLimits {
        max_decode_bytes: 26,
        max_delta_depth: 2,
        ..ReadLimits::default()
    };
    let write = |paths: &[std::path::PathBuf]| -> CoreResult<Vec<u8>> {
        let session = TestCatalog::from_files(paths)?.open(
            &control,
            &budget,
            limits,
            limits,
            DecoderOptions::default(),
        )?;
        let selected = session.select_objects([a, b, c], None, &[])?;
        let mut output = Vec::new();
        session.write_pack(&selected, &mut output, Default::default())?;
        Ok(output)
    };
    let expected = write(std::slice::from_ref(&long))?;
    assert_eq!(write(&[short, long.clone()])?, expected);
    let duplicate = dir.write("full", &[(c, full_blob(b"hello!!"))]);
    for (paths, retained) in [
        ([long.clone(), duplicate.clone()], 0),
        ([duplicate, long], 1),
    ] {
        let source = TestCatalog::from_files(&paths)?.open(
            &control,
            &budget,
            limits,
            limits,
            DecoderOptions::default(),
        )?;
        let selection = source.catalog_objects_except(&[retained].into());
        if retained == 0 {
            // C is already transfer-only. No second encoding is needed.
            let mut output = Vec::new();
            let selected = selection?;
            assert!(selected.is_empty());
            let mut index = Vec::new();
            source
                .write_pack(&selected, &mut output, Default::default())?
                .write_index(&mut index)?;
            let restored = TestCatalog(vec![(output, index)]).open(
                &control,
                &budget,
                limits,
                limits,
                DecoderOptions::default(),
            )?;
            assert!(restored.catalog_objects()?.is_empty());
        } else {
            // The currently selected full C must not become transfer-only.
            assert!(selection.is_err());
            assert_eq!(source.verified_object(&c)?.unwrap().as_slice(), b"hello!!");
        }
    }
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn packed_receive_rechecks_leaf_plans_for_the_semantic_session() -> CoreResult<()> {
    use git_rs_core::receive::{
        CommandBatch, CommandLimits, ReceiveLimits, ReceiveSession, RefSnapshot,
        packed::{InventoryFailure, PackRanges, Packed},
    };
    use git_rs_core::{CapacityReservation, SnapshotIdentity, SnapshotSession};
    use std::sync::Mutex;

    struct DecoderBudget(Mutex<(usize, CapacityReservation)>);
    impl gix_pack::memory::Budget for DecoderBudget {
        fn acquire(&self, bytes: usize) -> gix_error::Result {
            let mut state = self.0.lock().unwrap();
            let total = state.0.checked_add(bytes).unwrap();
            state
                .1
                .resize(total)
                .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))?;
            state.0 = total;
            Ok(())
        }
        fn release(&self, bytes: usize) {
            let mut state = self.0.lock().unwrap();
            let total = state.0.checked_sub(bytes).unwrap();
            state.1.resize(total).unwrap();
            state.0 = total;
        }
    }
    struct Input(Vec<u8>);
    impl PackRanges for Input {
        fn size(&self) -> u64 {
            self.0.len() as u64
        }
        fn read_exact(&self, offset: u64, out: &mut [u8], control: &Control) -> CoreResult<()> {
            control.check()?;
            let start = usize::try_from(offset)?;
            out.copy_from_slice(&self.0[start..start + out.len()]);
            Ok(())
        }
    }
    struct Empty;
    impl RefSnapshot for Empty {
        fn ref_oid(&self, _: &[u8]) -> Option<gix_hash::ObjectId> {
            None
        }
    }

    let mut bytes = gix_pack::data::header::encode(gix_pack::data::Version::V2, 3).to_vec();
    let full = full_hello();
    let first = ofs_delta(full.len(), 5, 6);
    let second = ofs_delta(first.len(), 6, 7);
    bytes.extend(full);
    bytes.extend(first);
    bytes.extend(second);
    bytes.extend_from_slice(checksum(&bytes).as_slice());
    let input = Input(bytes);
    let identity = SnapshotIdentity {
        source: b"packed-session".to_vec(),
        generation: b"one".to_vec(),
        object_hash: gix_hash::Kind::Sha1,
    };
    let budget = CapacityBudget::new(8 << 20);
    let decoder = DecoderBudget(Mutex::new((0, budget.reservation(0)?)));
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let receive = ReceiveLimits::default();
    let mut wire = Vec::new();
    let zero = gix_hash::ObjectId::null(gix_hash::Kind::Sha1);
    let tip = blob(b"hello!!");
    gix_packetline::blocking_io::encode::data_to_write(
        format!("{zero} {tip} refs/tags/bytes\0").as_bytes(),
        &mut wire,
    )?;
    gix_packetline::blocking_io::encode::flush_to_write(&mut wire)?;
    for staged in [false, true] {
        let packed = if staged {
            Packed::open_ranges(
                &input,
                &identity,
                &control,
                &budget,
                &decoder,
                ReadLimits::default(),
                receive,
                |_| {},
            )?
        } else {
            Packed::open_forest(
                &input.0,
                &identity,
                &control,
                &budget,
                &decoder,
                ReadLimits::default(),
                receive,
                |_| {},
            )?
        };
        let inventory = packed.statistics();
        let steady = budget.used();
        // 5 + 6 + 6 + 6 + 7 = 30 expanded bytes; workspace is only 2*7 + 12.
        for (size, depth, workspace, failure) in [
            (4, 2, 26, Some(InventoryFailure::ObjectBytes)),
            (6, 2, 26, Some(InventoryFailure::ObjectBytes)),
            (7, 1, 26, Some(InventoryFailure::ChainDepth)),
            (7, 2, 25, Some(InventoryFailure::ChainWorkspace)),
            (7, 2, 26, None),
        ] {
            let limits = ReadLimits {
                max_object_bytes: size,
                max_delta_depth: depth,
                max_decode_bytes: workspace,
                ..ReadLimits::default()
            };
            let snapshot =
                SnapshotSession::open(&packed, &identity, control.clone(), budget.clone(), limits)?;
            let commands = CommandBatch::read(
                &mut wire.as_slice(),
                &control,
                budget.clone(),
                CommandLimits::default(),
            )?;
            if let Some(expected) = failure {
                let probe = snapshot.select_objects([tip], None, &[]).err().unwrap();
                let read = snapshot.object(&tip).unwrap_err();
                for error in [probe, read] {
                    assert_eq!(error.downcast_ref::<InventoryFailure>(), Some(&expected));
                }
            } else {
                assert_eq!(snapshot.select_objects([tip], None, &[])?.len(), 1);
            }
            let result = ReceiveSession::new(snapshot, receive)?.run_packed(commands, &Empty);
            if let Some(expected) = failure {
                let error = result
                    .err()
                    .expect("inventory success is not session admission");
                assert_eq!(error.downcast_ref::<InventoryFailure>(), Some(&expected));
            } else {
                assert_eq!(result?.incoming_objects(), 3);
            }
            assert_eq!(packed.statistics(), inventory, "no second blob decode");
            assert_eq!(budget.used(), steady);
        }
        drop(packed);
        assert_eq!(budget.used(), 0);
    }

    // Only the tree is named by a command. Its typed edge must not excuse
    // an already-completed blob from the narrower depth policy either.
    let mut tree = b"100644 file\0".to_vec();
    tree.extend_from_slice(tip.as_slice());
    let tree_id = gix_object::compute_hash(gix_hash::Kind::Sha1, gix_object::Kind::Tree, &tree)?;
    let mut bytes = input.0;
    bytes.truncate(bytes.len() - 20);
    bytes[8..12].copy_from_slice(&4u32.to_be_bytes());
    gix_pack::data::entry::Header::Tree.write_to(tree.len() as u64, &mut bytes)?;
    bytes.extend(compressed(&tree));
    bytes.extend_from_slice(checksum(&bytes).as_slice());
    wire.clear();
    gix_packetline::blocking_io::encode::data_to_write(
        format!("{zero} {tree_id} refs/tags/tree\0").as_bytes(),
        &mut wire,
    )?;
    gix_packetline::blocking_io::encode::flush_to_write(&mut wire)?;
    // The in-memory decoder reserves the file's allocation limit when the
    // semantic walk first reads the tree. Fit that reservation in this fixture.
    let tree_limits = ReadLimits {
        max_decode_bytes: 4096,
        ..ReadLimits::default()
    };
    let packed = Packed::open_forest(
        &bytes,
        &identity,
        &control,
        &budget,
        &decoder,
        tree_limits,
        receive,
        |_| {},
    )?;
    for depth in [1, 2] {
        let snapshot = SnapshotSession::open(
            &packed,
            &identity,
            control.clone(),
            budget.clone(),
            ReadLimits {
                max_delta_depth: depth,
                ..tree_limits
            },
        )?;
        let commands = CommandBatch::read(
            &mut wire.as_slice(),
            &control,
            budget.clone(),
            CommandLimits::default(),
        )?;
        let result = ReceiveSession::new(snapshot, receive)?.run_packed(commands, &Empty);
        if depth == 1 {
            assert_eq!(
                result.err().unwrap().downcast_ref::<InventoryFailure>(),
                Some(&InventoryFailure::ChainDepth)
            );
        } else {
            assert_eq!(result?.incoming_objects(), 4);
        }
    }
    drop(packed);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn verbatim_pack_and_bundle_fit_without_a_deflate_workspace() -> CoreResult<()> {
    let dir = Directory::new();
    let id = blob(b"hello");
    let path = dir.write("verbatim", &[(id, full_hello())]);
    let expected = std::fs::read(path.with_extension("pack"))?;
    let budget = CapacityBudget::new(512 << 10);
    let session = TestCatalog::from_files(&[path])?.open(
        &Control::new(Instant::now() + Duration::from_secs(10)),
        &budget,
        ReadLimits::default(),
        ReadLimits::default(),
        DecoderOptions::default(),
    )?;
    let selection = session.select_objects([id], None, &[])?;
    let mut pack = Vec::new();
    session.write_pack(&selection, &mut pack, Default::default())?;
    assert_eq!(pack, expected);
    let mut bundle = Vec::new();
    let manifest = session.export_bundle(
        [(b"refs/tags/contents".as_slice(), id)],
        b"refs/heads/main",
        &mut bundle,
    )?;
    manifest.verify(&mut bundle.as_slice())?;
    assert!(bundle.ends_with(&expected));
    drop((manifest, selection, session));
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn range_transfer_reuses_complete_chains_but_bounds_reconstruction() -> CoreResult<()> {
    use git_rs_core::pack::ranges::RangePackSet;
    use git_rs_core::{SnapshotIdentity, SnapshotSession};

    let dir = Directory::new();
    let [base, middle, tip] = [blob(b"hello"), blob(b"hello!"), blob(b"hello!!")];
    let first = ref_delta(base);
    let last = ofs_delta(first.len(), 6, 7);
    let idx = dir.write(
        "transfer",
        &[
            (base, full_hello()),
            (middle, first.clone()),
            (tip, last.clone()),
        ],
    );
    let pack = std::fs::read(idx.with_extension("pack"))?;
    let index = std::fs::read(idx)?;
    let budget = CapacityBudget::new(8 << 20);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let identity = SnapshotIdentity {
        source: b"transfer".to_vec(),
        generation: b"one".to_vec(),
        object_hash: gix_hash::Kind::Sha1,
    };
    let pack_size = pack.len();
    let open_at = |limits, session_limits, corrupt| {
        let provider = RangePackSet::new(
            SlicePack {
                pack: &pack,
                index: &index,
                after_read: move |offset, bytes: &mut [u8], _: &Control| {
                    if corrupt && offset == 0 && bytes.len() == pack_size {
                        bytes[15] ^= 1;
                    }
                },
            },
            identity.clone(),
            budget.clone(),
            limits,
            acceleration(),
            &control,
        )?;
        SnapshotSession::open(
            provider.with_prepared_reads(),
            &identity,
            control.clone(),
            budget.clone(),
            session_limits,
        )
    };
    let open = |limits, corrupt| open_at(limits, limits, corrupt);
    // Expanded = 5 + 6 + 6 + 6 + 7 = 30. Workspace = 2 * 7 + 12 = 26.
    let limits = ReadLimits {
        max_decode_bytes: 29,
        ..ReadLimits::default()
    };
    let session = open(limits, false)?;
    let all = [base, middle, tip];
    let selected = session.select_objects(all, None, &[])?;
    let mut output = Vec::new();
    let written = session.write_pack(&selected, &mut output, Default::default())?;
    assert!(!written.all_entries_full());
    let mut expected = pack[..12].to_vec();
    expected.push(0x76); // OFS -> REF; the base appears later in the output.
    expected.extend_from_slice(middle.as_slice());
    expected.extend_from_slice(&last[2..]);
    expected.extend(first);
    expected.extend(full_hello());
    expected.extend_from_slice(checksum(&expected).as_slice());
    assert_eq!(output, expected);

    // The source is admitted more broadly than this particular session. A
    // transfer is still legal at the workspace limit despite expansion of 30.
    let tighter = open_at(
        ReadLimits::default(),
        ReadLimits {
            max_object_bytes: 7,
            max_delta_depth: 2,
            max_decode_bytes: 26,
            ..limits
        },
        false,
    )?;
    assert_eq!(tighter.select_objects(all, None, &[])?.len(), 3);
    let mut transferred = Vec::new();
    tighter.write_pack(&selected, &mut transferred, Default::default())?;
    assert_eq!(transferred, expected);
    drop(tighter);

    let mut bundle = Vec::new();
    let refs = [
        (b"refs/tags/a".as_slice(), base),
        (b"refs/tags/b".as_slice(), middle),
        (b"refs/tags/c".as_slice(), tip),
    ];
    let manifest = session.export_bundle(refs, b"refs/heads/main", &mut bundle)?;
    manifest.verify(&mut bundle.as_slice())?;
    assert!(bundle.ends_with(&expected));

    // Include a have so negotiation also walks the visible refs. A tag on a
    // blob must not turn it into a common commit or require decoding it.
    use git_rs_core::upload::{UploadSession, Version};
    let mut upload =
        UploadSession::new(open(limits, false)?, refs, b"refs/heads/main", Version::V0)?;
    let mut request = String::new();
    for id in all {
        request.push_str(&format!("0032want {id}\n"));
    }
    request.push_str(&format!("00000032have {tip}\n0009done\n"));
    let mut response = Vec::new();
    upload.run(&mut request.as_bytes(), &mut response, true)?;
    assert_eq!(
        response.strip_prefix(b"0008NAK\n"),
        Some(expected.as_slice())
    );

    // Limit the complete pack, not pkt-lines, sideband headers or ACKs. Even a
    // one-byte deficit in the final checksum must fail the transfer.
    let mut v2 = String::from("0012command=fetch\n0001");
    for id in all {
        v2.push_str(&format!("0032want {id}\n"));
    }
    v2.push_str("0009done\n0000");
    for (version, wire) in [(Version::V0, &request), (Version::V2, &v2)] {
        let run = |max_output_bytes| -> CoreResult<Vec<u8>> {
            let mut upload =
                UploadSession::new(open(limits, false)?, refs, b"refs/heads/main", version)?
                    .with_pack_limits(git_rs_core::write_pack::PackWriteLimits {
                        max_output_bytes,
                    })?;
            let mut out = Vec::new();
            upload.run(&mut wire.as_bytes(), &mut out, true)?;
            Ok(out)
        };
        let exact = expected.len() as u64;
        let output = run(exact)?;
        if version == Version::V0 {
            assert_eq!(output, response);
        } else {
            assert!(output.ends_with(b"0000"));
        }
        assert!(
            run(exact - 1)
                .unwrap_err()
                .to_string()
                .contains("byte limit")
        );
    }

    // A common base cannot be referenced by a standalone pack. Materialize
    // the middle if it fits, but never silently emit a thin pack for the tip.
    let common = session.select_objects([base], None, &[])?;
    let full = session.write_pack(&common, &mut Vec::new(), Default::default())?;
    assert!(full.all_entries_full());
    let subset = session.select_objects(all, Some(&common), &[])?;
    let mut partial = Vec::new();
    session.write_pack(&subset, &mut partial, Default::default())?;
    assert_eq!(&partial[8..12], &2u32.to_be_bytes());
    assert_eq!(partial[12 + 21 + last.len() - 2], 0x36);
    let common = session.select_objects([middle, base], None, &[])?;
    let subset = session.select_objects(all, Some(&common), &[])?;
    let error = "delta decoded-byte budget exceeded";
    let result = session.write_pack(&subset, &mut Vec::new(), Default::default());
    assert!(matches!(result, Err(e) if e.to_string() == error));
    assert!(matches!(session.header(&tip), Err(e) if e.to_string() == error));
    assert!(matches!(session.object(&tip), Err(e) if e.to_string() == error));

    let broken = open(limits, true)?;
    let catalog = broken.catalog_objects()?;
    let result = broken.write_pack(&catalog, &mut Vec::new(), Default::default());
    assert!(matches!(result, Err(e) if e.to_string().contains("pack digest mismatch")));
    for strict in [
        ReadLimits {
            max_decode_bytes: 25,
            ..limits
        },
        ReadLimits {
            max_delta_depth: 1,
            ..limits
        },
        ReadLimits {
            max_object_bytes: 6,
            ..limits
        },
    ] {
        let bounded = open(strict, false)?;
        assert!(bounded.select_objects(all, None, &[]).is_err());
        assert!(
            bounded
                .write_pack(&catalog, &mut Vec::new(), Default::default())
                .is_err()
        );
        // Same immutable catalog, but the provider's original limits would
        // allow the whole chain. Both selection and a forwarded selection
        // must independently obey the new session's physical limits.
        let session = open_at(ReadLimits::default(), strict, false)?;
        let probe = session.select_objects(all, None, &[]).err().unwrap();
        let mut output = Vec::new();
        let writer = session
            .write_pack(&selected, &mut output, Default::default())
            .err()
            .unwrap();
        assert_eq!(probe.to_string(), writer.to_string());
        assert_eq!(output.len(), 12, "no bytes of the first, oversized tip");
    }
    Ok(())
}

#[test]
fn transfer_checks_crossing_entries_and_the_final_partial_range() -> CoreResult<()> {
    use git_rs_core::pack::ranges::RangePackSet;
    use git_rs_core::{SnapshotIdentity, SnapshotSession};
    use std::cell::Cell;

    let dir = Directory::new();
    // A small first entry, a multi-range body, then a short final entry.
    let large: Vec<_> = (0..65_536u64)
        .flat_map(|n| n.wrapping_mul(0x9e3779b97f4a7c15).to_le_bytes())
        .collect();
    let entries = [
        (blob(b"hello"), full_hello()),
        (blob(&large), compressed_full_blob(&large)),
        (blob(b"last"), full_blob(b"last")),
    ];
    let idx = dir.write("crossing", &entries);
    let pack = std::fs::read(idx.with_extension("pack"))?;
    let index = std::fs::read(idx)?;
    let identity = SnapshotIdentity {
        source: b"crossing".to_vec(),
        generation: b"one".to_vec(),
        object_hash: gix_hash::Kind::Sha1,
    };
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(8 << 20);
    for corrupt in [None, Some(pack.len() / 2), Some(pack.len() - 24)] {
        let scanned = Cell::new(false);
        let source = SlicePack {
            pack: &pack,
            index: &index,
            after_read: |offset, bytes: &mut [u8], _: &Control| {
                let start = offset as usize;
                if scanned.get() {
                    if let Some(at) = corrupt
                        && (start..start + bytes.len()).contains(&at)
                    {
                        bytes[at - start] ^= 1;
                    }
                } else if start + bytes.len() == pack.len() && start == 0 {
                    scanned.set(true);
                }
            },
        };
        let limits = ReadLimits::default();
        let provider = RangePackSet::new(
            source,
            identity.clone(),
            budget.clone(),
            limits,
            acceleration(),
            &control,
        )?;
        let session =
            SnapshotSession::open(provider, &identity, control.clone(), budget.clone(), limits)?;
        let selected = session.select_objects(entries.iter().rev().map(|e| e.0), None, &[])?;
        let mut output = Vec::new();
        let result = session.write_pack(&selected, &mut output, Default::default());
        if let Some(at) = corrupt {
            assert!(matches!(result, Err(e) if e.to_string().contains("range changed")));
            assert!(output.len() < at);
        } else {
            result?;
            assert_eq!(output, pack);
        }
    }
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn shared_index_reuses_offsets_but_checks_each_physical_pack() -> CoreResult<()> {
    use git_rs_core::pack::ranges::{PackSource, RangePackSet, SharedIndex};
    use git_rs_core::{CapacityBuffer, SnapshotIdentity, VerifiedObjectProvider};

    struct Input<'a> {
        pack: &'a [u8],
        index: Arc<SharedIndex>,
        hash: gix_hash::ObjectId,
    }
    impl PackSource for Input<'_> {
        fn pack_count(&self) -> usize {
            1
        }
        fn pack_size(&self, _: usize) -> CoreResult<u64> {
            Ok(self.pack.len() as u64)
        }
        fn pack_hash(&self, _: usize) -> CoreResult<gix_hash::ObjectId> {
            Ok(self.hash)
        }
        fn pack_digest(&self, _: usize) -> CoreResult<[u8; 32]> {
            use sha2::{Digest, Sha256};
            Ok(Sha256::digest(self.pack).into())
        }
        fn shared_index(&self, _: usize, _: &Control) -> CoreResult<Option<Arc<SharedIndex>>> {
            Ok(Some(self.index.clone()))
        }
        fn index(&self, _: usize, _: &Control, _: &CapacityBudget) -> CoreResult<CapacityBuffer> {
            panic!("expected a pinned index")
        }
        fn read_exact(
            &self,
            _: usize,
            offset: u64,
            output: &mut [u8],
            control: &Control,
            _: &CapacityBudget,
        ) -> CoreResult<()> {
            control.check()?;
            let pos = offset as usize;
            output.copy_from_slice(&self.pack[pos..pos + output.len()]);
            Ok(())
        }
    }
    let dir = Directory::new();
    let target = blob(b"hello");
    let idx = dir.write(
        "memo",
        &[(target, full_hello()), (blob(b"hello!"), ref_delta(target))],
    );
    let pack = std::fs::read(idx.with_extension("pack"))?;
    let hash = checksum(&pack[..pack.len() - 20]);
    let bytes = std::fs::read(idx)?;
    let cache = CapacityBudget::new(1 << 20);
    let mut buffer = cache.buffer(bytes.len())?;
    buffer.extend_from_slice(&bytes)?;
    let index = SharedIndex::new(Arc::new(buffer), &cache).unwrap();
    let initial = cache.used();
    let job = CapacityBudget::new(8 << 20);
    let read_limited = |pack: &[u8], hash, max_index_objects| -> CoreResult<()> {
        let control = Control::new(Instant::now() + Duration::from_secs(5));
        let limits = ReadLimits::default();
        let packs = RangePackSet::new_with_index_limit(
            Input {
                pack,
                index: index.clone(),
                hash,
            },
            SnapshotIdentity {
                source: b"synthetic".to_vec(),
                generation: vec![1],
                object_hash: gix_hash::Kind::Sha1,
            },
            job.clone(),
            limits,
            max_index_objects,
            acceleration(),
            &control,
        )?;
        let object = packs
            .verified_object(&target, &control, &job, limits)?
            .unwrap();
        assert_eq!(object.as_slice(), b"hello");
        Ok(())
    };
    let read = |pack: &[u8], hash| read_limited(pack, hash, 2);
    assert!(read_limited(&pack, hash, 1).is_err());
    let mut wrong = pack.clone();
    *wrong.last_mut().unwrap() ^= 1;
    assert!(read(&wrong, hash).is_err());
    assert_eq!(cache.used(), initial, "failed validation must not fill");
    let pressure = cache.reservation((1 << 20) - initial)?;
    read(&pack, hash)?; // No room to retain offsets: a private parse still works.
    drop(pressure);
    assert_eq!(cache.used(), initial);
    read(&pack, hash)?;
    let retained = cache.used();
    assert!(retained > initial);
    assert!(read_limited(&pack, hash, 1).is_err());
    assert_eq!(job.used(), 0);
    assert!(read(&wrong, hash).is_err());
    assert!(read(&pack, target).is_err());
    assert!(read(&pack[..pack.len() - 1], hash).is_err());
    let mut damaged = pack.clone();
    damaged[11] ^= 1;
    assert!(read(&damaged, hash).is_err());
    let mut damaged = pack.clone();
    damaged[16] ^= 1;
    assert!(read(&damaged, hash).is_err());
    read(&pack, hash)?;
    assert_eq!(cache.used(), retained);
    drop(index);
    assert_eq!((cache.used(), job.used()), (0, 0));
    Ok(())
}

#[test]
fn sibling_revisions_reuse_the_verified_base_without_protecting_it_from_pressure() -> CoreResult<()>
{
    use git_rs_core::pack::ranges::RangePackSet;
    use git_rs_core::{SnapshotIdentity, VerifiedObjectProvider};

    let dir = Directory::new();
    let mut entries = vec![(blob(b"hello"), full_hello())];
    let mut distance = entries[0].1.len();
    for suffix in b'1'..=b'5' {
        let delta = ofs_delta_with_suffix(distance, 5, 6, suffix);
        distance += delta.len();
        entries.push((blob(&[b'h', b'e', b'l', b'l', b'o', suffix]), delta));
    }
    let path = dir.write("sibling-chain", &entries);
    let pack = std::fs::read(path.with_extension("pack"))?;
    let index = std::fs::read(path)?;
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits::default();
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    for (slots, bytes, decodes) in [(3, 32, 6), (6, 17, 6), (1, 32, 10), (6, 6, 10)] {
        let packs = RangePackSet::new(
            SlicePack {
                pack: &pack,
                index: &index,
                after_read: |_, _: &mut [u8], _: &Control| {},
            },
            SnapshotIdentity {
                source: b"siblings".to_vec(),
                generation: b"one".to_vec(),
                object_hash: gix_hash::Kind::Sha1,
            },
            budget.clone(),
            limits,
            DecoderOptions {
                cache_slots: slots,
                cache_bytes: bytes,
                max_cache_entry_bytes: bytes.min(16),
                ..Default::default()
            },
            &control,
        )?
        .with_prepared_reads();
        if slots == 1 || bytes == 6 {
            // A hot base must remain evictable when the cache fits one object.
            drop(packs.verified_object(&entries[0].0, &control, &budget, limits)?);
        }
        for (i, (id, _)) in entries.iter().enumerate().skip(1) {
            let child = packs
                .verified_object(id, &control, &budget, limits)?
                .unwrap();
            assert_eq!(child.as_slice(), format!("hello{i}").as_bytes());
            let hit = packs
                .verified_object(id, &control, &budget, limits)?
                .unwrap();
            assert_eq!(child.as_slice().as_ptr(), hit.as_slice().as_ptr());
            assert!(packs.cache_stats(&control)?.entry_bytes <= bytes);
        }
        let stats = packs.cache_stats(&control)?;
        assert_eq!(stats.decodes, decodes);
        drop(packs);
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

#[test]
fn range_cache_transfers_adjacent_deltas_and_preserves_copy_contract() {
    use git_rs_core::pack::ranges::RangePackSet;
    use git_rs_core::{SnapshotIdentity, VerifiedObjectProvider};
    use std::cell::Cell;

    fn varint(mut size: usize, out: &mut Vec<u8>) {
        while size >= 128 {
            out.push((size as u8 & 127) | 128);
            size >>= 7;
        }
        out.push(size as u8);
    }

    // A small stored full entry followed by six REF deltas doubling its bytes
    // via two identical COPY commands. The last adjacent pair is 1 and 2 MiB.
    let mut body = vec![b'a'; 32 * 1024];
    let mut full = vec![0xb0]; // blob type, continuation, low size nibble zero
    varint(body.len() >> 4, &mut full);
    full.extend_from_slice(&compressed(&body));
    let mut entries = vec![(blob(&body), full)];
    for _ in 0..6 {
        let size = body.len();
        let mut instructions = Vec::new();
        varint(size, &mut instructions);
        varint(size * 2, &mut instructions);
        // COPY from offset zero, with the upper two size bytes present.
        for _ in 0..2 {
            instructions.extend_from_slice(&[0xe0, (size >> 8) as u8, (size >> 16) as u8]);
        }
        assert!(instructions.len() < 16);
        let mut entry = vec![0x70 | instructions.len() as u8];
        entry.extend_from_slice(entries.last().unwrap().0.as_slice());
        entry.extend_from_slice(&compressed(&instructions));
        body.resize(size * 2, b'a');
        entries.push((blob(&body), entry));
    }
    let root = Directory::new();
    let idx = root.write("range-transfer", &entries);
    let pack = std::fs::read(idx.with_extension("pack")).unwrap();
    let index = std::fs::read(idx).unwrap();
    let reads = Cell::new(0);
    let stop_next_read = Cell::new(false);
    let control = Control::new(Instant::now() + Duration::from_secs(15));
    const BUDGET: usize = 16 * 1024 * 1024;
    let budget = CapacityBudget::new(BUDGET);
    let limits = ReadLimits::default();
    let open = |cache_bytes| {
        RangePackSet::new(
            SlicePack {
                pack: &pack,
                index: &index,
                after_read: |_, _: &mut [u8], control: &Control| {
                    reads.set(reads.get() + 1);
                    if stop_next_read.replace(false) {
                        control.cancel();
                    }
                },
            },
            SnapshotIdentity {
                source: b"range-transfer".to_vec(),
                generation: b"one".to_vec(),
                object_hash: gix_hash::Kind::Sha1,
            },
            budget.clone(),
            limits,
            DecoderOptions {
                cache_slots: 1,
                cache_bytes,
                max_cache_entry_bytes: cache_bytes,
                ..Default::default()
            },
            &control,
        )
        .unwrap()
        .with_prepared_reads()
    };
    let parent = entries[5].0;
    let target = entries[6].0;
    let packs = open(body.len());
    let started = Instant::now();
    let parent_pin = packs
        .verified_object(&parent, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(parent_pin.as_slice(), &body[..body.len() / 2]);
    let parent_stats = packs.cache_stats(&control).unwrap();
    assert_eq!((parent_stats.decodes, parent_stats.pinned_entries), (6, 1));

    let before_header = reads.get();
    packs.header(&target, &control).unwrap().unwrap();
    assert_eq!(
        reads.get() - before_header,
        2,
        "only the target header and delta sizes"
    );
    let before = reads.get();
    let refused = packs
        .verified_object(&target, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(refused.as_slice(), body.as_slice());
    let refusal_reads = reads.get() - before;
    assert_eq!(refusal_reads, 1, "only the target payload needs reading");
    assert_eq!(packs.cache_stats(&control).unwrap().decodes, 7);
    assert_eq!(
        packs.cache_stats(&control).unwrap().entry_bytes,
        parent_pin.capacity()
    );
    let original = refused.as_slice().as_ptr();
    let pressure = budget.reservation(BUDGET - budget.used()).unwrap();
    let owned = refused.into_object(&control, &budget).unwrap();
    assert_eq!(
        owned.data.as_slice().as_ptr(),
        original,
        "admission loss preserves owned backing"
    );
    drop((owned, pressure, parent_pin));

    let cold = packs
        .verified_object(&target, &control, &budget, limits)
        .unwrap()
        .unwrap();
    let cold_ptr = cold.as_slice().as_ptr();
    let cold_stats = packs.cache_stats(&control).unwrap();
    assert_eq!(
        (
            cold_stats.decodes,
            cold_stats.pinned_entries,
            cold_stats.entry_bytes
        ),
        (8, 1, cold.capacity())
    );
    let before = reads.get();
    let hit = packs
        .verified_object(&target, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(
        hit.as_slice().as_ptr(),
        cold_ptr,
        "cold result is the indexed allocation"
    );
    let strict = ReadLimits {
        max_delta_depth: 5,
        ..limits
    };
    assert!(
        packs
            .verified_object(&target, &control, &budget, strict)
            .is_err()
    );
    assert_eq!(
        reads.get(),
        before,
        "warm hit and strict rejection do not read payload"
    );
    let copy = hit.into_object(&control, &budget).unwrap();
    assert_ne!(copy.data.as_slice().as_ptr(), cold_ptr);
    assert_eq!(copy.data.as_slice(), body.as_slice());
    drop(copy);

    let pressure = budget.reservation(BUDGET - budget.used()).unwrap();
    let recovered = cold.into_object(&control, &budget).unwrap();
    assert_eq!(recovered.data.as_slice().as_ptr(), cold_ptr);
    assert_eq!(packs.cache_stats(&control).unwrap().entry_bytes, 0);
    drop((recovered, pressure));

    let stop = Control::new(control.deadline());
    packs.header(&target, &stop).unwrap().unwrap();
    let before = packs.cache_stats(&control).unwrap();
    stop_next_read.set(true);
    assert!(
        packs
            .verified_object(&target, &stop, &budget, limits)
            .is_err()
    );
    let after = packs.cache_stats(&control).unwrap();
    assert_eq!((after.decodes, after.entries), (before.decodes, 0));

    let final_pin = packs
        .verified_object(&target, &control, &budget, limits)
        .unwrap()
        .unwrap();
    let final_stats = packs.cache_stats(&control).unwrap();
    eprintln!(
        "range transfer: {final_stats:?}, physical reads={}, refusal payload reads={refusal_reads}, elapsed={:?}",
        reads.get(),
        started.elapsed()
    );
    drop(packs);
    assert_eq!(final_pin.as_slice(), body.as_slice());
    assert!(budget.used() >= final_pin.capacity());
    drop(final_pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn range_verification_journal_only_reuses_exact_physical_inputs() {
    use git_rs_core::pack::ranges::RangePackSet;
    use git_rs_core::{SnapshotIdentity, VerifiedObjectProvider};
    use gix_hash::ObjectId;
    use std::cell::Cell;

    // Distinct blob contents, same exact entry length and index CRC, both
    // with valid zlib framing. The substitute is not the original Git OID.
    let original = [0x31, 0x19, 0x9e, 0x95, 0x20, 0xaf, 0x12, 0xb6];
    let alternate = [0x23, 0x98, 0x13, 0x94, 0x85, 0x35, 0x8b, 0xdb];
    let full = |bytes: &[u8]| [vec![0x38], compressed(bytes)].concat();
    let original_entry = full(&original);
    let alternate_entry = full(&alternate);
    assert_eq!(original_entry.len(), alternate_entry.len());
    assert_eq!(
        crc32fast::hash(&original_entry),
        crc32fast::hash(&alternate_entry)
    );
    let base = blob(&original);
    let other_base = blob(&alternate);
    let child_bytes = [original.as_slice(), b"!"].concat();
    let child = blob(&child_bytes);
    let sibling_bytes = [original.as_slice(), b"."].concat();
    let sibling = blob(&sibling_bytes);
    let wrong_child = blob(&[original.as_slice(), b"?"].concat());
    let delta = |base: ObjectId, suffix| {
        [
            vec![0x76],
            base.as_slice().to_vec(),
            compressed(&[8, 9, 0x90, 8, 1, suffix]),
        ]
        .concat()
    };
    let entries = [
        (base, original_entry),
        (child, delta(base, b'!')),
        (sibling, delta(base, b'.')),
        (other_base, alternate_entry.clone()),
        (wrong_child, delta(other_base, b'?')),
    ];
    let dir = Directory::new();
    let path = dir.write("journal", &entries);
    let pack = std::fs::read(path.with_extension("pack")).unwrap();
    let v1 = std::fs::read(path).unwrap();
    let mut index = b"\xfftOc\x00\x00\x00\x02".to_vec();
    index.extend_from_slice(&v1[..1024]);
    let mut sorted = Vec::new();
    let mut offset = 12u32;
    for (oid, entry) in &entries {
        sorted.push((*oid, crc32fast::hash(entry), offset));
        offset += entry.len() as u32;
    }
    sorted.sort_unstable_by_key(|row| row.0);
    for (oid, _, _) in &sorted {
        index.extend_from_slice(oid.as_slice());
    }
    for (_, crc, _) in &sorted {
        index.extend_from_slice(&crc.to_be_bytes());
    }
    for (_, _, offset) in &sorted {
        index.extend_from_slice(&offset.to_be_bytes());
    }
    index.extend_from_slice(&pack[pack.len() - 20..]);
    index.extend_from_slice(checksum(&index).as_slice());

    let mutated = Cell::new(false);
    let control = Control::new(Instant::now() + Duration::from_secs(20));
    let budget = CapacityBudget::new(96 * 1024 * 1024);
    let limits = ReadLimits::default();
    let open = || {
        RangePackSet::new(
            SlicePack {
                pack: &pack,
                index: &index,
                after_read: |offset, output: &mut [u8], _: &Control| {
                    if mutated.get() && offset == 12 && output.len() == alternate_entry.len() {
                        output.copy_from_slice(&alternate_entry);
                    }
                },
            },
            SnapshotIdentity {
                source: b"journal-fixture".to_vec(),
                generation: b"one".to_vec(),
                object_hash: gix_hash::Kind::Sha1,
            },
            budget.clone(),
            limits,
            DecoderOptions {
                cache_slots: 1,
                cache_bytes: 64,
                max_cache_entry_bytes: 64,
                ..Default::default()
            },
            &control,
        )
        .unwrap()
        .with_verification_journal(&control)
        .unwrap()
    };
    // Two requested leaf blobs share one base but there is just one cache slot.
    // The streaming producer should read both exact bodies with only one
    // decode of their common base, and a direct read should still hit that base.
    for (streamed, want) in [(false, 4), (true, 3)] {
        let packs = if streamed {
            open().with_streamed_blobs()
        } else {
            open()
        };
        for (oid, bytes) in [(child, &child_bytes), (sibling, &sibling_bytes)] {
            let value = packs
                .verified_object(&oid, &control, &budget, limits)
                .unwrap()
                .unwrap();
            assert_eq!(value.id(), oid.as_ref());
            assert_eq!(value.as_slice(), bytes.as_slice());
        }
        let before = packs.cache_stats(&control).unwrap().decodes;
        assert_eq!(
            before, want,
            "streamed={streamed}: shared-base decode count"
        );
        if streamed {
            let value = packs
                .object(&base, &control, &budget, limits)
                .unwrap()
                .unwrap();
            assert_eq!(value.data.as_slice(), original);
            assert_eq!(packs.cache_stats(&control).unwrap().decodes, before);
        }
    }
    assert_eq!(budget.used(), 0);
    let packs = open();
    let read = |id: &ObjectId| {
        packs
            .verified_object(id, &control, &budget, limits)
            .map(|v| v.unwrap())
    };
    assert_eq!(read(&child).unwrap().as_slice(), child_bytes);
    let first = packs.verification_stats();
    assert_eq!(
        (first.sha1_calls, first.journal_records, first.journal_hits),
        (2, 2, 0)
    );
    drop(read(&other_base).unwrap()); // evicts the child; its base was already evicted
    assert_eq!(read(&child).unwrap().as_slice(), child_bytes);
    let replay = packs.verification_stats();
    assert_eq!(
        (
            replay.sha1_calls,
            replay.journal_records,
            replay.journal_hits
        ),
        (3, 3, 2)
    );
    assert_eq!(replay.avoided_sha1_bytes, first.sha1_bytes);
    let strict = ReadLimits {
        max_decode_bytes: 22,
        ..limits
    }; // 8 + 6 + 9 = 23
    assert!(
        packs
            .verified_object(&child, &control, &budget, strict)
            .is_err()
    );
    assert_eq!(packs.verification_stats().sha1_calls, replay.sha1_calls);
    assert!(
        read(&wrong_child)
            .unwrap_err()
            .to_string()
            .contains("physical pack object hash mismatch")
    );
    drop(read(&other_base).unwrap());
    mutated.set(true);
    let before_mutation = packs.verification_stats();
    assert!(
        read(&child)
            .unwrap_err()
            .to_string()
            .contains("physical pack object hash mismatch")
    );
    let rejected = packs.verification_stats();
    assert_eq!(
        rejected.journal_mismatches,
        before_mutation.journal_mismatches + 1
    );
    assert_eq!(rejected.sha1_calls, before_mutation.sha1_calls + 1);
    assert_eq!(rejected.journal_hits, before_mutation.journal_hits);
    assert_eq!(rejected.journal_records, before_mutation.journal_records);
    drop(packs);
    let first_corrupt = open();
    assert!(
        first_corrupt
            .verified_object(&child, &control, &budget, limits)
            .is_err()
    );
    let stats = first_corrupt.verification_stats();
    assert_eq!(
        (stats.sha1_calls, stats.journal_records, stats.journal_hits),
        (1, 0, 0)
    );
    control.cancel();
    assert!(
        first_corrupt
            .verified_object(&child, &control, &budget, limits)
            .is_err()
    );
    assert_eq!(
        first_corrupt.verification_stats().sha1_calls,
        stats.sha1_calls
    );
    eprintln!("journal first={first:?} replay={replay:?} rejected={rejected:?}");
    drop(first_corrupt);
    assert_eq!(budget.used(), 0);
}

#[test]
fn blob_journal_reserves_proofs_for_evicted_blob_chains() -> CoreResult<()> {
    use git_rs_core::pack::ranges::RangePackSet;
    use git_rs_core::{SnapshotIdentity, StopReason, VerifiedObjectProvider};
    use gix_object::Kind;
    use std::cell::Cell;

    let dir = Directory::new();
    let base = blob(b"hello");
    let child = blob(b"hello!");
    // Only physical verification is under test. Give metadata frames the
    // same payloads as the blobs, including a delta with an inherited kind.
    fn metadata(kind: Kind, bytes: &[u8]) -> gix_hash::ObjectId {
        gix_object::compute_hash(gix_hash::Kind::Sha1, kind, bytes).unwrap()
    }
    let tree = metadata(Kind::Tree, b"hello");
    let commit = metadata(Kind::Commit, b"hello");
    let next = metadata(Kind::Commit, b"hello!");
    let wrong = metadata(Kind::Tree, b"other");
    let tree_entry = [vec![0x25], compressed(b"hello")].concat();
    let path = dir.write(
        "blob-journal",
        &[
            (base, full_hello()),
            (child, ref_delta(base)),
            (tree, tree_entry.clone()),
            (commit, [vec![0x15], compressed(b"hello")].concat()),
            (next, ref_delta(commit)),
            (wrong, tree_entry),
        ],
    );
    let pack = std::fs::read(path.with_extension("pack"))?;
    let index = std::fs::read(path)?;
    let changed = full_blob(b"other");
    let mutate = Cell::new(false);
    let control = Control::new(Instant::now() + Duration::from_secs(20));
    let budget = CapacityBudget::new(96 * 1024 * 1024);
    let limits = ReadLimits::default();
    let packs = RangePackSet::new(
        SlicePack {
            pack: &pack,
            index: &index,
            after_read: |offset, output: &mut [u8], _: &Control| {
                if mutate.get() && offset == 12 && output.len() == changed.len() {
                    output.copy_from_slice(&changed);
                }
            },
        },
        SnapshotIdentity {
            source: b"blob-journal".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        },
        budget.clone(),
        limits,
        DecoderOptions {
            cache_slots: 1,
            cache_bytes: 64,
            max_cache_entry_bytes: 64,
            ..Default::default()
        },
        &control,
    )?
    .with_verification_journal(&control)?;
    let read = |packs: &RangePackSet<_>, id: &gix_hash::ObjectId| {
        packs
            .verified_object(id, &control, &budget, limits)
            .map(|value| value.unwrap())
    };
    assert_eq!(read(&packs, &tree)?.header().kind, Kind::Tree);
    let initial = packs.verification_stats();
    assert_eq!(initial.journal_records, 1);
    let packs = packs.with_blob_verification_journal(&control)?;
    assert_eq!(read(&packs, &next)?.as_slice(), b"hello!");
    assert_eq!(read(&packs, &tree)?.as_slice(), b"hello");
    let stats = packs.verification_stats();
    assert_eq!(stats.journal_records, initial.journal_records);
    assert_eq!(stats.journal_hits, 0);
    assert_eq!(stats.unrecorded_sha1_calls, 3);
    assert_eq!(stats.sha256_bytes, initial.sha256_bytes);
    assert!(
        read(&packs, &wrong)
            .unwrap_err()
            .to_string()
            .contains("physical pack object hash mismatch")
    );

    assert_eq!(read(&packs, &child)?.as_slice(), b"hello!");
    assert_eq!(read(&packs, &tree)?.as_slice(), b"hello"); // evict child
    let before = packs.verification_stats();
    assert_eq!(before.journal_records, initial.journal_records + 2);
    let foreign_budget = CapacityBudget::new(96 * 1024 * 1024);
    assert!(
        packs
            .verified_object(&child, &control, &foreign_budget, limits)
            .is_err()
    );
    let strict = ReadLimits {
        max_decode_bytes: 16, // 5 + 6 + 6 required
        ..limits
    };
    assert!(
        packs
            .verified_object(&child, &control, &budget, strict)
            .is_err()
    );
    assert_eq!(read(&packs, &child)?.as_slice(), b"hello!");
    let replay = packs.verification_stats();
    assert_eq!(replay.journal_hits, 2);
    assert_eq!(replay.sha1_calls, before.sha1_calls);
    drop(read(&packs, &tree)?);
    mutate.set(true);
    assert!(
        read(&packs, &child)
            .unwrap_err()
            .to_string()
            .contains("physical pack object hash mismatch")
    );
    assert_eq!(packs.verification_stats().journal_mismatches, 1);
    mutate.set(false);
    let other = Control::new(control.deadline());
    control.cancel();
    assert!(matches!(
        read(&packs, &child),
        Err(err) if err.downcast_ref::<StopReason>() == Some(&StopReason::Cancelled)
    ));
    let before = packs.verification_stats();
    assert_eq!(
        packs
            .verified_object(&child, &other, &budget, limits)?
            .unwrap()
            .as_slice(),
        b"hello!"
    );
    assert_eq!(packs.verification_stats().sha1_calls, before.sha1_calls + 2);
    assert_eq!(packs.verification_stats().journal_hits, replay.journal_hits);
    drop(packs);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn invalid_delta_identity_is_never_published_even_with_a_verified_warm_base() {
    let root = Directory::new();
    let base = blob(b"hello");
    let wrong = blob(b"hello?");
    let one = root.write("verified-base", &[(base, full_hello())]);
    // The maintained decoder produces hello!, not the identity claimed here.
    let two = root.write("wrong-delta-id", &[(wrong, ref_delta(base))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached([one, two], &control, &budget, limits, acceleration());
    drop(packs.decode(&base, &control, &budget, limits).unwrap());
    let pin = packs
        .cached_object(&base, &control, limits)
        .unwrap()
        .unwrap();
    for _ in 0..2 {
        assert!(
            packs
                .header(&wrong, &control, &budget, limits)
                .unwrap_err()
                .to_string()
                .contains("hash mismatch")
        );
        assert!(
            packs
                .decode(&wrong, &control, &budget, limits)
                .unwrap_err()
                .to_string()
                .contains("hash mismatch")
        );
        assert!(
            packs
                .cached_object(&wrong, &control, limits)
                .unwrap()
                .is_none()
        );
        assert_eq!(pin.as_slice(), b"hello");
        let stats = packs.cache_stats(&control).unwrap();
        assert_eq!(
            stats.entries, 1,
            "failed identity must not publish a cache entry"
        );
        assert_eq!(
            stats.header_entries, 1,
            "failed identity must not publish a header memo"
        );
    }
    control.cancel();
    assert!(packs.cached_object(&base, &control, limits).is_err());
    assert_eq!(pin.as_slice(), b"hello");
    drop(packs);
    assert!(budget.used() >= pin.capacity());
    drop(pin);
    assert_eq!(budget.used(), 0);
}

fn full_blob(bytes: &[u8]) -> Vec<u8> {
    let mut size = bytes.len();
    let mut first = 0x30 | (size & 15) as u8;
    size >>= 4;
    if size != 0 {
        first |= 0x80;
    }
    let mut entry = vec![first];
    while size != 0 {
        let mut byte = (size & 127) as u8;
        size >>= 7;
        if size != 0 {
            byte |= 0x80;
        }
        entry.push(byte);
    }
    entry.extend_from_slice(&compressed(bytes));
    entry
}

#[test]
fn complete_blame_moves_owned_and_pins_cached_physical_blobs_with_identical_porcelain() {
    use git_rs_core::objects::{Result, VerifiedObject};
    use git_rs_core::{
        BlameOptions, BlameRequest, Porcelain, SnapshotIdentity, SnapshotSession,
        VerifiedObjectProvider,
    };
    use gix_hash::{ObjectId, oid};
    use gix_object::{Header, Kind};

    struct Source {
        identity: SnapshotIdentity,
        packs: Arc<PackSet<()>>,
        budget: CapacityBudget,
        base: ObjectId,
        panic_base: Arc<AtomicBool>,
    }
    impl VerifiedObjectProvider for Source {
        fn identity(&self) -> &SnapshotIdentity {
            &self.identity
        }
        fn header(&self, id: &oid, control: &Control) -> Result<Option<Header>> {
            // The session's limit/budget identities are fixed by this fixture.
            self.packs.header(
                id,
                control,
                &self.budget,
                BlameOptions::default().read_limits(),
            )
        }
        fn object(
            &self,
            _: &oid,
            _: &Control,
            _: &CapacityBudget,
            _: ReadLimits,
        ) -> Result<Option<git_rs_core::Object>> {
            panic!("overridden verified_object must not fall back to mutable provider reads")
        }
        fn verified_object(
            &self,
            id: &oid,
            control: &Control,
            budget: &CapacityBudget,
            limits: ReadLimits,
        ) -> Result<Option<VerifiedObject>> {
            assert!(
                !(id == self.base.as_ref() && self.panic_base.load(Ordering::Relaxed)),
                "physical source panic while a cached opposite-side raw owner is live"
            );
            self.packs.decode_verified(id, control, budget, limits)
        }
    }
    struct MissMemo {
        stores: usize,
        packs: Option<Arc<PackSet<()>>>,
        control: Control,
    }
    impl git_rs_core::blame::memo::MappingMemo for MissMemo {
        fn load(
            &mut self,
            _: &git_rs_core::blame::memo::MappingKey,
            _: &mut [u8],
        ) -> std::result::Result<Option<usize>, git_rs_core::BlameError> {
            if let Some(packs) = &self.packs {
                assert_eq!(
                    packs.cache_stats(&self.control).unwrap().pinned_entries,
                    2,
                    "both physical raw blobs must remain pinned during read-only mapping, not copied into mutable objects"
                );
            }
            Ok(None)
        }
        fn completed(
            &mut self,
            _: &git_rs_core::blame::memo::MappingKey,
            _: &[u8],
        ) -> std::result::Result<(), git_rs_core::BlameError> {
            self.stores += 1;
            Ok(())
        }
    }
    struct CancelPinnedMemo {
        packs: Arc<PackSet<()>>,
        control: Control,
        observed_two_pins: bool,
    }
    impl git_rs_core::blame::memo::MappingMemo for CancelPinnedMemo {
        fn load(
            &mut self,
            _: &git_rs_core::blame::memo::MappingKey,
            _: &mut [u8],
        ) -> std::result::Result<Option<usize>, git_rs_core::BlameError> {
            assert_eq!(
                self.packs
                    .cache_stats(&self.control)
                    .unwrap()
                    .pinned_entries,
                2,
                "cancel only after both actual warmed raw owners are live"
            );
            self.observed_two_pins = true;
            self.control.cancel();
            // Exercise the public callback bridge's strict post-call check,
            // rather than manufacturing a stop error in the fixture itself.
            Ok(None)
        }
        fn completed(
            &mut self,
            _: &git_rs_core::blame::memo::MappingKey,
            _: &[u8],
        ) -> std::result::Result<(), git_rs_core::BlameError> {
            panic!("cancelled raw mapping cannot publish a completed unit")
        }
    }
    let root = Directory::new();
    let mut entries = Vec::new();
    let mut insert = |kind: Kind, bytes: Vec<u8>| -> ObjectId {
        let id = gix_object::compute_hash(gix_hash::Kind::Sha1, kind, &bytes).unwrap();
        let mut entry = full_blob(&bytes);
        let code = match kind {
            Kind::Commit => 1,
            Kind::Tree => 2,
            Kind::Blob => 3,
            Kind::Tag => 4,
        };
        entry[0] = (entry[0] & !0x70) | (code << 4);
        entries.push((id, entry));
        id
    };
    let base_blob = insert(Kind::Blob, b"one\ntwo\n".to_vec());
    let tip_blob = insert(Kind::Blob, b"one\nnew\n".to_vec());
    let mut commit = |blob: ObjectId, parent: Option<ObjectId>, time| {
        let mut tree = b"100644 file\0".to_vec();
        tree.extend_from_slice(blob.as_bytes());
        let tree = insert(Kind::Tree, tree);
        let parent = parent.map_or(String::new(), |id| format!("parent {id}\n"));
        insert(Kind::Commit, format!("tree {tree}\n{parent}author Example <example@example.test> {time} +0000\ncommitter Example <example@example.test> {time} +0000\n\nPhysical history\n").into_bytes())
    };
    let first = commit(base_blob, None, 1);
    let tip = commit(tip_blob, Some(first), 2);
    let index = root.write("raw-blame", &entries);
    let mut expected = None;
    for cached in [false, true] {
        for memoized in [false, true] {
            let budget = CapacityBudget::new(8 * 1024 * 1024);
            let control = Control::new(Instant::now() + Duration::from_secs(60));
            let limits = BlameOptions::default().read_limits();
            let packs = if cached {
                PackSet::open_with_options(
                    [index.clone()],
                    (),
                    gix_hash::Kind::Sha1,
                    &control,
                    limits,
                    DecoderOptions {
                        cache_slots: 16,
                        cache_bytes: 64 * 1024,
                        max_cache_entry_bytes: 64 * 1024,
                        header_slots: 16,
                        retained_workspace_bytes: 1024,
                    },
                    budget.clone(),
                )
            } else {
                PackSet::open([index.clone()], (), gix_hash::Kind::Sha1, &control, limits)
            }
            .unwrap();
            if cached {
                for (id, _) in &entries {
                    drop(
                        packs
                            .decode_verified(id, &control, &budget, limits)
                            .unwrap()
                            .expect("physical warm object"),
                    );
                }
            }
            let pin = if cached {
                Some(
                    packs
                        .cached_object(&base_blob, &control, limits)
                        .unwrap()
                        .expect("warm verified base pin"),
                )
            } else {
                None
            };
            if let Some(pin) = &pin {
                assert_eq!(pin.as_slice(), b"one\ntwo\n");
            }
            drop(pin);
            let before = packs.cache_stats(&control).unwrap();
            let packs = Arc::new(packs);
            let identity = SnapshotIdentity {
                source: b"physical-raw-blame".to_vec(),
                generation: b"one".to_vec(),
                object_hash: gix_hash::Kind::Sha1,
            };
            let panic_base = Arc::new(AtomicBool::new(false));
            let source = Source {
                identity: identity.clone(),
                packs: packs.clone(),
                budget: budget.clone(),
                base: base_blob,
                panic_base: panic_base.clone(),
            };
            let session =
                SnapshotSession::open(source, &identity, control.clone(), budget.clone(), limits)
                    .unwrap();
            let mut memo = MissMemo {
                stores: 0,
                packs: cached.then(|| packs.clone()),
                control: control.clone(),
            };
            let request = BlameRequest {
                commit: &tip,
                path: b"file",
            };
            let blame = if memoized {
                session.blame_complete_with_memo(
                    request,
                    &BlameOptions::default(),
                    git_rs_core::blame::memo::MemoryMappingRequest {
                        reuse: true,
                        memo: &mut memo,
                        boundary: None,
                    },
                )
            } else {
                session.blame_complete(request, &BlameOptions::default())
            }
            .unwrap();
            assert_eq!(blame.statistics().mapping.computations, 1);
            assert_eq!(memo.stores, usize::from(memoized));
            let after = packs.cache_stats(&control).unwrap();
            if cached {
                assert_eq!(
                    after.decodes, before.decodes,
                    "all physical bodies were served from verified immutable pins"
                );
                assert!(after.hits > before.hits);
                assert_eq!(
                    after.pinned_entries, 0,
                    "raw pins cannot escape through complete output"
                );
            }
            let body = Porcelain::encode_complete(
                &blame,
                &control,
                &budget,
                git_rs_core::blame::MAX_BODY_BYTES,
            )
            .unwrap();
            let bytes: Vec<_> = body.chunks().flatten().copied().collect();
            let text = std::str::from_utf8(&bytes).unwrap();
            let origins: Vec<_> = text
                .lines()
                .filter(|line| {
                    line.split(' ').next().is_some_and(|word| {
                        word.len() == 40 && word.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
                })
                .collect();
            assert_eq!(origins, [format!("{first} 1 1 1"), format!("{tip} 2 2 1")]);
            if let Some(expected) = &expected {
                assert_eq!(
                    &bytes, expected,
                    "owned/pinned and memo/no-memo must preserve complete porcelain"
                );
            }
            expected = Some(bytes);
            drop(body);
            drop(blame);
            drop(memo);
            if cached {
                let baseline = budget.used();
                panic_base.store(true, Ordering::Relaxed);
                let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    session.blame_complete(
                        BlameRequest {
                            commit: &tip,
                            path: b"file",
                        },
                        &BlameOptions::default(),
                    )
                }));
                assert!(
                    failed.is_err(),
                    "reach a provider panic on old-side acquisition"
                );
                assert_eq!(
                    packs.cache_stats(&control).unwrap().pinned_entries,
                    0,
                    "unwind releases the opposite raw cache pin"
                );
                assert_eq!(
                    budget.used(),
                    baseline,
                    "unwind releases operation metadata and scratch, not source cache admission"
                );
                panic_base.store(false, Ordering::Relaxed);
                let mut cancel_memo = CancelPinnedMemo {
                    packs: packs.clone(),
                    control: control.clone(),
                    observed_two_pins: false,
                };
                let cancelled = session.blame_complete_with_memo(
                    BlameRequest {
                        commit: &tip,
                        path: b"file",
                    },
                    &BlameOptions::default(),
                    git_rs_core::blame::memo::MemoryMappingRequest {
                        reuse: true,
                        memo: &mut cancel_memo,
                        boundary: None,
                    },
                );
                assert!(
                    cancel_memo.observed_two_pins,
                    "reach the public load callback with two live physical cache pins"
                );
                assert_eq!(
                    cancelled.err(),
                    Some(git_rs_core::BlameError::Stopped(
                        git_rs_core::StopReason::Cancelled
                    )),
                    "request cancellation returns no complete output and preserves its typed cause"
                );
                assert_eq!(control.check(), Err(git_rs_core::StopReason::Cancelled));
                // The request's control is now stopped; cache inspection uses an
                // independent finite control, not a reset of request authority.
                let inspection = Control::new(Instant::now() + Duration::from_secs(60));
                assert_eq!(
                    packs.cache_stats(&inspection).unwrap().pinned_entries,
                    0,
                    "cancellation releases both raw owners"
                );
                assert_eq!(
                    budget.used(),
                    baseline,
                    "cancelled mapping releases its scratch and metadata ledger while source cache admission stays live"
                );
                drop(cancel_memo);
            }
            drop(session);
            drop(packs);
            assert_eq!(
                budget.used(),
                0,
                "all source, result and raw metadata admission is released"
            );
        }
    }
}

fn ofs_delta(base_distance: usize, base_size: u8, result_size: u8) -> Vec<u8> {
    ofs_delta_with_suffix(base_distance, base_size, result_size, b'!')
}

fn ofs_delta_with_suffix(
    base_distance: usize,
    base_size: u8,
    result_size: u8,
    suffix: u8,
) -> Vec<u8> {
    // All OFS fixture distances fit Git's single-byte distance encoding.
    let mut entry = vec![0x66, u8::try_from(base_distance).unwrap()];
    entry.extend_from_slice(&compressed(&[
        base_size,
        result_size,
        0x90,
        base_size,
        1,
        suffix,
    ]));
    entry
}

#[test]
fn cold_ofs_target_publishes_verified_intermediate_and_reuses_it_for_a_sibling() {
    let root = Directory::new();
    let base_entry = full_hello();
    let middle_entry = ofs_delta(base_entry.len(), 5, 6);
    let target_entry = ofs_delta(middle_entry.len(), 6, 7);
    let sibling_entry = ofs_delta_with_suffix(middle_entry.len() + target_entry.len(), 6, 7, b'?');
    let wrong_entry = ofs_delta(
        middle_entry.len() + target_entry.len() + sibling_entry.len(),
        6,
        7,
    );
    let middle = blob(b"hello!");
    let target = blob(b"hello!!");
    let sibling = blob(b"hello!?");
    let wrong = blob(b"hello??");
    let index = root.write(
        "cold-intermediate",
        &[
            (blob(b"hello"), base_entry),
            (middle, middle_entry),
            (target, target_entry),
            (sibling, sibling_entry),
            (wrong, wrong_entry),
        ],
    );
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached([index], &control, &budget, limits, acceleration());
    assert_eq!(
        packs
            .decode(&target, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!",
    );
    let pin = packs
        .cached_object(&middle, &control, limits)
        .unwrap()
        .expect("a cold target must expose its independently verified OFS intermediate");
    assert_eq!(pin.id(), middle);
    assert_eq!(pin.as_slice(), b"hello!");
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 2);
    assert_eq!(packs.cache_stats(&control).unwrap().decodes, 1);
    assert_eq!(
        packs
            .decode(&middle, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!",
    );
    let before = packs.cache_stats(&control).unwrap();
    assert_eq!(
        before.decodes, 1,
        "reading the intermediate must not decode again"
    );
    assert_eq!(
        packs
            .decode(&sibling, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!?",
    );
    let after = packs.cache_stats(&control).unwrap();
    assert_eq!(after.decodes, 2);
    assert_eq!(after.entries, 3);
    assert_eq!(
        after.hits - before.hits,
        2,
        "one internal base fetch plus the completed sibling's final pin"
    );
    assert!(
        packs
            .decode(&wrong, &control, &budget, limits)
            .unwrap_err()
            .to_string()
            .contains("hash mismatch")
    );
    assert!(
        packs
            .cached_object(&wrong, &control, limits)
            .unwrap()
            .is_none()
    );
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 3);
    control.cancel();
    assert!(packs.decode(&middle, &control, &budget, limits).is_err());
    assert_eq!(pin.as_slice(), b"hello!");
    drop(packs);
    assert!(budget.used() >= pin.capacity());
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn ofs_intermediate_publication_requires_its_exact_indexed_physical_location() {
    // Exercise both a missing digest and a digest indexed at another location.
    for duplicate_elsewhere in [false, true] {
        let root = Directory::new();
        let base_entry = full_hello();
        let middle_entry = ofs_delta(base_entry.len(), 5, 6);
        let target_entry = ofs_delta(middle_entry.len(), 6, 7);
        let middle = blob(b"hello!");
        let wrong = blob(b"hello?");
        let target = blob(b"hello!!");
        let mut entries = Vec::new();
        if duplicate_elsewhere {
            entries.push((middle, full_blob(b"hello!")));
        }
        entries.extend([
            (blob(b"hello"), base_entry),
            (wrong, middle_entry),
            (target, target_entry),
        ]);
        let index = root.write("unproven-intermediate", &entries);
        let control = Control::new(Instant::now() + Duration::from_secs(10));
        let budget = CapacityBudget::new(128 * 1024 + INFLATE);
        let limits = ReadLimits::default();
        let packs = root.open_cached([index], &control, &budget, limits, acceleration());
        assert_eq!(
            packs
                .decode(&target, &control, &budget, limits)
                .unwrap()
                .unwrap()
                .data
                .as_slice(),
            b"hello!!",
            "unprovable optional intermediate caching must not reject a valid target",
        );
        assert!(
            packs
                .cached_object(&wrong, &control, limits)
                .unwrap()
                .is_none()
        );
        assert!(
            packs
                .cached_object(&middle, &control, limits)
                .unwrap()
                .is_none()
        );
        assert_eq!(packs.cache_stats(&control).unwrap().entries, 1);
        assert!(
            packs
                .decode(&wrong, &control, &budget, limits)
                .unwrap_err()
                .to_string()
                .contains("hash mismatch")
        );
        assert_eq!(packs.cache_stats(&control).unwrap().entries, 1);
        drop(packs);
        assert_eq!(budget.used(), 0);
    }
}

#[test]
fn discovered_ofs_intermediate_retains_original_chain_limits() {
    let root = Directory::new();
    let base_entry = full_hello();
    // Two shrinking deltas: a valid depth-one policy can distinguish them.
    let first = blob(b"he");
    let mut first_entry = vec![0x64, u8::try_from(base_entry.len()).unwrap()];
    first_entry.extend_from_slice(&compressed(&[5, 2, 0x90, 2]));
    let mut middle_entry = vec![0x64, u8::try_from(first_entry.len()).unwrap()];
    middle_entry.extend_from_slice(&compressed(&[2, 1, 1, b'x']));
    let target_entry = ofs_delta(middle_entry.len(), 1, 2);
    let middle = blob(b"x");
    let target = blob(b"x!");
    let index = root.write(
        "intermediate-limits",
        &[
            (blob(b"hello"), base_entry),
            (first, first_entry),
            (middle, middle_entry),
            (target, target_entry),
        ],
    );
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached([index], &control, &budget, limits, acceleration());
    assert_eq!(
        packs
            .decode(&target, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"x!",
    );
    assert_eq!(
        packs
            .cached_object(&middle, &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"x"
    );
    // The cached one-byte intermediate has expansion 5+4+2+4+1=16,
    // workspace 2*5+8=18 and depth two. No follow-up read may re-decode it.
    let exact = ReadLimits {
        max_object_bytes: 5,
        max_decode_bytes: 18,
        max_delta_depth: 2,
        ..limits
    };
    let shallow = ReadLimits {
        max_delta_depth: 1,
        ..exact
    };
    let invalid = ReadLimits {
        max_delta_depth: 0,
        ..exact
    };
    assert_eq!(
        packs
            .cached_object(&middle, &control, invalid)
            .err()
            .unwrap()
            .to_string(),
        "snapshot limits must be nonzero"
    );
    assert_eq!(
        packs
            .cached_object(&first, &control, shallow)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"he"
    );
    assert_eq!(
        packs
            .decode(&middle, &control, &budget, exact)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"x"
    );
    for (tighter, reason) in [
        (
            ReadLimits {
                max_object_bytes: 4,
                ..exact
            },
            "delta object byte limit exceeded",
        ),
        (
            ReadLimits {
                max_decode_bytes: 15,
                ..exact
            },
            "delta decoded-byte budget exceeded",
        ),
        (
            ReadLimits {
                max_decode_bytes: 17,
                ..exact
            },
            "decode workspace byte budget exceeded",
        ),
        (shallow, "delta depth limit exceeded"),
    ] {
        let pin = packs
            .cached_object(&middle, &control, tighter)
            .err()
            .unwrap();
        let decode = packs
            .decode(&middle, &control, &budget, tighter)
            .unwrap_err();
        assert_eq!(pin.to_string(), reason);
        assert_eq!(decode.to_string(), reason);
    }
    assert_eq!(packs.cache_stats(&control).unwrap().decodes, 1);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn oversized_optional_ofs_intermediate_does_not_prevent_a_verified_target() {
    let root = Directory::new();
    let base_entry = full_hello();
    let middle_entry = ofs_delta(base_entry.len(), 5, 6);
    let target_entry = ofs_delta(middle_entry.len(), 6, 7);
    let middle = blob(b"hello!");
    let target = blob(b"hello!!");
    let index = root.write(
        "oversized-intermediate",
        &[
            (blob(b"hello"), base_entry),
            (middle, middle_entry),
            (target, target_entry),
        ],
    );
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached(
        [index],
        &control,
        &budget,
        limits,
        DecoderOptions {
            max_cache_entry_bytes: 5,
            retained_workspace_bytes: 0,
            ..acceleration()
        },
    );
    let baseline = budget.used();
    assert_eq!(
        packs
            .decode(&target, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!",
    );
    assert!(
        packs
            .cached_object(&middle, &control, limits)
            .unwrap()
            .is_none()
    );
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 0);
    assert_eq!(budget.used(), baseline);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn pinned_quota_denial_skips_optional_ofs_intermediate_without_losing_the_target() {
    let root = Directory::new();
    let mut indexes = Vec::new();
    for (name, base, middle, target) in [
        ("first", b"hello", b"hello!", b"hello!!"),
        ("second", b"world", b"world!", b"world!!"),
    ] {
        let base_entry = full_blob(base);
        let middle_entry = ofs_delta(base_entry.len(), 5, 6);
        let target_entry = ofs_delta(middle_entry.len(), 6, 7);
        indexes.push(root.write(
            name,
            &[
                (blob(base), base_entry),
                (blob(middle), middle_entry),
                (blob(target), target_entry),
            ],
        ));
    }
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached(
        indexes,
        &control,
        &budget,
        limits,
        DecoderOptions {
            cache_slots: 1,
            cache_bytes: 6,
            max_cache_entry_bytes: 6,
            retained_workspace_bytes: 0,
            ..acceleration()
        },
    );
    assert_eq!(
        packs
            .decode(&blob(b"hello!!"), &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!",
    );
    let pin = packs
        .cached_object(&blob(b"hello!"), &control, limits)
        .unwrap()
        .expect("the first intermediate owns the single cache slot");
    let pinned_usage = budget.used();
    assert_eq!(
        packs
            .decode(&blob(b"world!!"), &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"world!!",
    );
    assert!(
        packs
            .cached_object(&blob(b"world!"), &control, limits)
            .unwrap()
            .is_none()
    );
    let stats = packs.cache_stats(&control).unwrap();
    assert_eq!(stats.entries, 1);
    assert_eq!(stats.pinned_entries, 1);
    assert_eq!(pin.as_slice(), b"hello!");
    assert_eq!(budget.used(), pinned_usage);
    drop(packs);
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn optional_ofs_intermediate_cannot_spend_the_oversized_targets_return_buffer() {
    let root = Directory::new();
    let base_entry = full_hello();
    let middle_entry = ofs_delta(base_entry.len(), 5, 6);
    let expected = vec![b'x'; 32 * 1024];
    // Delta header: base length 6, result length 32768. Literal instructions
    // intentionally do not reuse the base; the physical dependency still exists.
    let mut instructions = vec![6, 0x80, 0x80, 0x02];
    for literal in expected.chunks(127) {
        instructions.push(u8::try_from(literal.len()).unwrap());
        instructions.extend_from_slice(literal);
    }
    // Reuse only the synthetic entry size/zlib writer, replacing the object kind
    // and inserting the one-byte OFS distance before the compressed stream.
    let mut target_entry = full_blob(&instructions);
    let header_end = target_entry
        .iter()
        .position(|byte| byte & 0x80 == 0)
        .unwrap()
        + 1;
    target_entry[0] = 0x60 | (target_entry[0] & 0x8f);
    target_entry.insert(header_end, u8::try_from(middle_entry.len()).unwrap());
    let target = blob(&expected);
    let index = root.write(
        "protected-return-buffer",
        &[
            (blob(b"hello"), base_entry),
            (blob(b"hello!"), middle_entry),
            (target, target_entry),
        ],
    );
    let limits = ReadLimits {
        max_delta_depth: 2,
        ..ReadLimits::default()
    };
    let attempt = |capacity, max_entry| {
        let budget = CapacityBudget::new(capacity);
        let control = Control::new(Instant::now() + Duration::from_secs(10));
        let result = (|| {
            let packs = PackSet::open_with_options(
                [index.clone()],
                (),
                gix_hash::Kind::Sha1,
                &control,
                limits,
                DecoderOptions {
                    cache_slots: 2,
                    cache_bytes: 64 * 1024,
                    max_cache_entry_bytes: max_entry,
                    header_slots: 0,
                    retained_workspace_bytes: 0,
                },
                budget.clone(),
            )
            .ok()?;
            let object = packs.decode(&target, &control, &budget, limits).ok()??;
            assert_eq!(object.data.as_slice(), expected.as_slice());
            let stats = packs.cache_stats(&control).unwrap();
            drop(object);
            drop(packs);
            Some(stats)
        })();
        assert_eq!(
            budget.used(),
            0,
            "all successful and denied attempts clean up"
        );
        result
    };
    // Find the actual baseline boundary, independently of private metadata sizes
    // and allocator capacity. Entry limit 5 excludes the six-byte intermediate;
    // entry limit 6 permits it, while the 32768-byte target is never eligible.
    let (mut low, mut high) = (0, 256 * 1024 + INFLATE);
    assert!(attempt(high, 5).is_some());
    while low < high {
        let middle = low + (high - low) / 2;
        if attempt(middle, 5).is_some() {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    assert_eq!(attempt(low, 5).unwrap().entries, 0);
    let tight = attempt(low, 6)
        .expect("optional intermediate admission must not steal mandatory target backing");
    assert_eq!(
        tight.entries, 0,
        "deny the intermediate, not the target result"
    );
    let room = attempt(low + 4096, 6).expect("spare capacity permits optional publication");
    assert_eq!(
        room.entries, 1,
        "only the six-byte intermediate is cacheable"
    );
    let cacheable_target = attempt(low + 4096, expected.len())
        .expect("denied optional target copying must preserve mandatory result backing");
    assert_eq!(cacheable_target.entries, 1);
    let cached_target = attempt(low + 64 * 1024, expected.len())
        .expect("sufficient headroom preserves optional target caching");
    assert_eq!(cached_target.entries, 2);
}

#[test]
fn protected_ofs_result_stays_owned_through_mutable_conversion_with_retained_workspace() {
    fn literal_delta(distance: usize, base_size: usize, result: &[u8]) -> Vec<u8> {
        let mut instructions = Vec::new();
        for mut size in [base_size, result.len()] {
            loop {
                let byte = u8::try_from(size & 127).unwrap();
                size >>= 7;
                instructions.push(byte | if size == 0 { 0 } else { 0x80 });
                if size == 0 {
                    break;
                }
            }
        }
        for literal in result.chunks(127) {
            instructions.push(u8::try_from(literal.len()).unwrap());
            instructions.extend_from_slice(literal);
        }
        let mut entry = Vec::new();
        gix_pack::data::entry::Header::OfsDelta {
            base_distance: u64::try_from(distance).unwrap(),
        }
        .write_to(u64::try_from(instructions.len()).unwrap(), &mut entry)
        .unwrap();
        entry.extend_from_slice(&compressed(&instructions));
        entry
    }

    let root = Directory::new();
    let base_entry = full_hello();
    let middle_bytes = vec![b'm'; 16 * 1024];
    let target_bytes = vec![b't'; 32 * 1024];
    let middle_entry = literal_delta(base_entry.len(), 5, &middle_bytes);
    let target_entry = literal_delta(middle_entry.len(), middle_bytes.len(), &target_bytes);
    let middle = blob(&middle_bytes);
    let target = blob(&target_bytes);
    let index = root.write(
        "owned-mutable-result",
        &[
            (blob(b"hello"), base_entry),
            (middle, middle_entry),
            (target, target_entry),
        ],
    );
    let limits = ReadLimits {
        max_delta_depth: 2,
        ..ReadLimits::default()
    };
    let attempt = |capacity, cache_enabled, explicit_conversion| {
        let budget = CapacityBudget::new(capacity);
        let control = Control::new(Instant::now() + Duration::from_secs(10));
        let result = (|| {
            let packs = PackSet::open_with_options(
                [index.clone()],
                (),
                gix_hash::Kind::Sha1,
                &control,
                limits,
                DecoderOptions {
                    cache_slots: if cache_enabled { 2 } else { 0 },
                    cache_bytes: if cache_enabled { 64 * 1024 } else { 0 },
                    max_cache_entry_bytes: if cache_enabled { 32 * 1024 } else { 0 },
                    header_slots: 0,
                    retained_workspace_bytes: 256 * 1024,
                },
                budget.clone(),
            )
            .ok()?;
            let object = if explicit_conversion {
                // Exercise the witness-to-mutable seam used by sessions as well
                // as PackSet::decode. The fix must not depend on a decode flag.
                let verified = packs
                    .decode_verified(&target, &control, &budget, limits)
                    .ok()??;
                verified.into_object(&control, &budget).ok()?
            } else {
                packs.decode(&target, &control, &budget, limits).ok()??
            };
            assert_eq!(object.data.as_slice(), target_bytes.as_slice());
            let stats = packs.cache_stats(&control).unwrap();
            assert!(stats.workspace_capacity >= 2 * target_bytes.len());
            if cache_enabled {
                let pin = packs
                    .cached_object(&middle, &control, limits)
                    .unwrap()
                    .expect("the tight run must really retain the 16 KiB intermediate");
                assert_eq!(pin.as_slice(), middle_bytes.as_slice());
            }
            drop(object);
            drop(packs);
            Some(stats)
        })();
        assert_eq!(
            budget.used(),
            0,
            "retained workspace and all entries are released"
        );
        result
    };
    // Locate the cache-disabled boundary without copying internal admission
    // arithmetic. Add enough for the 16 KiB intermediate and fixed metadata,
    // but less than another mandatory 32 KiB mutable target allocation.
    let (mut low, mut high) = (0, 512 * 1024 + INFLATE);
    assert!(attempt(high, false, false).is_some());
    while low < high {
        let middle = low + (high - low) / 2;
        if attempt(middle, false, false).is_some() {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    let capacity = low + 24 * 1024;
    for explicit_conversion in [false, true] {
        assert_eq!(
            attempt(capacity, false, explicit_conversion)
                .unwrap()
                .entries,
            0
        );
        let enabled = attempt(capacity, true, explicit_conversion)
            .expect("optional caching cannot force a second mandatory mutable target copy");
        assert_eq!(
            enabled.entries, 1,
            "only the intermediate fits optional cache admission"
        );
    }
}

#[test]
fn maintained_controlled_cache_fetch_resolves_a_local_ofs_base() {
    let root = Directory::new();
    let base_entry = full_hello();
    let middle_entry = ofs_delta(base_entry.len(), 5, 6);
    let target_entry = ofs_delta(middle_entry.len(), 6, 7);
    let middle = blob(b"hello!");
    let target = blob(b"hello!!");
    let index = root.write(
        "local-cache",
        &[
            (blob(b"hello"), base_entry),
            (middle, middle_entry),
            (target, target_entry),
        ],
    );
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached([index], &control, &budget, limits, acceleration());
    assert_eq!(
        packs
            .decode(&middle, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!"
    );
    let before = packs.cache_stats(&control).unwrap();
    assert_eq!(
        packs
            .decode(&target, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!"
    );
    let after = packs.cache_stats(&control).unwrap();
    assert_eq!(after.decodes, 2);
    assert!(after.hits > before.hits);
    // This observes the cache's public pin contract independently of vendor
    // outcome counters: neither object may alias the other's instruction offset.
    assert_eq!(
        packs
            .cached_object(&middle, &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"hello!"
    );
    assert_eq!(
        packs
            .cached_object(&target, &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"hello!!"
    );
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn optional_global_admission_denial_preserves_the_successful_uncached_result() {
    let root = Directory::new();
    let bytes = vec![b'x'; 4096];
    let id = blob(&bytes);
    let index = root.write("tight", &[(id, full_blob(&bytes))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(64 * 1024 + INFLATE);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let options = DecoderOptions {
        retained_workspace_bytes: 0,
        ..acceleration()
    };
    let packs = root.open_cached([index], &control, &budget, limits, options);
    let baseline = budget.used();
    // Room for actual preflight, workspace, and returned bytes, but not an
    // additional cache owner and its copy at the insertion point.
    let blocker = budget
        .buffer(64 * 1024 - baseline - 2 * 4096 - 512)
        .unwrap();
    let charged = budget.used();
    let result = packs
        .decode(&id, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(result.data.as_slice(), bytes);
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 0);
    drop(result);
    assert_eq!(budget.used(), charged);
    drop(blocker);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn concurrent_cross_pack_decodes_share_cache_without_recursive_lock_ownership() {
    let root = Directory::new();
    let base = blob(b"hello");
    let target = blob(b"hello!");
    let one = root.write("concurrent-base", &[(base, full_hello())]);
    let two = root.write("concurrent-target", &[(target, ref_delta(base))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + 4 * INFLATE);
    let limits = ReadLimits::default();
    let packs = Arc::new(root.open_cached([one, two], &control, &budget, limits, acceleration()));
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut handles = Vec::new();
    for _ in 0..2 {
        let (packs, control, budget, barrier, sender) = (
            packs.clone(),
            control.clone(),
            budget.clone(),
            barrier.clone(),
            sender.clone(),
        );
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..16 {
                assert_eq!(
                    packs
                        .decode(&target, &control, &budget, limits)
                        .unwrap()
                        .unwrap()
                        .data
                        .as_slice(),
                    b"hello!"
                );
            }
            sender.send(()).unwrap();
        }));
    }
    for _ in 0..2 {
        receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 2);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

fn acceleration() -> DecoderOptions {
    DecoderOptions {
        cache_slots: 4,
        cache_bytes: 64 * 1024,
        max_cache_entry_bytes: 32 * 1024,
        header_slots: 4,
        retained_workspace_bytes: 64 * 1024,
    }
}

fn compressed_full_blob(bytes: &[u8]) -> Vec<u8> {
    let mut entry = Vec::new();
    gix_pack::data::entry::Header::Blob
        .write_to(bytes.len() as u64, &mut entry)
        .unwrap();
    let mut encoder = gix_zlib::stream::deflate::Compress::new(gix_zlib::Compression::default());
    encoder
        .write_all_controlled(bytes, &mut entry, &|| Ok(()))
        .unwrap();
    entry
}

#[test]
fn mapped_inflate_admission_covers_preflight_and_nested_ref_decoders() -> CoreResult<()> {
    let dir = Directory::new();
    let base = blob(b"hello");
    let target = blob(b"hello!");
    let delta = dir.write("external", &[(target, ref_delta(base))]);
    let full = dir.write("base", &[(base, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let hash = gix_hash::Kind::Sha1;
    let incomplete = PackSet::open([delta.clone()], (), hash, &control, limits)?;
    let packs = PackSet::open([delta, full], (), hash, &control, limits)?;
    // One profile alone leaves no space for even the tiny preflight metadata.
    // In particular, the missing base is discovered only after the size scan.
    let tight = CapacityBudget::new(INFLATE);
    for (source, id) in [(&packs, base), (&incomplete, target)] {
        let error = source.decode(&id, &control, &tight, limits).unwrap_err();
        assert_eq!(
            error.downcast_ref::<git_rs_core::CapacityError>(),
            Some(&git_rs_core::CapacityError::Exhausted)
        );
        assert_eq!(tight.used(), 0);
    }
    let one = CapacityBudget::new(2 * INFLATE);
    assert_eq!(
        packs
            .decode(&base, &control, &one, limits)?
            .unwrap()
            .data
            .as_slice(),
        b"hello"
    );
    assert_eq!(
        incomplete
            .decode(&target, &control, &one, limits)
            .unwrap_err()
            .to_string(),
        "missing REF delta base"
    );
    // Preflight passes, but the live parent inflater leaves less than a full
    // slot for the recursive base. The vendor resolver wraps this error.
    assert!(packs.decode(&target, &control, &one, limits).is_err());
    assert_eq!(one.used(), 0);
    let both = CapacityBudget::new(2 * INFLATE + 4096);
    assert_eq!(
        packs
            .decode(&target, &control, &both, limits)?
            .unwrap()
            .data
            .as_slice(),
        b"hello!"
    );
    assert_eq!(both.used(), 0);
    Ok(())
}

#[test]
fn cold_mapped_decode_can_reclaim_only_its_own_newly_published_body() -> CoreResult<()> {
    let size = INFLATE + 32 * 1024;
    let bytes = vec![b'x'; size];
    let id = blob(&bytes);
    let root = Directory::new();
    let path = root.write("mapped-cold", &[(id, compressed_full_blob(&bytes))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    for cached in [false, true] {
        let budget = CapacityBudget::new(2 * size + INFLATE + 16 * 1024);
        let packs = PackSet::open_with_options(
            [path.clone()],
            (),
            gix_hash::Kind::Sha1,
            &control,
            limits,
            DecoderOptions {
                cache_slots: usize::from(cached),
                cache_bytes: if cached { size } else { 0 },
                max_cache_entry_bytes: if cached { size } else { 0 },
                retained_workspace_bytes: size,
                ..DecoderOptions::default()
            },
            budget.clone(),
        )?;
        let object = packs.decode(&id, &control, &budget, limits)?.unwrap();
        assert_eq!(object.data.as_slice(), bytes);
        let stats = packs.cache_stats(&control)?;
        assert_eq!(stats.workspace_capacity, size);
        assert_eq!(stats.entries, 0, "no third body fits");
        assert_eq!(stats.hits, u64::from(cached), "exercise the fresh pin");
        drop((object, packs));
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

#[test]
fn mapped_workspace_reclaims_only_an_unpinned_cached_base() -> CoreResult<()> {
    const SIZE: usize = 1 << 20;
    let dir = Directory::new();
    let bytes = vec![b'x'; SIZE];
    let base = blob(&bytes);
    let full = compressed_full_blob(&bytes);
    let target = blob(b"x");
    let mut delta = Vec::new();
    gix_pack::data::entry::Header::OfsDelta {
        base_distance: full.len() as u64,
    }
    .write_to(6, &mut delta)?;
    // 1 MiB -> 1 byte; copy offset zero, length one.
    delta.extend(compressed(&[0x80, 0x80, 0x40, 1, 0x90, 1]));
    let index = dir.write("shrinking", &[(base, full), (target, delta)]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits::default();
    let budget = CapacityBudget::new(INFLATE + 2 * SIZE + SIZE / 2);
    let options = DecoderOptions {
        cache_slots: 1,
        cache_bytes: SIZE,
        max_cache_entry_bytes: SIZE,
        ..DecoderOptions::default()
    };
    // A previous full decode retains 1 MiB of disposable scratch. The larger
    // OFS workspace fits only after that scratch is actually freed.
    let warm = PackSet::open_with_options(
        [index.clone()],
        &dir,
        gix_hash::Kind::Sha1,
        &control,
        limits,
        DecoderOptions {
            retained_workspace_bytes: SIZE,
            ..DecoderOptions::default()
        },
        budget.clone(),
    )?;
    drop(warm.decode(&base, &control, &budget, limits)?.unwrap());
    assert_eq!(warm.cache_stats(&control)?.workspace_capacity, SIZE);
    let value = warm.decode(&target, &control, &budget, limits)?.unwrap();
    assert_eq!(value.data.as_slice(), b"x");
    drop((value, warm));
    assert_eq!(budget.used(), 0);

    let packs = dir.open_cached([index], &control, &budget, limits, options);
    let pinned = packs
        .decode_verified(&base, &control, &budget, limits)?
        .unwrap();
    assert_eq!(packs.cache_stats(&control)?.entries, 1);
    let error = packs
        .decode(&target, &control, &budget, limits)
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<git_rs_core::CapacityError>(),
        Some(&git_rs_core::CapacityError::Exhausted)
    );
    assert_eq!(pinned.as_slice(), bytes);
    drop(pinned);
    let value = packs.decode(&target, &control, &budget, limits)?.unwrap();
    assert_eq!(value.data.as_slice(), b"x");
    drop((value, packs));
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn prepared_base_can_be_evicted_to_inflate_the_child() -> CoreResult<()> {
    let dir = Directory::new();
    let bytes = vec![b'x'; 32 * 1024];
    let base = blob(&bytes);
    let target = blob(&bytes[..16 * 1024]);
    let full = compressed_full_blob(&bytes);
    // Stored instructions: 32 KiB -> 16 KiB, one COPY(0,1) per byte.
    let mut instructions = vec![0x80, 0x80, 2, 0x80, 0x80, 1];
    for _ in 0..16 * 1024 {
        instructions.extend_from_slice(&[0x90, 1]);
    }
    let mut delta = Vec::new();
    gix_pack::data::entry::Header::OfsDelta {
        base_distance: full.len() as u64,
    }
    .write_to(instructions.len() as u64, &mut delta)?;
    delta.extend(compressed(&instructions));
    let path = dir.write("evict-before-inflate", &[(base, full), (target, delta)]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits::default();
    let budget = CapacityBudget::new(INFLATE + 88 * 1024);
    let session = TestCatalog::from_files(&[path])?.open(
        &control,
        &budget,
        limits,
        limits,
        acceleration(),
    )?;
    drop(session.verified_object(&base)?.unwrap());
    assert_eq!(
        session.verified_object(&target)?.unwrap().as_slice(),
        &bytes[..16 * 1024]
    );
    drop(session);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn range_delta_reclaims_an_idle_grandparent_but_not_an_external_pin() -> CoreResult<()> {
    const SIZE: usize = 2 << 20;
    let dir = Directory::new();
    let mut bytes = vec![b'x'; SIZE];
    let root = blob(&bytes);
    let mut entries = vec![(root, compressed_full_blob(&bytes))];
    for suffix in *b"ab" {
        // Two 2 MiB size varints, COPY 0x1fffff from offset zero, one literal.
        let instructions = [
            0x80, 0x80, 0x80, 1, 0x80, 0x80, 0x80, 1, 0xf0, 0xff, 0xff, 0x1f, 1, suffix,
        ];
        let mut delta = Vec::new();
        gix_pack::data::entry::Header::OfsDelta {
            base_distance: entries.last().unwrap().1.len() as u64,
        }
        .write_to(instructions.len() as u64, &mut delta)?;
        delta.extend(compressed(&instructions));
        bytes[SIZE - 1] = suffix;
        entries.push((blob(&bytes), delta));
    }
    let tip = blob(&bytes);
    let path = dir.write("range-grandparent", &entries);
    let control = Control::new(Instant::now() + Duration::from_secs(15));
    let limits = ReadLimits::default();
    let caching = DecoderOptions {
        cache_slots: 3,
        cache_bytes: 3 * SIZE,
        max_cache_entry_bytes: SIZE,
        ..DecoderOptions::default()
    };
    for (options, pinned) in [
        (DecoderOptions::default(), false),
        (caching, false),
        (caching, true),
    ] {
        let budget = CapacityBudget::new(5 << 20);
        let session = TestCatalog::from_files(std::slice::from_ref(&path))?
            .open(&control, &budget, limits, limits, options)?;
        if pinned {
            let hold = session.verified_object(&root)?.unwrap();
            let error = session.verified_object(&tip).unwrap_err();
            assert_eq!(
                error.downcast_ref::<git_rs_core::CapacityError>(),
                Some(&git_rs_core::CapacityError::Exhausted)
            );
            assert_eq!(hold.as_slice()[SIZE - 1], b'x');
            drop(hold);
        }
        assert_eq!(session.verified_object(&tip)?.unwrap().as_slice(), bytes);
        drop(session);
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

#[test]
fn cold_header_needs_workspace_and_cache_but_not_a_third_mutable_body() {
    const BODY_BYTES: usize = 32 * 1024;
    // Two 32 KiB bodies plus 16 KiB for bounded metadata; a third body alone
    // would require 96 KiB. These bounds do not depend on decoder statistics.
    const BUDGET_BYTES: usize = 80 * 1024 + INFLATE;
    let root = Directory::new();
    let bytes = vec![b'x'; BODY_BYTES];
    let id = blob(&bytes);
    // Git v2 blob header for exactly 32768 bytes, followed by stored DEFLATE.
    let mut entry = vec![0xb0, 0x80, 0x10];
    entry.extend_from_slice(&compressed(&bytes));
    let index = root.write("header-two-bodies", &[(id, entry)]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(BUDGET_BYTES);
    let limits = ReadLimits {
        max_object_bytes: BODY_BYTES,
        max_decode_bytes: BODY_BYTES,
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let packs = root.open_cached(
        [index],
        &control,
        &budget,
        limits,
        DecoderOptions {
            cache_slots: 1,
            cache_bytes: BODY_BYTES,
            max_cache_entry_bytes: BODY_BYTES,
            header_slots: 1,
            retained_workspace_bytes: BODY_BYTES,
        },
    );
    let expected = gix_object::Header {
        kind: gix_object::Kind::Blob,
        size: BODY_BYTES as u64,
    };
    assert_eq!(
        packs.header(&id, &control, &budget, limits).unwrap(),
        Some(expected)
    );
    let stats = packs.cache_stats(&control).unwrap();
    assert_eq!(stats.workspace_capacity, BODY_BYTES);
    assert_eq!(stats.entries, 1);
    assert_eq!(stats.decodes, 1);
    assert!(budget.used() >= 2 * BODY_BYTES);
    assert!(budget.used() <= BUDGET_BYTES - INFLATE);
    // Reoccupy just the released codec allowance. A warm header must not
    // need it; in particular this cannot finance a third, mutable body.
    let blocker = budget.reservation(INFLATE).unwrap();
    assert_eq!(
        packs.header(&id, &control, &budget, limits).unwrap(),
        Some(expected)
    );
    assert!(
        packs
            .header(&blob(b"absent"), &control, &budget, limits)
            .unwrap()
            .is_none()
    );
    for strict in [
        ReadLimits {
            max_object_bytes: BODY_BYTES - 1,
            ..limits
        },
        ReadLimits {
            max_decode_bytes: BODY_BYTES - 1,
            ..limits
        },
    ] {
        assert!(packs.header(&id, &control, &budget, strict).is_err());
    }
    let unrelated = CapacityBudget::new(BUDGET_BYTES);
    assert!(packs.header(&id, &control, &unrelated, limits).is_err());
    let pin = packs.cached_object(&id, &control, limits).unwrap().unwrap();
    assert_eq!(pin.as_slice(), bytes);
    assert!(
        packs.decode(&id, &control, &budget, limits).is_err(),
        "mutable output still needs its own admitted body"
    );
    control.cancel();
    assert!(packs.header(&id, &control, &budget, limits).is_err());
    drop(packs);
    assert_eq!(pin.as_slice(), bytes);
    drop(blocker);
    assert!(budget.used() >= BODY_BYTES);
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn verified_pack_find_borrows_pinned_bytes_without_an_intermediate_object_allocation() {
    use git_rs_core::pack::PackProvider;
    use git_rs_core::{SnapshotIdentity, SnapshotSession};
    let root = Directory::new();
    let id = blob(b"hello");
    let index = root.write("immutable-find", &[(id, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    const CAPACITY: usize = 128 * 1024 + INFLATE;
    let budget = CapacityBudget::new(CAPACITY);
    let limits = ReadLimits::default();
    let packs = root.open_cached([index], &control, &budget, limits, acceleration());
    let identity = SnapshotIdentity {
        source: b"immutable-find".to_vec(),
        generation: b"one".to_vec(),
        object_hash: gix_hash::Kind::Sha1,
    };
    let provider = PackProvider::new(identity.clone(), packs, budget.clone(), limits);
    let session =
        SnapshotSession::open(provider, &identity, control.clone(), budget.clone(), limits)
            .unwrap();
    let witness = session.verified_object(&id).unwrap().unwrap();
    assert_eq!(witness.as_slice(), b"hello");
    let mut output = session.find_buffer(5).unwrap();
    let blocker = budget.buffer(CAPACITY - budget.used()).unwrap();
    assert_eq!(budget.used(), CAPACITY);
    assert_eq!(
        session.find_in(&id, &mut output).unwrap().unwrap().data,
        b"hello"
    );
    assert_eq!(
        budget.used(),
        CAPACITY,
        "the immutable Find path must not allocate a second body"
    );
    assert!(
        session.object(&id).is_err(),
        "a mutable Object must own an independent admitted copy"
    );
    drop(blocker);
    drop(output);
    drop(session);
    assert_eq!(witness.as_slice(), b"hello");
    assert!(budget.used() >= witness.capacity());
    let mutable = witness.into_object(&control, &budget).unwrap();
    assert_eq!(mutable.data.as_slice(), b"hello");
    assert_eq!(
        budget.used(),
        mutable.data.capacity(),
        "converting the last cache witness drops cache owners, not the new body"
    );
    drop(mutable);
    assert_eq!(budget.used(), 0);
}

#[test]
fn capacity_identity_is_shared_state_not_equal_limits_or_usage() {
    let budget = CapacityBudget::new(100);
    let cloned = budget.clone();
    let independent = CapacityBudget::new(100);
    assert!(budget.shares_with(&budget));
    assert!(budget.shares_with(&cloned));
    assert!(!budget.shares_with(&independent));
    let storage = cloned.buffer(19).unwrap();
    assert_eq!(budget.used(), storage.capacity());
    assert_eq!(independent.used(), 0);
    assert!(!cloned.shares_with(&independent));
    drop(storage);
    assert_eq!(budget.used(), 0);
}

#[test]
fn snapshot_pack_ids_are_exact_unique_decoder_identities_at_equal_offsets() {
    let root = Directory::new();
    let a = blob(b"hello");
    let b = blob(b"world");
    let one = root.write("one", &[(a, full_hello())]);
    let two = root.write("two", &[(b, full_blob(b"world"))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached([one, two], &control, &budget, limits, acceleration());
    let first = packs.locate(&a, &control).unwrap().unwrap();
    let second = packs.locate(&b, &control).unwrap().unwrap();
    assert_eq!(first.offset, second.offset);
    assert_eq!(packs.source_pack_id(first), Some(0));
    assert_eq!(packs.source_pack_id(second), Some(1));
    for _ in 0..2 {
        for (id, expected) in [(a, b"hello"), (b, b"world")] {
            let object = packs
                .decode(&id, &control, &budget, limits)
                .unwrap()
                .unwrap();
            assert_eq!(object.data.as_slice(), expected);
        }
    }
    assert_eq!(packs.cache_stats(&control).unwrap().decodes, 2);
    assert_eq!(
        packs
            .cached_object(&a, &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"hello"
    );
    assert_eq!(
        packs
            .cached_object(&b, &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"world"
    );
    let other = CapacityBudget::new(128 * 1024 + INFLATE);
    assert!(
        packs
            .decode(&a, &control, &other, limits)
            .unwrap_err()
            .to_string()
            .contains("shared capacity budget")
    );
    assert_eq!(other.used(), 0);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn cache_copy_crosses_chunk_boundary_and_remains_independent_of_mutable_output() {
    let root = Directory::new();
    let mut body = vec![0xa5; 32 * 1024];
    body.push(0xff);
    let id = blob(&body);
    let index = root.write("chunk-boundary", &[(id, full_blob(&body))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(512 * 1024 + INFLATE);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let packs = root.open_cached(
        [index],
        &control,
        &budget,
        limits,
        DecoderOptions {
            cache_slots: 1,
            cache_bytes: 32 * 1024 + 1,
            max_cache_entry_bytes: 32 * 1024 + 1,
            ..DecoderOptions::default()
        },
    );
    let mut output = packs
        .decode(&id, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(&output.data.as_slice()[..32 * 1024], &[0xa5; 32 * 1024]);
    assert_eq!(&output.data.as_slice()[32 * 1024..], &[0xff]);
    let pin = packs.cached_object(&id, &control, limits).unwrap().unwrap();
    assert_eq!(
        packs.cache_stats(&control).unwrap().entry_bytes,
        pin.capacity()
    );
    let with_output = budget.used();
    let output_capacity = output.data.capacity();
    output.data.as_mut_slice()[0] = 0;
    output.data.as_mut_slice()[32 * 1024] = 0;
    assert_eq!(&pin.as_slice()[..32 * 1024], &[0xa5; 32 * 1024]);
    assert_eq!(&pin.as_slice()[32 * 1024..], &[0xff]);
    drop(output);
    assert_eq!(budget.used(), with_output - output_capacity);
    let warm = packs
        .decode(&id, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(&warm.data.as_slice()[..32 * 1024], &[0xa5; 32 * 1024]);
    assert_eq!(&warm.data.as_slice()[32 * 1024..], &[0xff]);
    assert_eq!(packs.cache_stats(&control).unwrap().decodes, 1);
    drop(warm);
    drop(packs);
    assert_eq!(&pin.as_slice()[32 * 1024..], &[0xff]);
    assert!(budget.used() >= pin.capacity());
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn tiny_pin_keeps_full_backing_and_metadata_after_snapshot_drop() {
    let root = Directory::new();
    let body = vec![b'a'; 4096];
    let id = blob(&body);
    let other = blob(b"hello");
    let index = root.write("pins", &[(id, full_blob(&body)), (other, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let options = DecoderOptions {
        cache_slots: 1,
        cache_bytes: 4096,
        max_cache_entry_bytes: 4096,
        retained_workspace_bytes: 0,
        ..acceleration()
    };
    let packs = root.open_cached([index], &control, &budget, limits, options);
    drop(
        packs
            .decode(&id, &control, &budget, limits)
            .unwrap()
            .unwrap(),
    );
    let pin = packs.cached_object(&id, &control, limits).unwrap().unwrap();
    let tiny = &pin.as_slice()[..1];
    assert_eq!(tiny, b"a");
    assert!(pin.capacity() >= body.len());
    let before = budget.used();
    drop(
        packs
            .decode(&other, &control, &budget, limits)
            .unwrap()
            .unwrap(),
    );
    assert_eq!(packs.cache_stats(&control).unwrap().pinned_entries, 1);
    assert!(
        packs
            .cached_object(&other, &control, limits)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        budget.used(),
        before,
        "rejected candidate storage/metadata must be released"
    );
    drop(packs);
    assert_eq!(tiny, b"a");
    assert!(budget.used() >= pin.capacity());
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn unpinned_slot_eviction_releases_old_capacity_and_publishes_new_object() {
    let root = Directory::new();
    let body = vec![b'a'; 4096];
    let old = blob(&body);
    let new = blob(b"hello");
    let index = root.write("evict", &[(old, full_blob(&body)), (new, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let options = DecoderOptions {
        cache_slots: 1,
        retained_workspace_bytes: 0,
        ..acceleration()
    };
    let packs = root.open_cached([index], &control, &budget, limits, options);
    drop(packs.decode(&old, &control, &budget, limits).unwrap());
    let before = budget.used();
    drop(packs.decode(&new, &control, &budget, limits).unwrap());
    assert!(
        packs
            .cached_object(&old, &control, limits)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        packs
            .cached_object(&new, &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        b"hello"
    );
    assert!(budget.used() < before - 4000);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn controlled_headers_use_actual_workspace_and_only_verified_memos() {
    let root = Directory::new();
    let id = blob(b"hello");
    let index = root.write("tiny", &[(id, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(32 * 1024 + INFLATE);
    let limits = ReadLimits::default(); // 256 MiB ceiling, deliberately much larger than this budget.
    let options = DecoderOptions {
        cache_slots: 0,
        cache_bytes: 0,
        max_cache_entry_bytes: 0,
        header_slots: 2,
        retained_workspace_bytes: 16,
    };
    let packs = root.open_cached([index], &control, &budget, limits, options);
    assert_eq!(
        packs
            .header(&id, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .size,
        5
    );
    let first = packs.cache_stats(&control).unwrap();
    assert_eq!(first.workspace_capacity, 5);
    assert_eq!(first.decodes, 1);
    // Leave no room for another preflight or full decode. A verified memo needs
    // neither output admission nor inflate and still observes per-call limits.
    let blocker = budget.buffer(32 * 1024 + INFLATE - budget.used()).unwrap();
    assert_eq!(
        packs
            .header(&id, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .kind,
        gix_object::Kind::Blob
    );
    let stricter = ReadLimits {
        max_object_bytes: 4,
        ..limits
    };
    assert!(packs.header(&id, &control, &budget, stricter).is_err());
    let stats = packs.cache_stats(&control).unwrap();
    assert_eq!(stats.decodes, 1);
    assert_eq!(stats.header_hits, 2);
    drop(blocker);
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn workspace_growth_honors_capacity_then_reuses_large_small_large() {
    let root = Directory::new();
    let small = vec![b's'; 4096];
    let large = vec![b'l'; 32768];
    let a = blob(&small);
    let b = blob(&large);
    let index = root.write(
        "relocation",
        &[(a, full_blob(&small)), (b, full_blob(&large))],
    );
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let options = DecoderOptions {
        retained_workspace_bytes: 32768,
        ..DecoderOptions::default()
    };
    let packs = root.open_cached([index], &control, &budget, limits, options);
    let baseline = budget.used();
    drop(packs.decode(&a, &control, &budget, limits).unwrap());
    assert_eq!(
        packs.cache_stats(&control).unwrap().workspace_capacity,
        4096
    );
    // Even discarding the old scratch cannot free enough for a 32 KiB decode.
    let blocker = budget.buffer(128 * 1024 - baseline - 31 * 1024).unwrap();
    let denial = packs.decode(&b, &control, &budget, limits).unwrap_err();
    assert_eq!(
        denial.downcast_ref::<git_rs_core::CapacityError>(),
        Some(&git_rs_core::CapacityError::Exhausted)
    );
    drop(blocker);
    assert_eq!(budget.used(), baseline);
    for id in [b, a, b] {
        let object = packs
            .decode(&id, &control, &budget, limits)
            .unwrap()
            .unwrap();
        assert_eq!(
            object.data.as_slice(),
            if id == a { &small } else { &large }
        );
        drop(object);
        assert_eq!(
            packs.cache_stats(&control).unwrap().workspace_capacity,
            32768
        );
    }
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn cross_pack_cache_recursion_preserves_full_chain_limits_on_warm_hits() {
    use git_rs_core::objects::{Result, VerifiedObject};
    use git_rs_core::{Object, SnapshotIdentity, SnapshotSession, VerifiedObjectProvider};

    // A provider can move a witness into a different session, but cannot remove
    // the physical chain's expansion and depth requirements by doing so.
    struct ForwardedWitness {
        identity: SnapshotIdentity,
        value: std::sync::Mutex<Option<VerifiedObject>>,
    }
    impl VerifiedObjectProvider for ForwardedWitness {
        fn identity(&self) -> &SnapshotIdentity {
            &self.identity
        }
        fn header(&self, _: &gix_hash::oid, _: &Control) -> Result<Option<gix_object::Header>> {
            unreachable!()
        }
        fn object(
            &self,
            _: &gix_hash::oid,
            _: &Control,
            _: &CapacityBudget,
            _: ReadLimits,
        ) -> Result<Option<Object>> {
            unreachable!("verified read must not fall back to mutable bytes")
        }
        fn verified_object(
            &self,
            _: &gix_hash::oid,
            _: &Control,
            _: &CapacityBudget,
            _: ReadLimits,
        ) -> Result<Option<VerifiedObject>> {
            Ok(self.value.lock().unwrap().take())
        }
    }

    let root = Directory::new();
    let base = blob(b"hello");
    let middle = blob(b"hello!");
    let target = blob(b"hello!!");
    let one = root.write("base", &[(base, full_hello())]);
    let two = root.write("middle", &[(middle, ref_delta(base))]);
    let mut delta = vec![0x76];
    delta.extend_from_slice(middle.as_slice());
    delta.extend_from_slice(&compressed(&[6, 7, 0x90, 6, 1, b'!']));
    let three = root.write("target", &[(target, delta)]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + 2 * INFLATE);
    let limits = ReadLimits {
        max_delta_depth: 2,
        max_decode_bytes: 4096,
        ..ReadLimits::default()
    };
    let packs = root.open_cached([one, two, three], &control, &budget, limits, acceleration());
    drop(packs.decode(&base, &control, &budget, limits).unwrap());
    for _ in 0..2 {
        assert_eq!(
            packs
                .decode(&target, &control, &budget, limits)
                .unwrap()
                .unwrap()
                .data
                .as_slice(),
            b"hello!!"
        );
    }
    let stats = packs.cache_stats(&control).unwrap();
    assert_eq!(
        stats.decodes, 3,
        "one physical decode per verified object despite recursive warm bases"
    );
    assert_eq!(stats.entries, 3);
    for strict in [
        ReadLimits {
            max_delta_depth: 1,
            ..limits
        },
        ReadLimits {
            max_decode_bytes: 29,
            ..limits
        },
        ReadLimits {
            max_object_bytes: 6,
            ..limits
        },
    ] {
        assert!(packs.decode(&target, &control, &budget, strict).is_err());
        assert!(packs.header(&target, &control, &budget, strict).is_err());
        assert!(packs.cached_object(&target, &control, strict).is_err());
        assert!(
            packs
                .decode_verified(&target, &control, &budget, strict)
                .is_err()
        );
        let identity = SnapshotIdentity {
            source: b"forwarded-pack".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        };
        let provider = ForwardedWitness {
            identity: identity.clone(),
            value: std::sync::Mutex::new(
                packs
                    .decode_verified(&target, &control, &budget, limits)
                    .unwrap(),
            ),
        };
        let session =
            SnapshotSession::open(provider, &identity, control.clone(), budget.clone(), strict)
                .unwrap();
        assert!(
            session.verified_object(&target).is_err(),
            "a forwarded witness must enforce the receiving session's {strict:?}"
        );
    }
    let exact = ReadLimits {
        max_decode_bytes: 30,
        ..limits
    };
    assert_eq!(
        packs
            .decode(&target, &control, &budget, exact)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!"
    );
    control.cancel();
    assert!(packs.decode(&target, &control, &budget, limits).is_err());
    assert!(packs.header(&target, &control, &budget, limits).is_err());
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn optional_quota_denial_never_turns_success_into_failure_or_memoizes_corruption() {
    let root = Directory::new();
    let id = blob(b"hello");
    let wrong = blob(b"wrong");
    let one = root.write("valid", &[(id, full_hello())]);
    let two = root.write("corrupt", &[(wrong, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(64 * 1024 + INFLATE);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let options = DecoderOptions {
        cache_slots: 1,
        cache_bytes: 4,
        max_cache_entry_bytes: 4,
        header_slots: 1,
        retained_workspace_bytes: 0,
    };
    let packs = root.open_cached([one, two], &control, &budget, limits, options);
    let baseline = budget.used();
    assert_eq!(
        packs
            .decode(&id, &control, &budget, limits)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello"
    );
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 0);
    assert_eq!(budget.used(), baseline);
    for _ in 0..2 {
        assert!(
            packs
                .header(&wrong, &control, &budget, limits)
                .unwrap_err()
                .to_string()
                .contains("hash mismatch")
        );
        assert_eq!(budget.used(), baseline);
    }
    assert_eq!(
        packs.cache_stats(&control).unwrap().header_entries,
        1,
        "only the valid identity has a memo"
    );
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn cross_pack_ref_delta_and_symlinked_indexes_are_found_explicitly() {
    use git_rs_core::{SnapshotIdentity, SnapshotSession, pack::PackProvider};

    let root = Directory::new();
    let base = blob(b"hello");
    let result = blob(b"hello!");
    let base_index = root.write("base", &[(base, full_hello())]);
    let result_index = root.write("delta", &[(result, ref_delta(base))]);
    let tip = blob(b"hello!!");
    let mut second = vec![0x76];
    second.extend_from_slice(result.as_slice());
    second.extend_from_slice(&compressed(&[6, 7, 0x90, 6, 1, b'!']));
    let tip_index = root.write("tip", &[(tip, second)]);
    let link = root.0.join("linked.idx");
    std::os::unix::fs::symlink(&result_index, &link).unwrap();
    std::os::unix::fs::symlink(
        result_index.with_extension("pack"),
        link.with_extension("pack"),
    )
    .unwrap();
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let packs = PackSet::open(
        [link, base_index, tip_index],
        root,
        gix_hash::Kind::Sha1,
        &control,
        ReadLimits::default(),
    )
    .unwrap();
    assert_eq!(packs.locate(&result, &control).unwrap().unwrap().pack, 0);
    let budget = CapacityBudget::new(512 * 1024 * 1024);
    let shallow = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let object = packs
        .decode(&result, &control, &budget, shallow)
        .unwrap()
        .unwrap();
    assert_eq!(object.kind, gix_object::Kind::Blob);
    assert_eq!(object.data.as_slice(), b"hello!");
    drop(object);
    assert_eq!(
        packs
            .decode(&tip, &control, &budget, shallow)
            .unwrap_err()
            .to_string(),
        "delta depth limit exceeded"
    );
    let exact = ReadLimits {
        max_delta_depth: 2,
        ..shallow
    };
    assert_eq!(
        packs
            .decode(&tip, &control, &budget, exact)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!"
    );
    assert_eq!(budget.used(), 0);
    let small = ReadLimits {
        max_decode_bytes: 4,
        ..ReadLimits::default()
    };
    assert!(
        packs
            .decode(
                &result,
                &control,
                &CapacityBudget::new(512 * 1024 * 1024),
                small
            )
            .is_err()
    );
    let identity = SnapshotIdentity {
        source: b"mapped-transfer".to_vec(),
        generation: b"one".to_vec(),
        object_hash: gix_hash::Kind::Sha1,
    };
    let provider = PackProvider::new(
        identity.clone(),
        packs,
        budget.clone(),
        ReadLimits::default(),
    );
    let session = SnapshotSession::open(provider, &identity, control, budget, shallow).unwrap();
    assert_eq!(
        session.select_objects([result], None, &[]).unwrap().len(),
        1
    );
    let error = session.select_objects([tip], None, &[]).err().unwrap();
    assert_eq!(error.to_string(), "delta depth limit exceeded");
}

#[test]
fn local_ofs_delta_uses_maintained_decoder_and_missing_bases_fail() {
    let root = Directory::new();
    let base_entry = full_hello();
    let mut delta = vec![0x66, u8::try_from(base_entry.len()).unwrap()];
    delta.extend_from_slice(&compressed(&[5, 6, 0x90, 5, 1, b'!']));
    let result = blob(b"hello!");
    let index = root.write("ofs", &[(blob(b"hello"), base_entry), (result, delta)]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let packs = PackSet::open(
        [index],
        root,
        gix_hash::Kind::Sha1,
        &control,
        ReadLimits::default(),
    )
    .unwrap();
    assert_eq!(
        packs
            .decode(
                &result,
                &control,
                &CapacityBudget::new(512 * 1024 * 1024),
                ReadLimits::default()
            )
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!"
    );
    let root = Directory::new();
    let index = root.write("missing", &[(result, ref_delta(blob(b"absent")))]);
    let packs = PackSet::open(
        [index],
        root,
        gix_hash::Kind::Sha1,
        &control,
        ReadLimits::default(),
    )
    .unwrap();
    assert!(
        packs
            .decode(
                &result,
                &control,
                &CapacityBudget::new(512 * 1024 * 1024),
                ReadLimits::default()
            )
            .is_err()
    );
}

#[test]
fn corrupt_cross_pack_cycle_is_an_error_not_unbounded_recursion() {
    let root = Directory::new();
    let a = blob(b"claimed-a");
    let b = blob(b"claimed-b");
    let one = root.write("one", &[(a, ref_delta(b))]);
    let two = root.write("two", &[(b, ref_delta(a))]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let packs = PackSet::open(
        [one, two],
        root,
        gix_hash::Kind::Sha1,
        &control,
        ReadLimits::default(),
    )
    .unwrap();
    assert!(
        packs
            .decode(
                &a,
                &control,
                &CapacityBudget::new(512 * 1024 * 1024),
                ReadLimits::default()
            )
            .unwrap_err()
            .to_string()
            .contains("cycle")
    );
}

struct Pin(Arc<AtomicBool>);
impl Drop for Pin {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[test]
fn explicit_empty_catalog_has_no_virtual_objects_and_retains_its_guard() {
    let alive = Arc::new(AtomicBool::new(true));
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let packs = PackSet::open(
        [],
        Pin(alive.clone()),
        gix_hash::Kind::Sha1,
        &control,
        ReadLimits::default(),
    )
    .unwrap();
    let empty = gix_hash::ObjectId::from_hex(b"4b825dc642cb6eb9a060e54bf8d69288fbee4904").unwrap();
    assert!(packs.locate(&empty, &control).unwrap().is_none());
    assert!(
        packs
            .decode(
                &empty,
                &control,
                &CapacityBudget::new(1024),
                ReadLimits::default()
            )
            .unwrap()
            .is_none()
    );
    assert!(alive.load(Ordering::Acquire));
    drop(packs);
    assert!(!alive.load(Ordering::Acquire));
}

#[test]
fn real_sealed_memfd_full_reads_hold_source_pins_through_cancellation() {
    use git_rs_core::pack::PackProvider;
    use git_rs_core::{SnapshotIdentity, SnapshotSession};
    use memfd::{FileSeal, MemfdOptions};
    use std::io::{Seek, Write};
    use std::os::fd::AsRawFd;

    struct SealedSource {
        _pins: Vec<memfd::Memfd>,
        _directory: Directory,
    }
    let root = Directory::new();
    let id = blob(b"hello");
    let ordinary = root.write("ordinary", &[(id, full_hello())]);
    let sealed_index = root.0.join("sealed.idx");
    let mut pins = Vec::new();
    for extension in ["idx", "pack"] {
        let bytes = std::fs::read(ordinary.with_extension(extension)).unwrap();
        let memfd = MemfdOptions::default()
            .allow_sealing(true)
            .create("synthetic-pack")
            .unwrap();
        memfd.as_file().set_len(bytes.len() as u64).unwrap();
        let mut writer = memfd.as_file();
        writer.write_all(&bytes).unwrap();
        memfd
            .add_seals(&[
                FileSeal::SealGrow,
                FileSeal::SealShrink,
                FileSeal::SealWrite,
                FileSeal::SealSeal,
            ])
            .unwrap();
        writer.rewind().unwrap();
        assert!(
            writer.write_all(b"X").is_err(),
            "the fixture must actually be sealed against writes"
        );
        let backing = format!("/proc/{}/fd/{}", std::process::id(), memfd.as_raw_fd());
        std::os::unix::fs::symlink(backing, sealed_index.with_extension(extension)).unwrap();
        pins.push(memfd);
    }
    // Remove the ordinary files so a discovery/fallback mutation cannot pass.
    std::fs::remove_file(ordinary.with_extension("idx")).unwrap();
    std::fs::remove_file(ordinary.with_extension("pack")).unwrap();
    let source = Arc::new(SealedSource {
        _pins: pins,
        _directory: root,
    });
    let weak = Arc::downgrade(&source);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits {
        max_decode_bytes: 4096,
        ..ReadLimits::default()
    };
    let capacity = CapacityBudget::new(64 * 1024 + INFLATE);
    let packs = PackSet::open(
        [sealed_index],
        source.clone(),
        gix_hash::Kind::Sha1,
        &control,
        limits,
    )
    .unwrap();
    let identity = SnapshotIdentity {
        source: b"sealed-synthetic".to_vec(),
        generation: b"one".to_vec(),
        object_hash: gix_hash::Kind::Sha1,
    };
    let provider = PackProvider::new(identity.clone(), packs, capacity.clone(), limits);
    let session = SnapshotSession::open(
        provider,
        &identity,
        control.clone(),
        capacity.clone(),
        limits,
    )
    .unwrap();
    drop(source);
    assert!(weak.upgrade().is_some());
    let body = session.object(&id).unwrap().unwrap();
    assert_eq!(body.kind, gix_object::Kind::Blob);
    assert_eq!(body.data.as_slice(), b"hello");
    let mut buffer = session.find_buffer(5).unwrap();
    assert_eq!(
        session.find_in(&id, &mut buffer).unwrap().unwrap().data,
        b"hello"
    );
    drop(buffer);
    let executor = git_rs_core::CpuExecutor::new(git_rs_core::ExecutorConfig {
        workers: 1,
        queue_capacity: 1,
    })
    .unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let (stopped_tx, stopped_rx) = std::sync::mpsc::sync_channel(1);
    let ticket = executor
        .submit(
            control.clone(),
            git_rs_core::JobOptions::default(),
            move |_, _| {
                let failed = |error: &dyn std::fmt::Display| {
                    git_rs_core::JobError::Failed(error.to_string())
                };
                entered_tx.send(()).map_err(|error| failed(&error))?;
                release_rx
                    .recv_timeout(Duration::from_secs(5))
                    .map_err(|error| failed(&error))?;
                let rejected = session.object(&id).is_err();
                stopped_tx.send(rejected).map_err(|error| failed(&error))?;
                Ok(())
            },
        )
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    ticket.cancel(); // Cancellation is explicit; dropping a waiter alone is not cancellation.
    drop(ticket); // Neither action may drop captured source pins before CPU cleanup.
    assert!(
        weak.upgrade().is_some(),
        "a cancelled ticket must not release sealed-RAM source pins before CPU acknowledgment"
    );
    release_tx.send(()).unwrap();
    assert!(
        stopped_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        "cancelled full read must fail, not return bytes"
    );
    drop(executor); // joins actual worker completion, not only waiter cancellation.
    assert!(weak.upgrade().is_none());
    assert!(
        capacity.used() >= 5,
        "returned owned bytes retain actual capacity independently of source mappings"
    );
    drop(body);
    assert_eq!(capacity.used(), 0);
}

#[test]
fn mixed_cross_pack_ref_and_local_ofs_share_depth_and_expansion_budgets() {
    let root = Directory::new();
    let base = blob(b"hello");
    let middle = blob(b"hello!");
    let target = blob(b"hello!!");
    let full = full_hello();
    let mut ofs = vec![0x66, full.len() as u8];
    ofs.extend_from_slice(&compressed(&[5, 6, 0x90, 5, 1, b'!']));
    let one = root.write("local", &[(base, full), (middle, ofs)]);
    let mut external = vec![0x76];
    external.extend_from_slice(middle.as_slice());
    external.extend_from_slice(&compressed(&[6, 7, 0x90, 6, 1, b'!']));
    let two = root.write("external", &[(target, external)]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits {
        max_decode_bytes: 4096,
        max_delta_depth: 2,
        ..ReadLimits::default()
    };
    let budget = CapacityBudget::new(64 * 1024 + 2 * INFLATE);
    let packs = PackSet::open([two, one], root, gix_hash::Kind::Sha1, &control, limits).unwrap();
    let bytes = packs
        .decode(&target, &control, &budget, limits)
        .unwrap()
        .unwrap();
    assert_eq!(bytes.data.as_slice(), b"hello!!");
    drop(bytes);
    assert_eq!(budget.used(), 0);
    let shallow = ReadLimits {
        max_delta_depth: 1,
        ..limits
    };
    assert!(
        packs
            .decode(&target, &control, &budget, shallow)
            .unwrap_err()
            .to_string()
            .contains("depth")
    );
    assert_eq!(budget.used(), 0);
    // 5 full-base bytes + 12 inflated instruction bytes + 6 + 7 result bytes.
    let exact = ReadLimits {
        max_decode_bytes: 30,
        ..limits
    };
    assert_eq!(
        packs
            .decode(&target, &control, &budget, exact)
            .unwrap()
            .unwrap()
            .data
            .as_slice(),
        b"hello!!"
    );
    let short = ReadLimits {
        max_decode_bytes: 29,
        ..limits
    };
    assert!(
        packs
            .decode(&target, &control, &budget, short)
            .unwrap_err()
            .to_string()
            .contains("byte budget")
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn corrupt_index_identity_never_returns_decoded_bytes_or_leaks_admission() {
    let root = Directory::new();
    let claimed = blob(b"different");
    let index = root.write("wrong-identity", &[(claimed, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let limits = ReadLimits {
        max_decode_bytes: 4096,
        ..ReadLimits::default()
    };
    let packs = PackSet::open([index], root, gix_hash::Kind::Sha1, &control, limits).unwrap();
    let budget = CapacityBudget::new(64 * 1024 + INFLATE);
    assert!(
        packs
            .decode(&claimed, &control, &budget, limits)
            .unwrap_err()
            .to_string()
            .contains("hash mismatch")
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn header_ring_overwrites_individual_duplicates_without_stale_slot_aliases() {
    let root = Directory::new();
    let bodies: [&[u8]; 4] = [b"a", b"bb", b"ccc", b"dddd"];
    let ids = bodies.map(blob);
    let entries: Vec<_> = ids
        .iter()
        .zip(bodies)
        .map(|(&id, bytes)| (id, full_blob(bytes)))
        .collect();
    let index = root.write("header-ring", &entries);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(64 * 1024 + INFLATE);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let packs = root.open_cached(
        [index],
        &control,
        &budget,
        limits,
        DecoderOptions {
            header_slots: 3,
            ..DecoderOptions::default()
        },
    );
    // Decode, rather than header(), deliberately publishes A in two ring slots.
    for index in [0, 0, 1] {
        drop(
            packs
                .decode(&ids[index], &control, &budget, limits)
                .unwrap(),
        );
    }
    assert_eq!(packs.cache_stats(&control).unwrap().header_entries, 3);
    drop(packs.decode(&ids[2], &control, &budget, limits).unwrap()); // replace first A
    let check_headers_without_decode = |expected: &[(usize, u64)]| {
        let before = packs.cache_stats(&control).unwrap().decodes;
        let blocker = budget.buffer(64 * 1024 + INFLATE - budget.used()).unwrap();
        for &(index, size) in expected {
            assert_eq!(
                packs
                    .header(&ids[index], &control, &budget, limits)
                    .unwrap()
                    .unwrap()
                    .size,
                size
            );
        }
        assert_eq!(packs.cache_stats(&control).unwrap().decodes, before);
        drop(blocker);
    };
    check_headers_without_decode(&[(0, 1), (1, 2), (2, 3)]); // second A survives
    drop(packs.decode(&ids[3], &control, &budget, limits).unwrap()); // replace last A
    {
        let blocker = budget.buffer(64 * 1024 + INFLATE - budget.used()).unwrap();
        assert!(
            packs.header(&ids[0], &control, &budget, limits).is_err(),
            "an overwritten memo must miss, not return the new occupant's header"
        );
        assert!(
            packs
                .header(&blob(b"absent"), &control, &budget, limits)
                .unwrap()
                .is_none()
        );
        drop(blocker);
    }
    check_headers_without_decode(&[(1, 2), (2, 3), (3, 4)]);
    // More than one full wrap, in a non-key-sorted order.
    for index in [0, 3, 2, 1, 0, 2, 3, 1] {
        drop(
            packs
                .decode(&ids[index], &control, &budget, limits)
                .unwrap(),
        );
        check_headers_without_decode(&[(index, bodies[index].len() as u64)]);
    }
    // After these two writes the cursor wraps to zero. Repeated A fills slots
    // 1, 2, then 0. Replacing slot 1 must not remove the still-live A at slot 0.
    for index in [3, 3, 1, 0, 0, 0, 2] {
        drop(
            packs
                .decode(&ids[index], &control, &budget, limits)
                .unwrap(),
        );
    }
    check_headers_without_decode(&[(0, 1), (2, 3)]);
    control.cancel();
    assert!(packs.header(&ids[1], &control, &budget, limits).is_err());
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn indexed_slot_reuse_preserves_retained_pins_and_never_returns_evicted_keys() {
    let root = Directory::new();
    let bodies: [&[u8]; 4] = [b"alpha", b"bravo", b"charlie", b"delta"];
    let ids = bodies.map(blob);
    // All four physical objects have the same offset, in different packs.
    let indexes: Vec<_> = bodies
        .iter()
        .enumerate()
        .map(|(n, bytes)| root.write(&format!("indexed-{n}"), &[(ids[n], full_blob(bytes))]))
        .collect();
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(128 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached(
        indexes,
        &control,
        &budget,
        limits,
        DecoderOptions {
            cache_slots: 2,
            retained_workspace_bytes: 0,
            ..acceleration()
        },
    );
    let offset = packs.locate(&ids[0], &control).unwrap().unwrap().offset;
    for id in &ids[1..] {
        assert_eq!(packs.locate(id, &control).unwrap().unwrap().offset, offset);
    }
    drop(packs.decode(&ids[0], &control, &budget, limits).unwrap());
    let pin = packs
        .cached_object(&ids[0], &control, limits)
        .unwrap()
        .unwrap();
    drop(packs.decode(&ids[1], &control, &budget, limits).unwrap());
    drop(packs.decode(&ids[2], &control, &budget, limits).unwrap());
    assert!(
        packs
            .cached_object(&ids[1], &control, limits)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        packs
            .cached_object(&ids[2], &control, limits)
            .unwrap()
            .unwrap()
            .as_slice(),
        bodies[2]
    );
    assert_eq!(pin.as_slice(), bodies[0]);
    assert_eq!(packs.cache_stats(&control).unwrap().pinned_entries, 1);
    drop(pin);
    drop(packs.decode(&ids[3], &control, &budget, limits).unwrap());
    assert!(
        packs
            .cached_object(&ids[0], &control, limits)
            .unwrap()
            .is_none()
    );
    for index in [2, 3] {
        assert_eq!(
            packs
                .cached_object(&ids[index], &control, limits)
                .unwrap()
                .unwrap()
                .as_slice(),
            bodies[index]
        );
    }
    // Reinsert an evicted key in a reused slot, then check the old occupant.
    drop(packs.decode(&ids[1], &control, &budget, limits).unwrap());
    assert!(
        packs
            .cached_object(&ids[2], &control, limits)
            .unwrap()
            .is_none()
    );
    let pin = packs
        .cached_object(&ids[1], &control, limits)
        .unwrap()
        .unwrap();
    assert_eq!(pin.id(), ids[1]);
    control.cancel();
    assert!(packs.cached_object(&ids[1], &control, limits).is_err());
    drop(packs);
    assert_eq!(pin.as_slice(), bodies[1]);
    assert!(budget.used() >= pin.capacity());
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn fixed_slot_indexes_require_metadata_admission_before_any_object_is_read() {
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let options = DecoderOptions {
        cache_slots: 4096,
        cache_bytes: 4096,
        max_cache_entry_bytes: 1,
        ..DecoderOptions::default()
    };
    // The slot directory and index must be admitted even with no payloads.
    let minimum = 4096 * (2 * std::mem::size_of::<usize>() + 4 + 8);
    let tight = CapacityBudget::new(minimum - 1);
    assert!(
        PackSet::open_with_options(
            [],
            (),
            gix_hash::Kind::Sha1,
            &control,
            ReadLimits::default(),
            options,
            tight.clone(),
        )
        .is_err(),
        "an index cannot be allocated outside admission"
    );
    assert_eq!(tight.used(), 0, "failed construction returns every charge");
    let budget = CapacityBudget::new(1024 * 1024);
    let packs = PackSet::open_with_options(
        [],
        (),
        gix_hash::Kind::Sha1,
        &control,
        ReadLimits::default(),
        options,
        budget.clone(),
    )
    .unwrap();
    assert!(budget.used() >= minimum);
    assert_eq!(packs.cache_stats(&control).unwrap().entries, 0);
    drop(packs);
    assert_eq!(budget.used(), 0);
    control.cancel();
    assert!(
        PackSet::open_with_options(
            [],
            (),
            gix_hash::Kind::Sha1,
            &control,
            ReadLimits::default(),
            options,
            budget.clone(),
        )
        .is_err()
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn zero_slot_indexes_keep_uncached_reads_missing_objects_and_stop_semantics() {
    let root = Directory::new();
    let id = blob(b"hello");
    let index = root.write("no-indexes", &[(id, full_hello())]);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(32 * 1024 + INFLATE);
    let limits = ReadLimits::default();
    let packs = root.open_cached(
        [index],
        &control,
        &budget,
        limits,
        DecoderOptions::default(),
    );
    let steady = budget.used();
    for _ in 0..2 {
        let value = packs
            .decode(&id, &control, &budget, limits)
            .unwrap()
            .unwrap();
        assert_eq!(value.data.as_slice(), b"hello");
        assert!(
            packs
                .cached_object(&id, &control, limits)
                .unwrap()
                .is_none()
        );
        drop(value);
        assert_eq!(budget.used(), steady);
    }
    assert_eq!(packs.cache_stats(&control).unwrap().header_entries, 0);
    assert!(
        packs
            .decode(&blob(b"missing"), &control, &budget, limits)
            .unwrap()
            .is_none()
    );
    control.cancel();
    assert!(packs.header(&id, &control, &budget, limits).is_err());
    drop(packs);
    assert_eq!(budget.used(), 0);
}

#[test]
fn full_4096_slot_tables_keep_first_middle_last_and_missing_lookups_exact() {
    let root = Directory::new();
    let bodies: Vec<_> = (0u32..4096).map(|n| n.to_le_bytes()).collect();
    let entries: Vec<_> = bodies
        .iter()
        .map(|bytes| (blob(bytes), full_blob(bytes)))
        .collect();
    let index = root.write("full-indexes", &entries);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let budget = CapacityBudget::new(4 * 1024 * 1024);
    let limits = ReadLimits {
        max_delta_depth: 1,
        ..ReadLimits::default()
    };
    let packs = root.open_cached(
        [index],
        &control,
        &budget,
        limits,
        DecoderOptions {
            cache_slots: 4096,
            header_slots: 4096,
            cache_bytes: 1024 * 1024,
            max_cache_entry_bytes: 4,
            retained_workspace_bytes: 0,
        },
    );
    // Descending physical offsets exercise insertions before every existing key.
    for (id, _) in entries.iter().rev() {
        drop(packs.decode(id, &control, &budget, limits).unwrap());
    }
    let stats = packs.cache_stats(&control).unwrap();
    assert_eq!(stats.entries, 4096);
    assert_eq!(stats.header_entries, 4096);
    assert_eq!(stats.decodes, 4096);
    let blocker = budget.buffer(4 * 1024 * 1024 - budget.used()).unwrap();
    for n in [0, 1, 2047, 2048, 4094, 4095] {
        let id = &entries[n].0;
        let pin = packs.cached_object(id, &control, limits).unwrap().unwrap();
        assert_eq!(pin.id(), *id);
        assert_eq!(pin.as_slice(), bodies[n]);
        assert_eq!(
            packs
                .header(id, &control, &budget, limits)
                .unwrap()
                .unwrap()
                .size,
            4
        );
    }
    assert!(
        packs
            .cached_object(&blob(b"missing"), &control, limits)
            .unwrap()
            .is_none()
    );
    assert_eq!(packs.cache_stats(&control).unwrap().decodes, 4096);
    drop(blocker);
    drop(packs);
    assert_eq!(budget.used(), 0);
}
