//! Long ordinary attribution for a dedicated repository with merge history.
//! Each lane owns its own budget and decoder. Only the local, complete result
//! is publishable. Neither a census hit nor a build claim proves readiness.
use super::{Environment, Head, Source, Target, initial::Limits, warm::Claim};
use crate::{
    Result,
    blame::{Request, artifact_key, check_source, lookup, stage_body, with_body_renewal},
    derived_cache::{Access, ArtifactKey, BlameBuilds, BuildLimits, BuildLookup},
    invalid,
    object_source::{RangeStore, WarmSource},
    process::Operation,
};
use git_rs_core::{
    CapacityBudget, CapacityBuffer, Control, SnapshotIdentity, SnapshotSession,
    blame::{BlameError, BlameProgress, BlameRequest},
    pack::ranges::{
        IndexedSource, PackSource, RangePackSet, SharedCatalog, SharedIndex, SharedRange,
    },
    porcelain::{CompletePorcelain, Porcelain},
};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, btree_set::Range},
    sync::{Arc, Condvar, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

// A reader or another lease handoff may briefly own the row lock. Retry only
// the SQL no-hold outcome; never retry a failed RPC or a mismatched snapshot.
pub(super) fn acquire(
    target: Target<'_>,
    budget: &CapacityBudget,
    op: &Arc<Operation>,
    control: Option<&Control>,
) -> Result<WarmSource> {
    let stop = op.deadline().min(Instant::now() + Duration::from_secs(8));
    let mut pause = Duration::from_millis(25);
    loop {
        if let Some(control) = control {
            control.check()?;
        }
        if let Some(held) = op.enter(|| Source::acquire_warm(target, op.clone(), budget))? {
            return Ok(held);
        }
        if stop.saturating_duration_since(Instant::now()) <= pause {
            return Err(invalid("warm source busy or changed"));
        }
        thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(400));
    }
}

fn refresh_due(
    now: Instant,
    deadline: Instant,
    end: Instant,
    hold_time: Duration,
    cold_start: Option<Instant>,
) -> bool {
    if deadline >= end {
        return false;
    }
    // Before the first cold GET, do not spend a previous pack's short
    // remainder. A long hold can cover the entire transport timeout plus
    // the final authority check. Never reset a pack's own deadline.
    deadline <= now + hold_time / 2
        || cold_start.is_some_and(|start| {
            deadline < start + hold_time
                && deadline < now + Duration::from_secs(crate::blob::SOURCE_RANGE_SECONDS + 5)
        })
}

#[test]
fn cold_preload_does_not_inherit_the_previous_packs_short_get_budget() {
    let start = Instant::now();
    let seconds = Duration::from_secs;
    let end = start + seconds(600);
    let ten = seconds(10);
    let now = start + seconds(4);
    let due = |deadline, hold, cold| refresh_due(now, deadline, end, hold, cold);
    // Six seconds left: fine for a hit, not a fresh seven-second transfer.
    assert!(!due(start + ten, ten, None));
    assert!(due(start + ten, ten, Some(now)));
    assert!(!due(now + ten, ten, Some(now)));
    let long = seconds(300);
    assert!(!due(start + long, long, Some(now)));
    assert!(due(now + seconds(2), ten, None));
    assert!(!refresh_due(now, start + ten, start + ten, ten, Some(now)));
    let quantum = seconds(160);
    let next = start + seconds(40);
    assert!(!refresh_due(
        next,
        start + quantum,
        end,
        quantum,
        Some(next)
    ));
    assert!(refresh_due(
        next + seconds(35),
        start + quantum,
        end,
        quantum,
        Some(next)
    ));
}

// Only complete, digest-verified pack bytes enter the cache. Reuse the
// catalog across packs, replacing the single discovery hold between GETs.
pub(super) fn preload(
    env: &Environment,
    head: &Head,
    claim: &Claim,
    limits: Limits,
    duration: Duration,
) -> Result<()> {
    const RANGE: usize = 64 << 20;
    let budget = CapacityBudget::new(limits.bytes);
    let load = |end: Instant| -> Result<_> {
        let op = Operation::until(end.min(Instant::now() + limits.quantum));
        Ok(acquire(Target::Head(head, &[]), &budget, &op, None)?.source)
    };
    let hold_time = limits.quantum.min(duration);
    let first = load(Instant::now() + hold_time)?;
    let reader = RangeStore::new(first.clone(), env.store.clone(), env.files.clone());
    if !reader.is_dense() {
        return Ok(());
    }
    let identity = reader.held().identity();
    let count = reader.pack_count();
    drop(reader);
    let mut held = Some(first);
    let refresh = |held: &mut Option<Arc<Source>>, end, cold_start| -> Result<()> {
        let source = held.as_ref().expect("preload hold");
        source.operation.check()?;
        let deadline = source.operation.deadline();
        if refresh_due(Instant::now(), deadline, end, hold_time, cold_start) {
            source.check()?;
            // Slot zero cannot overlap its replacement.
            drop(held.take());
            let next = load(end)?;
            if next.identity() != identity {
                return Err(invalid("catalog advanced during preload"));
            }
            *held = Some(next);
        }
        Ok(())
    };
    for ordinal in 0..count {
        let started = Instant::now();
        let op = Operation::until(started + duration);
        let control = Control::new(op.deadline());
        op.enter(|| -> Result<()> {
            // A discovery hold is not a queue lease. Recheck both even
            // on a cache hit, without reading the whole SQL catalog again.
            refresh(&mut held, op.deadline(), None)?;
            let source = held.as_ref().expect("preload hold");
            source.operation.enter(|| claim.renew())?;
            source.check()?;
            let pack = source
                .snapshot
                .packs
                .get(ordinal)
                .ok_or_else(|| invalid("catalog changed during preload"))?
                .clone();
            let key = RangeStore::dense_key(&head.repo, &pack);
            env.files.get_or_load_controlled(
                &key,
                pack.pack_size.try_into()?,
                &control,
                |out| {
                    let mut digest = openssl::sha::Sha256::new();
                    for (i, dst) in out.chunks_mut(RANGE).enumerate() {
                        control.check()?;
                        refresh(&mut held, op.deadline(), Some(started))?;
                        let source = held.as_ref().expect("preload hold");
                        if source.snapshot.packs.get(ordinal) != Some(&pack) {
                            return Err(invalid("pack changed during preload"));
                        }
                        source.operation.enter(|| {
                            env.store.source_range(
                                &pack.pack_key,
                                pack.pack_size,
                                (i * RANGE) as u64,
                                dst,
                                &control,
                            )
                        })?;
                        source.operation.check()?;
                        digest.update(dst);
                    }
                    if crate::protocol::hex(&digest.finish()) != pack.pack_digest {
                        return Err(invalid("dense pack digest mismatch"));
                    }
                    held.as_ref().expect("preload hold").check()
                },
            )?;
            Ok(())
        })?;
        if ordinal % 10 == 0 || ordinal + 1 == count {
            eprintln!("graph_preload pairs={}/{count}", ordinal + 1);
        }
    }
    Ok(())
}

// Do not retain a computed body behind a long publication past its own
// deadline. Cancellation can also come from a different lane's lost claim.
#[derive(Default)]
struct Gate {
    busy: Mutex<bool>,
    available: Condvar,
}

struct Permit<'a>(&'a Gate);

impl Gate {
    fn enter(&self, control: &Control) -> Result<Permit<'_>> {
        let mut busy = self.busy.lock().expect("graph gate");
        while *busy {
            control.check()?;
            let wait = control.remaining().min(Duration::from_millis(100));
            (busy, _) = self.available.wait_timeout(busy, wait).expect("graph gate");
        }
        control.check()?;
        *busy = true;
        Ok(Permit(self))
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        *self.0.busy.lock().expect("graph gate") = false;
        self.0.available.notify_one();
    }
}

struct Batch<'a> {
    env: &'a Environment,
    head: &'a Head,
    quantum: Duration,
    publication: Duration,
    // Serialize only competing SQL enrollment and whole-body I/O. Decoding,
    // diffing and rendering run concurrently within the per-lane budgets.
    enroll: Gate,
    io: Gate,
}

impl Batch<'_> {
    fn hold(
        &self,
        slot: u8,
        path: &[u8],
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<Arc<Source>> {
        let _guard = self.enroll.enter(control)?;
        let deadline = control.deadline().min(Instant::now() + self.quantum);
        let slot = Target::Lane(self.head, path, slot);
        Ok(acquire(slot, budget, &Operation::until(deadline), Some(control))?.source)
    }

    fn ready(&self, source: &Arc<Source>, query: &Request, control: &Control) -> Result<bool> {
        source.operation.enter(|| {
            let control = control.bounded_by(source.operation.deadline());
            control.check()?;
            let env = self.env;
            let key = artifact_key(
                &source.snapshot,
                &self.head.principal,
                query,
                &env.options,
                env.resources,
            )?;
            let found = lookup::exact_body(env, source, &key, &control)?.is_some();
            source.check()?;
            Ok(found)
        })
    }

    fn publish(
        &self,
        pin: &Pin<'_>,
        query: &Request,
        body: &CompletePorcelain,
        control: &Control,
    ) -> Result<()> {
        let env = self.env;
        let writer = env
            .writer
            .as_ref()
            .ok_or_else(|| invalid("missing signing key"))?;
        let cache = env
            .derived
            .as_ref()
            .ok_or_else(|| invalid("missing warm cache"))?;
        let op = Operation::until(control.deadline());
        op.enter(|| pin.rotate(control))?;
        let publish = |stop: &mut dyn FnMut() -> Result<()>| {
            let key = artifact_key(
                &pin.source().snapshot,
                &self.head.principal,
                query,
                &env.options,
                env.resources,
            )?;
            let seconds = control.remaining().as_secs() as i32;
            let access = Arc::new(GraphAccess {
                live: pin.live.clone(),
                key: key.clone(),
                control: control.clone(),
            });
            let limits = BuildLimits {
                hard_seconds: seconds,
                lease_seconds: seconds.min(15),
            };
            match BlameBuilds::new(cache).claim(&key, access, limits)? {
                BuildLookup::Claimed(build) => {
                    if with_body_renewal(&build, &op, || {
                        let Some(staged) =
                            stage_body(cache, &build, body, control, pin.budget, &env.observer)?
                        else {
                            return Ok(false);
                        };
                        // No background handoff during the root CAS. Fence it
                        // and unknown-commit confirmation with one live source
                        // operation, never the longer multi-quantum budget.
                        stop()?;
                        if pin.source().operation.deadline() < control.deadline() {
                            pin.rotate(control)?;
                        }
                        let source = pin.source();
                        source.operation.enter(|| {
                            control.check()?;
                            source.check()?;
                            staged.publish(&build, Some(writer), control, &env.observer)
                        })
                    })? != Some(true)
                    {
                        return Err(invalid("graph publication incomplete"));
                    }
                }
                BuildLookup::Pending => {
                    stop()?;
                    if !self.ready(&pin.source(), query, control)? {
                        return Err(invalid("graph publication busy"));
                    }
                }
            }
            pin.source().check()
        };
        op.enter(|| pin.with_renewal(control, publish))
    }

    fn render(
        &self,
        slot: u8,
        index: usize,
        path: &[u8],
        budget: &CapacityBudget,
        shared: &mut Option<SharedCatalog>,
        control: &Control,
    ) -> Result<Option<u64>> {
        let query = Request::from_raw(self.head.tip, path.to_vec())?;
        let source = {
            let _guard = self.io.enter(control)?;
            let source = self.hold(slot, path, budget, control)?;
            if self.ready(&source, &query, control)? {
                return Ok(None);
            }
            source
        };
        let pin = Pin {
            batch: self,
            index,
            path,
            budget,
            identity: source.identity(),
            live: Arc::new(Mutex::new(Reader {
                slot,
                store: RangeStore::new(source, self.env.store.clone(), self.env.files.clone()),
                source_calls: 0,
                last_report: Instant::now(),
            })),
        };
        let (body, _guard) = pin.with_renewal(control, |_| {
            let body = pin.compute(&query, shared, control)?;
            // Keep rotating until the publication lane is actually available.
            Ok((body, self.io.enter(control)?))
        })?;
        // One finite build, even if staging spans multiple short source holds.
        // Start its clock only after admission to the serialized I/O lane.
        let publication = control.bounded_by(Instant::now() + self.publication);
        self.publish(&pin, &query, &body, &publication)?;
        publication.check()?;
        Ok(Some(body.len()))
    }
}

struct Reader {
    slot: u8,
    store: RangeStore,
    source_calls: u64,
    last_report: Instant,
}
type Live = Arc<Mutex<Reader>>;

// The cache lease must retain the actual overlapping source holds, not the
// first snapshot or just its ID. Handoffs and ACL checks are mutually exclusive.
struct GraphAccess {
    live: Live,
    key: ArtifactKey,
    control: Control,
}

impl Access for GraphAccess {
    fn check(&self, key: &ArtifactKey) -> Result<()> {
        let live = self.live.lock().expect("graph publication");
        self.control.check()?;
        check_source(live.store.held(), &self.key, key)?;
        self.control.check()?;
        Ok(())
    }
}

struct Pin<'a> {
    batch: &'a Batch<'a>,
    index: usize,
    path: &'a [u8],
    budget: &'a CapacityBudget,
    identity: SnapshotIdentity,
    live: Live,
}

impl Pin<'_> {
    fn source(&self) -> Arc<Source> {
        self.live.lock().expect("graph hold").store.held().clone()
    }

    // Exactly one rotator. Overlap the two bounded SQL scopes and re-fence
    // the old one *after* obtaining its successor, including during CPU-only
    // work. Crossing a gap would allow stale, locally retained attribution.
    fn rotate(&self, control: &Control) -> Result<()> {
        let slot = self.live.lock().expect("graph hold").slot;
        let other = if slot <= 32 { slot + 32 } else { slot - 32 };
        let next = self.batch.hold(other, self.path, self.budget, control)?;
        let mut live = self.live.lock().expect("graph hold");
        live.store.handoff(next)?;
        live.slot = other;
        Ok(())
    }

    // Stop and join before the final source-fenced CAS, or on every earlier
    // return. The cache build heartbeat must span that handoff without a gap.
    fn with_renewal<T>(
        &self,
        control: &Control,
        work: impl FnOnce(&mut dyn FnMut() -> Result<()>) -> Result<T>,
    ) -> Result<T> {
        if self.source().operation.deadline() >= control.deadline() {
            let result = work(&mut || control.check().map_err(Into::into));
            control.check()?;
            return result;
        }
        let owner = Operation::current().ok_or_else(|| invalid("missing graph operation"))?;
        thread::scope(|scope| {
            let (done, finished) = mpsc::channel::<()>();
            let heartbeat = scope.spawn(move || -> Result<()> {
                loop {
                    let end = self.source().operation.deadline();
                    if end >= control.deadline() {
                        return Ok(());
                    }
                    loop {
                        let pause = end
                            .saturating_duration_since(Instant::now() + self.batch.quantum * 2 / 5);
                        let wait = pause.min(Duration::from_millis(100));
                        if finished.recv_timeout(wait) != Err(mpsc::RecvTimeoutError::Timeout) {
                            return Ok(());
                        }
                        if let Err(stopped) = control.check() {
                            owner.cancel();
                            return Err(stopped.into());
                        }
                        if wait == pause {
                            break;
                        }
                    }
                    owner.enter(|| self.rotate(control)).inspect_err(|_| {
                        control.cancel();
                        owner.cancel();
                    })?;
                }
            });
            let mut active = Some((done, heartbeat));
            let mut stop = || {
                if let Some((done, heartbeat)) = active.take() {
                    drop(done);
                    heartbeat.join().expect("graph heartbeat")?;
                }
                control.check().map_err(Into::into)
            };
            let result = work(&mut stop);
            stop()?;
            result
        })
    }

    fn compute(
        &self,
        query: &Request,
        shared: &mut Option<SharedCatalog>,
        control: &Control,
    ) -> Result<CompletePorcelain> {
        let env = self.batch.env;
        let limits = env.resources.read_limits(&env.options);
        let open = || {
            RangePackSet::new_with_index_limit(
                self,
                self.identity.clone(),
                self.budget.clone(),
                limits,
                crate::capacity_limits::get().pack_objects,
                env.resources.decoder_options(),
                control,
            )
        };
        if shared.is_none() && RangeStore::shareable(&self.source()) {
            *shared = Some(open()?.into_shared(control)?);
        }
        let provider = match shared {
            Some(catalog) => catalog.lane(self, &self.identity, control)?,
            None => open()?,
        }
        .with_prepared_reads()
        // Long walks can exhaust the proof journal on commits and trees
        // before the next large delta. Reverify metadata on every miss.
        .with_blob_verification_journal(control)?;
        let session = SnapshotSession::open(
            provider,
            &self.identity,
            control.clone(),
            self.budget.clone(),
            limits,
        )?;
        let tip = gix_hash::ObjectId::from(query.commit.0);
        if !session.verify_published_blame_commit(&tip)? {
            return Err(invalid("unverified branch commit"));
        }
        let request = BlameRequest {
            commit: &tip,
            path: &query.path,
        };
        let progress = BlameProgress::new();
        let before = session.range_verification_stats();
        let started = Instant::now();
        let blame =
            session.blame_complete_observed(request, &env.options, None, Some(&progress))?;
        let walk = started.elapsed();
        let after = session.range_verification_stats();
        let stats = blame.statistics();
        let reads = progress.snapshot();
        eprintln!(
            "graph_walk target={} walk_ms={} commits={} diffs={} blob_calls={} blob_ms={} sha1_ms={} sha1_bytes={} journal_hits={} avoided_bytes={}",
            self.index,
            walk.as_millis(),
            stats.commits_traversed,
            stats.mapping.computations,
            reads.raw_blob_calls,
            reads.raw_blob_elapsed.as_millis(),
            (after.sha1_time - before.sha1_time).as_millis(),
            after.sha1_bytes - before.sha1_bytes,
            after.journal_hits - before.journal_hits,
            after.avoided_sha1_bytes - before.avoided_sha1_bytes
        );
        if !blame.can_certify_local_attribution() {
            return Err(invalid("graph result is not locally attributable"));
        }
        drop(session);
        Ok(Porcelain::encode_complete(
            &blame,
            control,
            self.budget,
            env.options.output_limit(),
        )?)
    }
}

// Only an actual range/index read borrows the current short operation. CPU
// work and verified decoder state never retain an old SQL hold. Catalog setup
// can span renewals too, including a large series of pack header reads.
impl Pin<'_> {
    fn read<T>(
        &self,
        control: &Control,
        work: impl FnOnce(&RangeStore, &Control) -> Result<T>,
    ) -> Result<T> {
        let mut live = self.live.lock().expect("graph read");
        let store = &live.store;
        let op = &store.held().operation;
        let control = control.bounded_by(op.deadline());
        control.check()?;
        op.check()?;
        let result = op.enter(|| work(store, &control))?;
        op.check()?;
        control.check()?;
        live.source_calls += 1;
        if live.source_calls.is_multiple_of(1024)
            && live.last_report.elapsed() >= Duration::from_secs(600)
        {
            let calls = live.source_calls;
            live.last_report = Instant::now();
            drop(live);
            eprintln!("graph_progress target={} source_calls={calls}", self.index);
        }
        Ok(result)
    }
}

impl IndexedSource for &Pin<'_> {
    fn index_identity(&self, pack: usize) -> Result<(u64, [u8; 32])> {
        self.live
            .lock()
            .expect("graph index")
            .store
            .index_identity(pack)
    }
}
impl PackSource for &Pin<'_> {
    fn pack_count(&self) -> usize {
        self.live.lock().expect("graph catalog").store.pack_count()
    }
    fn pack_size(&self, pack: usize) -> Result<u64> {
        self.live
            .lock()
            .expect("graph catalog")
            .store
            .pack_size(pack)
    }
    fn pack_hash(&self, pack: usize) -> Result<gix_hash::ObjectId> {
        self.live
            .lock()
            .expect("graph catalog")
            .store
            .pack_hash(pack)
    }
    fn pack_digest(&self, pack: usize) -> Result<[u8; 32]> {
        self.live
            .lock()
            .expect("graph catalog")
            .store
            .pack_digest(pack)
    }
    fn discard_cached(&self, pack: usize) {
        self.live
            .lock()
            .expect("graph catalog")
            .store
            .discard_cached(pack);
    }
    fn index(
        &self,
        pack: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<CapacityBuffer> {
        self.read(control, |s, c| s.index(pack, c, budget))
    }
    fn shared_index(&self, pack: usize, control: &Control) -> Result<Option<Arc<SharedIndex>>> {
        self.read(control, |s, c| s.shared_index(pack, c))
    }
    fn read_exact(
        &self,
        pack: usize,
        offset: u64,
        output: &mut [u8],
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<()> {
        self.read(control, |s, c| {
            s.read_exact(pack, offset, output, c, budget)
        })
    }
    fn read_shared(
        &self,
        pack: usize,
        offset: u64,
        length: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<SharedRange> {
        self.read(control, |s, c| {
            s.read_shared(pack, offset, length, c, budget)
        })
    }
}

#[derive(Default)]
pub(super) struct Progress<'a> {
    pub finished: usize,
    pub failed: usize,
    pub interrupted: Option<&'a [u8]>,
    wrote: bool,
}

// Start one wave of long histories before the lexical tail. Retain at most
// one borrowed candidate per lane, not another list of all selected paths.
// The original byte-order ordinal remains the stable diagnostic identifier.
pub(super) fn schedule<'a>(
    paths: Range<'a, Vec<u8>>,
    changes: Option<&BTreeMap<Vec<u8>, u32>>,
    width: usize,
) -> impl Iterator<Item = (usize, &'a Vec<u8>)> + use<'a> {
    let mut first = BinaryHeap::new();
    if width > 1
        && let Some(changes) = changes
        && paths.clone().nth(width).is_some()
    {
        for (index, path) in paths.clone().enumerate() {
            let item = (Reverse(changes[path]), index, path);
            if first.len() < width {
                first.push(item);
            } else if item < *first.peek().expect("full first wave") {
                *first.peek_mut().expect("full first wave") = item;
            }
        }
    }
    let mut promoted: Vec<_> = first.iter().map(|&(_, i, _)| i).collect();
    promoted.sort_unstable();
    let mut skip = promoted.into_iter().peekable();
    let rest = paths
        .enumerate()
        .filter(move |(i, _)| skip.next_if_eq(i).is_none());
    first
        .into_sorted_vec()
        .into_iter()
        .map(|(_, i, path)| (i, path))
        .chain(rest)
}

pub(super) fn warm<'a>(
    env: &Environment,
    head: &Head,
    claim: &Claim,
    paths: Range<'a, Vec<u8>>,
    changes: Option<&BTreeMap<Vec<u8>, u32>>,
    limits: Limits,
    duration: Duration,
) -> Result<Progress<'a>> {
    let count = paths.clone().count();
    if count == 0 {
        return Ok(Progress::default());
    }
    let batch = Batch {
        env,
        head,
        quantum: limits.quantum,
        publication: limits.graph_publish,
        enroll: Gate::default(),
        io: Gate::default(),
    };
    let width = limits.lanes.min(count);
    let bytes = limits.bytes / width;
    eprintln!("graph_start targets={count} lanes={width} lane_bytes={bytes}");
    let queue = Mutex::new((
        schedule(paths.clone(), changes, width),
        Progress::default(),
        vec![None; width],
    ));
    thread::scope(|scope| {
        for slot in 1..=width as u8 {
            let queue = &queue;
            let batch = &batch;
            scope.spawn(move || {
                let mut shared = None;
                let budget = CapacityBudget::new(bytes);
                loop {
                    let (index, path, start, op, control) = {
                        let mut q = queue.lock().expect("graph queue");
                        if q.1.interrupted.is_some() { break; }
                        let Some((index, path)) = q.0.next() else { break };
                        let start = Instant::now();
                        let op = Operation::until(start + duration);
                        let control = Control::new(op.deadline());
                        q.2[slot as usize - 1] = Some(control.clone());
                        (index, path, start, op, control)
                    };
                    let result = op.enter(|| batch.render(slot, index, path, &budget, &mut shared, &control));
                    let lost = result.is_err() && Operation::new(5).enter(|| claim.renew()).is_err();
                    let elapsed = start.elapsed().as_secs();
                    let mut queue = queue.lock().expect("graph queue");
                    queue.2[slot as usize - 1] = None;
                    if lost && queue.1.interrupted.is_none() {
                        queue.1.interrupted = Some(path);
                        for lane in queue.2.iter().flatten() {
                            lane.cancel();
                        }
                    }
                    let progress = &mut queue.1;
                    progress.finished += 1;
                    let finished = progress.finished;
                    match result {
                        Ok(Some(bytes)) => {
                            progress.wrote = true;
                            eprintln!("graph_ready target={index} finished={finished} bytes={bytes} elapsed_s={elapsed}");
                        }
                        Ok(None) => {}
                        Err(err) => {
                            progress.failed += 1;
                            let reason = match err.downcast_ref::<BlameError>() {
                                Some(BlameError::Capacity(_)) => "capacity",
                                Some(BlameError::WorkLimit) => "work_limit",
                                Some(BlameError::BlobTooLarge) => "blob_limit",
                                Some(BlameError::OutputTooLarge) => "output_limit",
                                Some(BlameError::Stopped(_)) => "stopped",
                                Some(_) => "attribution",
                                None if lost => "ownership",
                                None => "source_or_cache",
                            };
                            eprintln!("graph_failed target={index} finished={finished} elapsed_s={elapsed} reason={reason}");
                        }
                    }
                }
            });
        }
    });
    let (_, progress, _) = queue.into_inner().expect("graph queue");
    if progress.interrupted.is_some() {
        return Ok(progress);
    }
    if progress.failed == 0 && progress.wrote {
        let budget = CapacityBudget::new(limits.bytes);
        for path in paths {
            let op = Operation::until(Instant::now() + limits.quantum);
            let held = acquire(Target::Head(head, path), &budget, &op, None)?;
            let query = Request::from_raw(head.tip, held.path)?;
            if !batch.ready(&held.source, &query, &Control::new(op.deadline()))? {
                return Err(invalid("graph body did not pass authenticated readback"));
            }
        }
    }
    if progress.failed == 0 {
        eprintln!("graph_confirmed authenticated_bodies={count}");
    }
    Ok(progress)
}

#[test]
fn expired_or_cancelled_lane_cannot_enter_the_publication_gate() {
    let gate = Gate::default();
    let live = Control::new(Instant::now() + Duration::from_secs(10));
    let publishing = gate.enter(&live).unwrap();
    let expired = Control::new(Instant::now());
    assert!(gate.enter(&expired).is_err());
    let cancelled = Control::new(live.deadline());
    cancelled.cancel();
    assert!(gate.enter(&cancelled).is_err());
    drop(publishing);
    assert!(gate.enter(&cancelled).is_err());
    assert!(gate.enter(&live).is_ok());
}
