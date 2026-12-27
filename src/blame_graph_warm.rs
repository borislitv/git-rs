//! Long ordinary attribution for a dedicated repository with merge history.
//! Each lane owns its own budget and decoder. Only the local, complete result
//! is publishable. Neither a census hit nor a build claim proves readiness.
use super::{Environment, Head, Source, Target, initial::Limits, warm::Claim};
use crate::{
    Result,
    blame::{Request, SourceAccess, artifact_key, lookup, publish_body, with_body_renewal},
    derived_cache::{BlameBuilds, BuildLimits, BuildLookup},
    invalid,
    object_source::{RangeStore, WarmSource},
    process::Operation,
};
use git_rs_core::{
    CapacityBudget, CapacityBuffer, Control, SnapshotIdentity, SnapshotSession,
    blame::{BlameError, BlameRequest},
    pack::ranges::{
        IndexedSource, PackSource, RangePackSet, SharedCatalog, SharedIndex, SharedRange,
    },
    porcelain::{CompletePorcelain, Porcelain},
};
use std::{
    collections::btree_set::Range,
    sync::{Arc, Mutex, mpsc},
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

// Only complete, digest-verified pack bytes enter the cache. Use short GETs
// and replace the single discovery hold between ranges, not during a GET.
pub(super) fn preload(
    env: &Environment,
    head: &Head,
    limits: Limits,
    duration: Duration,
) -> Result<()> {
    const RANGE: usize = 64 << 20;
    let budget = CapacityBudget::new(limits.bytes);
    let load = |end: Instant| -> Result<_> {
        let op = Operation::until(end.min(Instant::now() + limits.quantum));
        Ok(acquire(Target::Head(head, &[]), &budget, &op, None)?.source)
    };
    let first = load(Instant::now() + limits.quantum)?;
    let reader = RangeStore::new(first, env.store.clone(), env.files.clone());
    if !reader.is_dense() {
        return Ok(());
    }
    let identity = reader.held().identity();
    let count = reader.pack_count();
    drop(reader);
    for ordinal in 0..count {
        let op = Operation::until(Instant::now() + duration);
        let control = Control::new(op.deadline());
        op.enter(|| -> Result<()> {
            let mut source = load(op.deadline())?;
            if source.identity() != identity {
                return Err(invalid("catalog advanced during preload"));
            }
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
                        if source.operation.deadline() < op.deadline()
                            && source.operation.deadline() <= Instant::now() + limits.quantum / 2
                        {
                            source.check()?;
                            drop(source);
                            source = load(op.deadline())?;
                            if source.identity() != identity
                                || source.snapshot.packs.get(ordinal) != Some(&pack)
                            {
                                return Err(invalid("pack changed during preload"));
                            }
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
                    source.check()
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

struct Batch<'a> {
    env: &'a Environment,
    head: &'a Head,
    quantum: Duration,
    // Serialize only competing SQL enrollment and whole-body I/O. Decoding,
    // diffing and rendering run concurrently within the per-lane budgets.
    enroll: Mutex<()>,
    io: Mutex<()>,
}

impl Batch<'_> {
    fn hold(
        &self,
        slot: u8,
        path: &[u8],
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<Arc<Source>> {
        let _guard = self.enroll.lock().expect("graph enrollment");
        control.check()?;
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
        source: &Arc<Source>,
        query: &Request,
        body: &CompletePorcelain,
        budget: &CapacityBudget,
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
        let op = &source.operation;
        op.enter(|| {
            let control = control.bounded_by(op.deadline());
            control.check()?;
            source.check()?;
            let key = artifact_key(
                &source.snapshot,
                &self.head.principal,
                query,
                &env.options,
                env.resources,
            )?;
            let seconds = control.remaining().as_secs() as i32;
            let access = Arc::new(SourceAccess {
                source: source.clone(),
                key: key.clone(),
            });
            let limits = BuildLimits {
                hard_seconds: seconds,
                lease_seconds: seconds.min(15),
            };
            match BlameBuilds::new(cache).claim(&key, access, limits)? {
                BuildLookup::Claimed(build) => {
                    if with_body_renewal(&build, op, || {
                        publish_body(
                            cache,
                            &build,
                            body,
                            Some(writer),
                            &control,
                            budget,
                            &env.observer,
                        )
                    })? != Some(true)
                    {
                        return Err(invalid("graph publication incomplete"));
                    }
                }
                BuildLookup::Pending if self.ready(source, query, &control)? => {}
                BuildLookup::Pending => return Err(invalid("graph publication busy")),
            }
            source.check()
        })
    }

    fn render(
        &self,
        slot: u8,
        path: &[u8],
        budget: &CapacityBudget,
        shared: &mut Option<SharedCatalog>,
        control: &Control,
    ) -> Result<Option<u64>> {
        let query = Request::from_raw(self.head.tip, path.to_vec())?;
        let source = {
            let _guard = self.io.lock().expect("graph cache probe");
            let source = self.hold(slot, path, budget, control)?;
            if self.ready(&source, &query, control)? {
                return Ok(None);
            }
            source
        };
        let pin = Pin {
            batch: self,
            path,
            budget,
            identity: source.identity(),
            live: Mutex::new((
                slot,
                RangeStore::new(source, self.env.store.clone(), self.env.files.clone()),
            )),
        };
        let (body, _guard) = pin.with_renewal(control, || {
            let body = pin.compute(&query, shared, control)?;
            // Keep rotating until the publication lane is actually available.
            Ok((body, self.io.lock().expect("graph publication")))
        })?;
        // Both attribution and the heartbeat have finished. Transfer once more
        // to give staging a full quantum without extending the path deadline.
        pin.rotate(control)?;
        self.publish(&pin.source(), &query, &body, budget, control)?;
        control.check()?;
        Ok(Some(body.len()))
    }
}

struct Pin<'a> {
    batch: &'a Batch<'a>,
    path: &'a [u8],
    budget: &'a CapacityBudget,
    identity: SnapshotIdentity,
    live: Mutex<(u8, RangeStore)>,
}

impl Pin<'_> {
    fn source(&self) -> Arc<Source> {
        self.live.lock().expect("graph hold").1.held().clone()
    }

    // Exactly one rotator. Overlap the two bounded SQL scopes and re-fence
    // the old one *after* obtaining its successor, including during CPU-only
    // work. Crossing a gap would allow stale, locally retained attribution.
    fn rotate(&self, control: &Control) -> Result<()> {
        let slot = self.live.lock().expect("graph hold").0;
        let other = if slot <= 32 { slot + 32 } else { slot - 32 };
        let next = self.batch.hold(other, self.path, self.budget, control)?;
        let mut live = self.live.lock().expect("graph hold");
        live.1.handoff(next)?;
        live.0 = other;
        Ok(())
    }

    fn with_renewal<T>(&self, control: &Control, work: impl FnOnce() -> Result<T>) -> Result<T> {
        thread::scope(|scope| {
            let (done, finished) = mpsc::channel::<()>();
            let heartbeat = scope.spawn(move || -> Result<()> {
                loop {
                    let end = self.source().operation.deadline();
                    if end >= control.deadline() {
                        return Ok(());
                    }
                    let pause =
                        end.saturating_duration_since(Instant::now() + self.batch.quantum * 2 / 5);
                    if finished.recv_timeout(pause) != Err(mpsc::RecvTimeoutError::Timeout) {
                        return Ok(());
                    }
                    self.rotate(control).inspect_err(|_| control.cancel())?;
                }
            });
            let result = work();
            drop(done);
            heartbeat.join().expect("graph heartbeat")?;
            control.check()?;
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
        let blame = session.blame_complete(request, &env.options)?;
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
        let live = self.live.lock().expect("graph read");
        let store = &live.1;
        let op = &store.held().operation;
        let control = control.bounded_by(op.deadline());
        control.check()?;
        op.check()?;
        let result = op.enter(|| work(store, &control))?;
        op.check()?;
        control.check()?;
        Ok(result)
    }
}

impl IndexedSource for &Pin<'_> {
    fn index_identity(&self, pack: usize) -> Result<(u64, [u8; 32])> {
        self.live
            .lock()
            .expect("graph index")
            .1
            .index_identity(pack)
    }
}
impl PackSource for &Pin<'_> {
    fn pack_count(&self) -> usize {
        self.live.lock().expect("graph catalog").1.pack_count()
    }
    fn pack_size(&self, pack: usize) -> Result<u64> {
        self.live.lock().expect("graph catalog").1.pack_size(pack)
    }
    fn pack_hash(&self, pack: usize) -> Result<gix_hash::ObjectId> {
        self.live.lock().expect("graph catalog").1.pack_hash(pack)
    }
    fn pack_digest(&self, pack: usize) -> Result<[u8; 32]> {
        self.live.lock().expect("graph catalog").1.pack_digest(pack)
    }
    fn discard_cached(&self, pack: usize) {
        self.live
            .lock()
            .expect("graph catalog")
            .1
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

pub(super) fn warm<'a>(
    env: &Environment,
    head: &Head,
    claim: &Claim,
    paths: Range<'a, Vec<u8>>,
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
        enroll: Mutex::new(()),
        io: Mutex::new(()),
    };
    let width = limits.lanes.min(count);
    let bytes = limits.bytes / width;
    eprintln!("graph_start targets={count} lanes={width} lane_bytes={bytes}");
    let queue = Mutex::new((
        paths.clone().enumerate(),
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
                    let result = op.enter(|| batch.render(slot, path, &budget, &mut shared, &control));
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
