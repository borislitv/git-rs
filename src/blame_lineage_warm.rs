//! Adaptive linear work. Window identity is its immutable start, not a lane
//! number. A new process walks authenticated continuations to the first gap.
use super::{Completion, Limits, session};
use crate::{
    Result,
    blame::{
        derive::{
            Environment,
            segments::{Parent, Parents},
        },
        lineage::{BundleRead, IndexFull, Store, extend_index},
    },
    invalid,
    metadata::warm::{Head, Target},
    object_source::{RangeStore, Source},
};
use git_rs_core::{
    CapacityBudget, CapacityBuffer, CapacityError, Control, SnapshotSession,
    blame::{
        BlameError, BlameRequest,
        lineage::{LocalBlock, LocalSpan},
    },
    pack::ranges::SharedCatalog,
};
use std::{
    thread,
    time::{Duration, Instant},
};

type Id = [u8; 20];
const ROOT: Id = [0; 20];

#[derive(Clone, Copy)]
struct Window {
    start: Id,
    end: Id,
    steps: usize,
}

fn plan(
    store: &Store<'_>,
    parents: &Parents,
    mut cursor: Id,
    width: usize,
    steps: usize,
) -> Result<Option<Vec<Window>>> {
    let mut windows = Vec::with_capacity(width);
    for _ in 0..width {
        let start = cursor;
        let mut chain = Vec::with_capacity(steps);
        for _ in 0..steps {
            match parents.get(&gix_hash::ObjectId::from(cursor)) {
                Some(Parent::One(id)) => cursor = id.as_slice().try_into()?,
                Some(Parent::Root) => {
                    cursor = ROOT;
                    break;
                }
                _ => return Ok(None),
            }
            chain.push(cursor);
        }
        // A fast-forward can shift the old tip by less than a window.
        let hit = store.boundary(&chain)?;
        let count = if let Some(i) = hit {
            cursor = chain[i];
            i + 1
        } else {
            chain.len() + usize::from(cursor == ROOT)
        };
        windows.push(Window {
            start,
            end: cursor,
            steps: count,
        });
        if cursor == ROOT || hit.is_some() {
            break;
        }
    }
    Ok(Some(windows))
}

struct Schedule {
    width: usize,
    steps: usize,
    max_width: usize,
    max_steps: usize,
}
impl Schedule {
    fn new(limits: Limits) -> Self {
        let steps = limits.edges.min(64);
        Self {
            width: limits.lanes,
            steps,
            max_width: limits.lanes,
            max_steps: steps,
        }
    }
    fn pressure(&mut self) -> bool {
        if self.width > 1 {
            self.width = self.width.div_ceil(2);
        } else if self.steps > 1 {
            self.steps = self.steps.div_ceil(2);
        } else {
            return false;
        }
        true
    }
    fn success(&mut self, time: Duration, bound: Duration) {
        if time > bound / 2 {
            self.steps = self.steps.div_ceil(2);
        } else if time < bound / 4 {
            if self.steps < self.max_steps {
                self.steps = (self.steps * 2).min(self.max_steps);
            } else {
                self.width = (self.width + 1).min(self.max_width);
            }
        }
    }
}

#[test]
fn container_limits_and_pressure_bound_parallelism() {
    let mut limits = Limits {
        total: Duration::from_secs(7200),
        quantum: Duration::from_secs(300),
        slices: 4096,
        edges: 256,
        lanes: 1,
        bytes: 0,
        range_bytes: 0,
        adaptive: false,
        graph: None,
        graph_publish: Duration::from_secs(300),
        pause: Duration::ZERO,
    };
    assert!(limits.scale(3 << 30, 2000, 8).is_err());
    assert!(limits.scale(4 << 30, 0, 8).is_err());
    for (memory, milli, available, lanes) in [
        (4, 500, 8, 1),
        (4, 32000, 32, 4),
        (64, 32000, 12, 12),
        (64, 32000, 64, 32),
    ] {
        limits.scale(memory << 30, milli, available).unwrap();
        assert_eq!(limits.bytes, memory << 29);
        assert_eq!(limits.range_bytes, memory << 28);
        assert_eq!(limits.lanes, lanes);
    }
    let mut schedule = Schedule::new(limits);
    assert_eq!((schedule.width, schedule.steps), (32, 64));
    for _ in 0..5 {
        assert!(schedule.pressure());
    }
    assert_eq!((schedule.width, schedule.steps), (1, 64));
    for _ in 0..6 {
        assert!(schedule.pressure());
    }
    assert!(!schedule.pressure());
    assert_eq!((schedule.width, schedule.steps), (1, 1));
    for _ in 0..60 {
        schedule.success(Duration::from_secs(1), limits.quantum);
    }
    assert_eq!((schedule.width, schedule.steps), (32, 64));
    schedule.success(Duration::from_secs(200), limits.quantum);
    assert_eq!(schedule.steps, 32);
}

enum Progress {
    Next,
    Fallback,
    Done,
    Reduce,
}

fn recover_index(result: Result<Progress>, control: &Control) -> Result<Progress> {
    match result {
        // Drop the entire prefix and let the bounded segmented producer
        // start at the physical tip. Never compact or re-sign restored bytes.
        Err(error) if error.is::<IndexFull>() => {
            control.check()?;
            Ok(Progress::Fallback)
        }
        other => other,
    }
}

#[test]
fn oversized_restoration_releases_the_prefix_for_physical_fallback() {
    // Scale down admission rather than allocating a full-size index. The
    // second record fits by itself but not together with the first.
    let budget = CapacityBudget::new(128);
    let control = Control::new(Instant::now() + Duration::from_secs(5));
    let restore = || -> Result<Progress> {
        let mut wire = budget.buffer(128)?;
        extend_index(&mut wire, &[1; 80], &control)?;
        extend_index(&mut wire, &[2; 80], &control)?;
        Ok(Progress::Done)
    };
    assert!(matches!(
        recover_index(restore(), &control),
        Ok(Progress::Fallback)
    ));
    assert_eq!(budget.used(), 0);
    control.cancel();
    assert!(recover_index(restore(), &control).is_err());
}

fn flush(
    local: &mut Option<LocalSpan>,
    wire: &mut CapacityBuffer,
    store: &Store<'_>,
    control: &Control,
) -> Result<()> {
    if let Some(span) = local.take() {
        store.append_projection(wire, span, control)?;
    }
    Ok(())
}

type Produced = Result<Option<LocalBlock>>;

fn parallel(batch: &[Window], work: impl Fn(Window) -> Produced + Sync) -> Result<Vec<Produced>> {
    thread::scope(|scope| {
        let mut handles = Vec::new();
        for &window in &batch[1..] {
            let work = &work;
            handles.push(
                thread::Builder::new()
                    .name("lineage".into())
                    .spawn_scoped(scope, move || work(window))?,
            );
        }
        let mut results = vec![work(batch[0])];
        for h in handles {
            results.push(h.join().map_err(|_| invalid("lineage worker panicked"))?);
        }
        Ok(results)
    })
}

// Only admitted bytes and producer state cross a scheduling turn. No source,
// shared decoder, cache handle, claim or deadline is retained. The immutable
// signed records remain the recovery path on eviction or process restart.
pub(super) struct Checkpoint {
    target: super::Target,
    pub(super) remaining: Duration,
    progress: Prefix,
}

impl Checkpoint {
    pub(super) fn cost(&self) -> usize {
        // Includes the bounded target (raw path, branch and principal).
        self.progress.budget.used() + 8192
    }
}

struct Prefix {
    budget: CapacityBudget,
    wire: CapacityBuffer,
    local: Option<LocalSpan>,
    cursor: Id,
    repair: Option<(Id, usize)>,
    schedule: Schedule,
    fresh: usize,
    reused: usize,
    windows: u64,
}

fn graph_room(fresh: usize, reused: usize, steps: usize, next: Id, limit: usize) -> Result<()> {
    // All nonterminal steps consume an edge, not the final endpoint.
    if fresh
        .checked_add(reused)
        .and_then(|n| n.checked_add(steps))
        .and_then(|n| n.checked_add(usize::from(next != ROOT)))
        .is_none_or(|n| n > limit)
    {
        return Err(invalid("lineage graph bound exceeded"));
    }
    Ok(())
}

#[test]
fn graph_limit_includes_restored_steps_and_open_endpoint() {
    assert!(graph_room(1, 5, 2, ROOT, 8).is_ok());
    assert!(graph_room(1, 5, 2, [1; 20], 8).is_err());
    assert!(graph_room(1, 5, 3, ROOT, 8).is_err());
    assert!(graph_room(0, 1, usize::MAX, ROOT, 8).is_err());
}

pub(super) fn build(
    env: &Environment,
    (head, path): (&Head, &[u8]),
    limits: Limits,
    end: Instant,
    parents: &Parents,
    resume: &mut super::Resume,
    mut yield_after_progress: impl FnMut() -> Result<bool>,
) -> Result<Option<Completion>> {
    let floor = std::mem::take(&mut resume.lineage_floor);
    let mut previous = None;
    let Prefix {
        budget,
        mut wire,
        mut local,
        mut cursor,
        mut repair,
        mut schedule,
        mut fresh,
        mut reused,
        mut windows,
    } = if let Some(saved) = resume.lineage.take() {
        previous = Some(saved.target);
        saved.progress
    } else {
        let budget = CapacityBudget::new(limits.bytes);
        Prefix {
            wire: budget.buffer(0)?,
            budget,
            local: None,
            cursor: head.tip.0,
            repair: None,
            schedule: Schedule::new(limits),
            fresh: 0,
            reused: 0,
            windows: 0,
        }
    };
    let mut shared: Option<SharedCatalog> = None;
    let read = env.resources.read_limits(&env.options);
    let graph_limit = read
        .max_graph_objects
        .min(read.max_graph_edges.saturating_add(1));
    loop {
        let started = Instant::now();
        if started >= end {
            return Err(invalid(
                "lineage pass time exhausted; saved blocks retained",
            ));
        }
        let before = fresh;
        let mut suspend = None;
        let op = limits.operation(end);
        let control = Control::new(op.deadline());
        let progress = op.enter(|| -> Result<Progress> {
            let Some(held) = Source::acquire_warm(Target::Head(head, path), op.clone(), &budget)? else {
                return Err(invalid("lineage source busy or changed"));
            };
            let source = &held.source;
            let store = Store::new(env, source, &held.principal, path)?;
            if let Some(target) = previous.take() {
                target.check(&held)?;
                // A different replica may have finished while this one
                // served another repository. Never republish its result.
                if let BundleRead::Complete(base) = store.bundle(&head.tip.0, &budget, &control)? {
                    graph_room(0, 0, base.steps, ROOT, graph_limit)?;
                    return Ok(Progress::Done);
                }
            }
            let base = if cursor == ROOT {
                None
            } else {
                match store.bundle(&cursor, &budget, &control)? {
                    BundleRead::Complete(base) => {
                        graph_room(fresh, reused, base.steps, ROOT, graph_limit)?;
                        Some(base)
                    }
                    BundleRead::Gap { prefix, steps, next } if cursor == head.tip.0 && repair.is_none() => {
                        // A ready immutable tip cannot be claimed again. Keep
                        // its original frames and rebuild only the missing key.
                        graph_room(fresh, reused, steps, next, graph_limit)?;
                        repair = Some((next, prefix.as_slice().len()));
                        wire = prefix;
                        reused = steps;
                        cursor = next;
                        return Ok(Progress::Next);
                    }
                    BundleRead::Gap { .. } | BundleRead::Miss => None,
                }
            };
            if cursor == ROOT || base.is_some() {
                if cursor == head.tip.0 {
                    // The ordered chain of writer proofs already covers this immutable target.
                    return Ok(Progress::Done);
                }
                flush(&mut local, &mut wire, &store, &control)?;
                let mut publish_len = wire.as_slice().len();
                if let Some(base) = base {
                    reused += base.steps;
                    extend_index(&mut wire, base.bytes.as_slice(), &control)?;
                    // Keep the new prefix only when the base is permanent. Flatten
                    // periodically to bound the number of manifests read per lookup.
                    if !base.linkable { publish_len = wire.as_slice().len(); }
                }
                drop(shared.take());
                let session = session(env, source, &budget, &control)?;
                let len = store.render(&session, head.tip.0, wire.as_slice(), &budget, &control)?.len();
                let (publish_id, start) = repair.unwrap_or((head.tip.0, 0));
                if repair.is_some() {
                    if cursor == publish_id {
                        // Another worker filled the gap before this quantum.
                        return Ok(Progress::Done);
                    }
                    // Flatten the continuation to stay within the depth bound
                    // even when the retained prefix already has seven layers.
                    publish_len = wire.as_slice().len();
                    // The new root must also pass standalone physical replay.
                    store.render(&session, publish_id, &wire.as_slice()[start..], &budget, &control)?;
                }
                store.publish(&publish_id, &wire.as_slice()[start..publish_len], &control)?;
                let publish_len = publish_len - start;
                eprintln!("lineage_ready fresh={fresh} reused={reused} index_bytes={publish_len} porcelain_bytes={len}");
                return Ok(Progress::Done);
            }
            for restored in 1..=64 {
                let Some((frame, next, steps)) = store.load(&cursor, &budget, &control)? else {break};
                graph_room(fresh, reused, steps, next, graph_limit)?;
                flush(&mut local, &mut wire, &store, &control)?;
                extend_index(&mut wire, frame.as_slice(), &control)?;
                cursor = next;
                reused += steps;
                if restored == 64 || cursor == ROOT || control.remaining() < limits.quantum / 2 {
                    // Restoring many old blocks can itself take several turns.
                    // On eviction, pass the old frontier before yielding again.
                    if cursor != ROOT && fresh + reused > floor && yield_after_progress()? {
                        suspend = Some(super::Target::bind(&held)?);
                    }
                    return Ok(Progress::Next);
                }
            }
            if windows >= limits.slices {
                return Err(invalid("lineage pass budget exhausted; saved blocks retained"));
            }
            let width = schedule.width.min((limits.slices - windows) as usize);
            let Some(batch) = plan(&store, parents, cursor, width, schedule.steps)? else {
                return Ok(Progress::Fallback);
            };
            graph_room(
                fresh,
                reused,
                batch.iter().map(|w| w.steps).sum(),
                batch.last().expect("nonempty lineage plan").end,
                graph_limit,
            )?;
            let compute = Control::new(op.deadline() - control.remaining() / 8);
            if shared.is_none() && RangeStore::shareable(source) {
                // One decoder quota for the entire job, not per thread. Leave
                // 3/4 of admission for live deltas, diffs, journals and output.
                let mut options = env.resources.decoder_options();
                options.cache_bytes = limits.bytes / 4;
                let provider = RangeStore::open_with_decoder_options(
                    source.clone(), env.store.clone(), env.files.clone(), budget.clone(), read, options, &compute,
                )?;
                shared = Some(provider.into_shared(&compute)?);
                source.check()?;
            }
            let catalog = shared.as_ref();
            let results = parallel(&batch, |w| {
                op.enter(|| {
                    let lane = if let Some(catalog) = catalog {
                        let provider = RangeStore::lane(source.clone(), env.store.clone(), env.files.clone(), catalog, &compute)?
                            .with_prepared_reads().with_verification_journal(&compute)?;
                        SnapshotSession::open(provider, &source.identity(), compute.clone(), budget.clone(), read)?
                    } else {
                        session(env, source, &budget, &compute)?
                    };
                    let commit = gix_hash::ObjectId::from(w.start);
                    Ok(lane.lineage_block(BlameRequest { commit: &commit, path }, w.steps)?)
                })
            })?;
            let mut outcome = Progress::Next;
            for (w, result) in batch.iter().zip(results) {
                let block = match result {
                    Ok(Some(block)) => block,
                    Ok(None) => return Ok(Progress::Fallback),
                    Err(err) if err.is::<CapacityError>() || matches!(err.downcast_ref::<BlameError>(),
                        Some(BlameError::Capacity(_) | BlameError::OutputTooLarge | BlameError::Stopped(_))) => {
                        control.check()?;
                        outcome = Progress::Reduce;
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                if block.next().map_or(ROOT, |v| v.commit) != w.end || block.steps() != w.steps {
                    return Err(invalid("lineage census endpoint mismatch"));
                }
                store.save(&w.start, &block, &budget, &control)?;
                windows += 1;
                if cursor == w.start {
                    if local.is_none() { local = Some(LocalSpan::new(cursor, &budget)?); }
                    let span = local.as_mut().expect("physical span");
                    span.push(&block, &control)?;
                    cursor = w.end;
                    fresh += w.steps;
                    if span.steps() >= 4096 || span.len_bytes() >= 4 << 20 || windows == limits.slices {
                        flush(&mut local, &mut wire, &store, &control)?;
                    }
                }
            }
            source.check()?;
            if crate::metrics::timing_details_enabled() && let Some(shared) = &shared {
                let stats = shared.statistics(&control)?;
                eprintln!("lineage_decoder hits={} decodes={} cache_bytes={} admitted_bytes={}",
                    stats.hits, stats.decodes, stats.entry_bytes, budget.used());
            }
            // Do not yield on pressure alone or on reconstructing lost work.
            if cursor != ROOT && fresh > before && fresh + reused > floor && yield_after_progress()? {
                suspend = Some(super::Target::bind(&held)?);
            }
            Ok(outcome)
        });
        let progress = recover_index(progress, &control)?;
        if crate::metrics::timing_details_enabled() {
            eprintln!(
                "lineage_quantum lanes={} steps={} elapsed_ms={} fresh={fresh} reused={reused} pressure={}",
                schedule.width,
                schedule.steps,
                started.elapsed().as_millis(),
                matches!(progress, Progress::Reduce)
            );
        }
        match progress {
            Progress::Done => return Ok(Some(Completion::Ready)),
            Progress::Fallback => return Ok(None),
            Progress::Reduce => {
                if !schedule.pressure() {
                    return Ok(None);
                }
            }
            Progress::Next => schedule.success(started.elapsed(), limits.quantum),
        }
        if let Some(target) = suspend {
            resume.lineage_floor = fresh + reused;
            resume.lineage = Some(Box::new(Checkpoint {
                target,
                remaining: end.saturating_duration_since(Instant::now()),
                progress: Prefix {
                    budget,
                    wire,
                    local,
                    cursor,
                    repair,
                    schedule,
                    fresh,
                    reused,
                    windows,
                },
            }));
            return Ok(Some(Completion::Suspended));
        }
        thread::sleep(
            limits
                .pause
                .min(end.saturating_duration_since(Instant::now())),
        );
    }
}
