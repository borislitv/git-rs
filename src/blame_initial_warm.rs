//! Explicit single-invocation initial warming. Only a promptly reduced local
//! summary crosses quanta; no snapshot, provider, cache claim or hold does.
use super::super::{
    Request, SourceAccess, artifact_key, body_stage_time, completed,
    derive::{self, Environment},
    lookup, optional_body_io, publish_body, with_body_renewal,
};
use crate::{
    Result,
    derived_cache::{BlameBuilds, BuildLimits, BuildLookup, MAX_CHUNK_BYTES},
    invalid,
    object_source::{RangeStore, WarmSource},
    process::Operation,
    repository::blame_source::Source,
};
use git_rs_core::{
    CapacityBudget, Control, SnapshotSession,
    blame::{BlameRequest, segments::LocalSegmentRun},
    porcelain::Porcelain,
};
use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

#[path = "blame_lineage_warm.rs"]
mod lineage;

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub total: Duration,
    pub(super) quantum: Duration,
    slices: u64,
    edges: usize,
    pub(super) lanes: usize,
    pub(super) bytes: usize,
    pub range_bytes: usize,
    pub adaptive: bool,
    pub(super) graph: Option<Duration>,
    pub(super) graph_publish: Duration,
    pause: Duration,
}

impl Limits {
    pub fn load(seconds: u64) -> Result<Self> {
        use super::setting;
        let pause = if std::env::var_os("GIT_RS_WARM_QUANTUM_PAUSE_MS").is_some() {
            setting("GIT_RS_WARM_QUANTUM_PAUSE_MS", 1, 5000)?
        } else {
            0
        };
        let adaptive = std::env::var_os("GIT_RS_WARM_MEMORY_LIMIT_BYTES").is_some();
        let mut limits = Self {
            total: Duration::from_secs(setting("GIT_RS_WARM_INITIAL_SECONDS", 600, 7200)?),
            quantum: Duration::from_secs(seconds),
            slices: setting(
                "GIT_RS_WARM_INITIAL_SEGMENTS",
                2048,
                if adaptive { 65536 } else { 4096 },
            )?,
            edges: setting("GIT_RS_WARM_SEGMENT_EDGES", 256, 16384)? as usize,
            lanes: (setting("GIT_RS_WARM_INITIAL_LANES", 1, 16)? as usize)
                .min(thread::available_parallelism().map_or(1, |n| n.get())),
            bytes: (setting("GIT_RS_WARM_INITIAL_MIB", 4096, 32768)? as usize) << 20,
            range_bytes: (setting("GIT_RS_WARM_INITIAL_RANGE_MIB", 32, 1024)? as usize) << 20,
            pause: Duration::from_millis(pause),
            adaptive: false,
            graph: None,
            graph_publish: Duration::from_secs(seconds),
        };
        if adaptive {
            let memory = setting("GIT_RS_WARM_MEMORY_LIMIT_BYTES", 0, isize::MAX as u64)? as usize;
            let cpu = setting("GIT_RS_WARM_CPU_LIMIT_MILLI", 0, u32::MAX as u64)? as usize;
            if ["INITIAL_LANES", "INITIAL_RANGE_MIB", "INITIAL_MIB"]
                .iter()
                .any(|k| std::env::var_os(format!("GIT_RS_WARM_{k}")).is_some())
            {
                return Err(invalid(
                    "manual warm budgets conflict with container limits",
                ));
            }
            limits.scale(
                memory,
                cpu,
                thread::available_parallelism().map_or(1, |n| n.get()),
            )?;
        } else if std::env::var_os("GIT_RS_WARM_CPU_LIMIT_MILLI").is_some() {
            return Err(invalid("missing warmer memory limit"));
        }
        if std::env::var_os("GIT_RS_WARM_GRAPH_SECONDS").is_some() {
            if !adaptive {
                return Err(invalid("graph warm requires an adaptive repository worker"));
            }
            let seconds = std::env::var("GIT_RS_WARM_GRAPH_SECONDS")?.parse::<u64>()?;
            if !(2..=604_800).contains(&seconds) {
                return Err(invalid("GIT_RS_WARM_GRAPH_SECONDS must be in 2..=604800"));
            }
            limits.graph = Some(Duration::from_secs(seconds));
            let publish = setting(
                "GIT_RS_WARM_GRAPH_PUBLISH_SECONDS",
                limits.quantum.as_secs(),
                3600,
            )?;
            if publish < 2 {
                return Err(invalid(
                    "GIT_RS_WARM_GRAPH_PUBLISH_SECONDS must be at least 2",
                ));
            }
            limits.graph_publish = Duration::from_secs(publish);
            let lanes = setting("GIT_RS_WARM_GRAPH_LANES", 1, 32)? as usize;
            limits.lanes = limits.lanes.min(lanes).min(limits.bytes / (4usize << 30));
            if limits.lanes == 0 {
                return Err(invalid("graph warm needs at least 8 GiB container memory"));
            }
        } else if std::env::var_os("GIT_RS_WARM_GRAPH_LANES").is_some()
            || std::env::var_os("GIT_RS_WARM_GRAPH_PUBLISH_SECONDS").is_some()
        {
            return Err(invalid(
                "graph lanes and publication require GIT_RS_WARM_GRAPH_SECONDS",
            ));
        }
        Ok(limits)
    }

    fn scale(&mut self, memory: usize, cpu_milli: usize, available: usize) -> Result<()> {
        if usize::BITS < 64 || memory < 4usize << 30 || cpu_milli == 0 {
            return Err(invalid(
                "adaptive warming requires CPU and >=4 GiB memory limits",
            ));
        }
        self.adaptive = true;
        self.bytes = memory / 2;
        self.range_bytes = memory / 4;
        self.lanes = (cpu_milli / 1000)
            .max(1)
            .min(available)
            .min(self.bytes / (512 << 20))
            .min(128);
        Ok(())
    }

    fn operation(self, end: Instant) -> Arc<Operation> {
        Operation::until(end.min(Instant::now() + self.quantum))
    }
}

struct Target {
    repo: String,
    branch: Vec<u8>,
    principal: String,
    query: Request,
    generation: u64,
    epoch: u64,
}

impl Target {
    fn bind(held: &WarmSource) -> Result<Self> {
        let s = &held.source.snapshot;
        let tip = *s
            .refs
            .get(&s.default_ref)
            .ok_or_else(|| invalid("missing warm branch tip"))?;
        Ok(Self {
            repo: s.id.clone(),
            branch: s.default_ref.clone(),
            principal: held.principal.clone(),
            query: Request::from_raw(tip, held.path.clone())?,
            generation: s.generation,
            epoch: s.storage_epoch,
        })
    }

    fn check(&self, held: &WarmSource) -> Result<()> {
        let s = &held.source.snapshot;
        if self.repo != s.id
            || self.branch != s.default_ref
            || self.principal != held.principal
            || self.query.path != held.path
            || self.generation != s.generation
            || self.epoch != s.storage_epoch
            || s.refs.get(&self.branch) != Some(&self.query.commit)
        {
            return Err(invalid("initial warm target changed between quanta"));
        }
        held.source.check()
    }
}

enum Slice {
    Skip,
    Ordinary,
    More(Option<gix_hash::ObjectId>), // None means terminal summary; finalize in a new quantum
}

pub(super) enum Completion {
    Ready,
    Suspended,
}

#[derive(Default)]
pub(super) struct Resume {
    // Belongs to the unfinished path, not its evictable producer state.
    remaining: Option<Duration>,
    lineage: Option<Box<lineage::Checkpoint>>,
    lineage_floor: usize,
    segment: Option<Box<Segment>>,
    // The local fallback has no import route. If its prefix is evicted,
    // reconstruct at least this much before yielding another turn.
    segment_floor: usize,
}

struct Segment {
    budget: CapacityBudget,
    receipt: LocalSegmentRun,
    target: Target,
    next: gix_hash::ObjectId,
    traversed: usize,
    segments: u64,
}

struct Rotation<'a> {
    resume: &'a mut Resume,
    poll: &'a mut dyn FnMut() -> Result<bool>,
}

impl Resume {
    fn deadline(&mut self, now: Instant, total: Duration) -> Instant {
        now + self.remaining.take().unwrap_or(total)
    }

    pub(super) fn cost(&self) -> usize {
        self.lineage.as_ref().map_or(0, |prefix| prefix.cost())
            + self.segment.as_ref().map_or(0, |s| s.budget.used() + 8192)
    }

    pub(super) fn evict(&mut self) -> usize {
        let cost = self.cost();
        self.lineage = None;
        self.segment = None;
        cost
    }
}

#[test]
fn evicted_segment_replay_spends_only_the_unfinished_paths_time() -> Result<()> {
    let next = gix_hash::ObjectId::from([1; 20]);
    let mut resume = Resume {
        remaining: Some(Duration::from_millis(12)),
        segment_floor: 2,
        segment: Some(Box::new(Segment {
            budget: CapacityBudget::new(1024),
            receipt: LocalSegmentRun::default(),
            target: Target {
                repo: "repo".into(),
                branch: b"refs/heads/main".to_vec(),
                principal: "reader".into(),
                query: Request::from_raw(crate::protocol::Oid([1; 20]), b"path".to_vec())?,
                generation: 1,
                epoch: 1,
            },
            next,
            traversed: 2,
            segments: 1,
        })),
        ..Resume::default()
    };
    assert!(resume.evict() > 0);
    assert_eq!(resume.cost(), 0);
    assert_eq!(resume.segment_floor, 2);
    let now = Instant::now();
    let total = Duration::from_secs(60);
    assert_eq!(resume.deadline(now, total), now + Duration::from_millis(12));
    // Completion consumes the saved allowance; the next path has its own.
    assert_eq!(resume.deadline(now, total), now + total);
    resume.remaining = Some(Duration::ZERO);
    resume.evict();
    assert_eq!(resume.deadline(now, total), now);
    Ok(())
}

// Only repository discovery has a durable, authenticated continuation. The
// fixed-slot warmer and the local segmented fallback keep their own deadlines.
pub(super) fn run_head(
    env: &Environment,
    head: &crate::metadata::warm::Head,
    path: &[u8],
    limits: Limits,
    parents: &derive::segments::Parents,
    resume: &mut Resume,
    mut yield_after_progress: impl FnMut() -> Result<bool>,
) -> Result<Completion> {
    let end = resume.deadline(Instant::now(), limits.total);
    if limits.adaptive
        && resume.segment_floor == 0
        && let Some(status) = lineage::build(
            env,
            (head, path),
            limits,
            end,
            parents,
            resume,
            &mut yield_after_progress,
        )?
    {
        return Ok(status);
    }
    segmented(
        env,
        crate::metadata::warm::Target::Head(head, path),
        limits,
        end,
        Some(parents),
        limits.adaptive.then_some(Rotation {
            resume,
            poll: &mut yield_after_progress,
        }),
    )
}

pub(super) fn run(
    env: &Environment,
    slot: crate::metadata::warm::Target<'_>,
    limits: Limits,
    end: Instant,
    parents: Option<&derive::segments::Parents>,
) -> Result<()> {
    segmented(env, slot, limits, end, parents, None).map(|_| ())
}

fn segmented(
    env: &Environment,
    slot: crate::metadata::warm::Target<'_>,
    limits: Limits,
    end: Instant,
    parents: Option<&derive::segments::Parents>,
    mut rotation: Option<Rotation<'_>>,
) -> Result<Completion> {
    let read = env.resources.read_limits(&env.options);
    let mut floor = 0;
    let saved = rotation.as_mut().and_then(|r| {
        floor = std::mem::take(&mut r.resume.segment_floor);
        r.resume.segment.take()
    });
    let (budget, mut receipt, mut target, mut cursor, mut traversed, mut segments) = match saved {
        Some(s) => (
            s.budget,
            s.receipt,
            Some(s.target),
            Some(s.next),
            s.traversed,
            s.segments,
        ),
        None => (
            CapacityBudget::new(limits.bytes),
            LocalSegmentRun::default(),
            None,
            None,
            0usize,
            0u64,
        ),
    };
    let first = segments;
    for index in first..limits.slices {
        if segments == limits.slices {
            break;
        }
        let width = limits.lanes.min((limits.slices - segments) as usize);
        let started = Instant::now();
        let before = traversed;
        let operation = limits.operation(end);
        let control = Control::new(operation.deadline());
        let result = operation.enter(|| -> Result<_> {
            control.check()?;
            let Some(held) = Source::acquire_warm(slot, operation.clone(), &budget)? else {
                return if target.is_none() && !limits.adaptive {
                    Ok(Slice::Skip)
                } else {
                    Err(invalid("initial warm source unavailable between quanta"))
                };
            };
            if target.is_none() {
                target = Some(Target::bind(&held)?);
            }
            let scope = target.as_ref().expect("bound target");
            scope.check(&held)?;
            if index == first && is_ready(env, &held, scope, &control)? {
                return Ok(Slice::Skip);
            }
            let tip = gix_hash::ObjectId::from(scope.query.commit.0);
            // If the same foreground lookup can reuse a signed unchanged-parent
            // body, this tip is already warm. Never re-sign or alias that body.
            if index == 0 && matches!(slot, crate::metadata::warm::Target::Head(..)) {
                let provider =
                    crate::repository::blame_source::LazySnapshot::new_with_resource_profile(
                        held.source.clone(),
                        env.store.clone(),
                        env.files.clone(),
                        budget.clone(),
                        read,
                        env.resources,
                        &control,
                    )?;
                let lookup_session = SnapshotSession::open(
                    provider,
                    &held.source.identity(),
                    control.clone(),
                    budget.clone(),
                    read,
                )?;
                if lookup::parent_body(
                    env,
                    &held.source,
                    &lookup_session,
                    &held.principal,
                    BlameRequest {
                        commit: &tip,
                        path: &held.path,
                    },
                    &control,
                )?
                .is_some()
                {
                    return Ok(Slice::Skip);
                }
            }
            let current = cursor.as_ref().unwrap_or(&tip);
            let request = BlameRequest {
                commit: current,
                path: &scope.query.path,
            };
            let session = session(env, &held.source, &budget, &control)?;
            if index == 0 && !session.verify_published_blame_commit(&tip)? {
                return Ok(Slice::Ordinary);
            }
            let remaining = read
                .max_graph_edges
                .min(read.max_graph_objects.saturating_sub(1))
                .saturating_sub(traversed);
            let planning = Instant::now();
            let Some((windows, edges)) = plan_quantum(
                &session,
                request,
                &control,
                (read.max_metadata_bytes, limits.edges),
                remaining,
                width,
                parents,
            )?
            else {
                return Ok(Slice::Ordinary);
            };
            let next = windows
                .last()
                .expect("nonempty plan")
                .end
                .map(|end| end.commit);
            if crate::metrics::timing_details_enabled() {
                crate::metrics::timing_details(format_args!(
                    "initial_warm_plan indexed={} windows={} edges={edges} elapsed_us={}",
                    parents.is_some(),
                    windows.len(),
                    planning.elapsed().as_micros(),
                ));
            }
            derive::segments::report_verification(
                "warm_planner",
                session.range_verification_stats(),
            );
            let result = if windows.len() == 1 {
                receipt.append(&session, request, windows[0].end, &env.options)?
            } else {
                let mut stats = derive::segments::SegmentStatistics::default();
                let Some(pieces) = derive::segments::execute(
                    &windows,
                    &control,
                    &budget,
                    |window| {
                        operation.enter(|| {
                            let producer = self::session(env, &held.source, &budget, &control)?;
                            let result = producer.summarize_blame_segment(
                                BlameRequest {
                                    commit: &window.start,
                                    path: request.path,
                                },
                                window.end,
                                &env.options,
                            );
                            derive::segments::report_verification(
                                "warm_producer",
                                producer.range_verification_stats(),
                            );
                            Ok(result?)
                        })
                    },
                    &mut stats,
                )?
                else {
                    return Ok(Slice::Ordinary);
                };
                for piece in pieces {
                    if !receipt.append_segment(&session, piece, &env.options)? {
                        return Ok(Slice::Ordinary);
                    }
                }
                true
            };
            derive::segments::report_verification(
                "warm_planner_and_producer",
                session.range_verification_stats(),
            );
            if !result {
                return Ok(Slice::Ordinary);
            }
            scope.check(&held)?;
            control.check()?;
            traversed += edges;
            segments += windows.len() as u64;
            Ok(Slice::More(next))
        });
        if std::env::var_os("GIT_RS_DEBUG_TIMINGS").as_deref() == Some(std::ffi::OsStr::new("1")) {
            let outcome = match &result {
                Ok(Slice::More(_)) => "completed",
                Ok(Slice::Skip) => "skipped",
                Ok(Slice::Ordinary) => "fallback",
                Err(_) => "failed",
            };
            eprintln!(
                "initial_warm_quantum index={} edges={} total_edges={traversed} elapsed_ms={} outcome={outcome} segments={segments} capacity_bytes={}",
                index + 1,
                traversed - before,
                started.elapsed().as_millis(),
                budget.used(),
            );
        }
        let result = result?;
        // No source/reader/build lease survives this boundary.
        match result {
            Slice::Skip => return Ok(Completion::Ready),
            Slice::Ordinary => {
                drop(receipt);
                ordinary(
                    env,
                    slot,
                    limits,
                    end,
                    target.expect("bound target"),
                    &budget,
                )?;
                return Ok(Completion::Ready);
            }
            Slice::More(next) => {
                std::thread::sleep(
                    limits
                        .pause
                        .min(end.saturating_duration_since(Instant::now())),
                );
                if let Some(next) = next {
                    if let Some(r) = &mut rotation
                        && traversed > floor
                        && segments < limits.slices
                        && (r.poll)()?
                    {
                        r.resume.segment_floor = traversed;
                        r.resume.remaining = Some(end.saturating_duration_since(Instant::now()));
                        r.resume.segment = Some(Box::new(Segment {
                            budget,
                            receipt,
                            target: target.expect("bound target"),
                            next,
                            traversed,
                            segments,
                        }));
                        return Ok(Completion::Suspended);
                    }
                    cursor = Some(next);
                } else {
                    finalize(
                        env,
                        slot,
                        limits,
                        end,
                        target.expect("bound target"),
                        &budget,
                        receipt,
                    )?;
                    return Ok(Completion::Ready);
                }
            }
        }
    }
    Err(invalid("initial warm segment count exhausted"))
}

fn plan_quantum<P: git_rs_core::VerifiedObjectProvider>(
    session: &SnapshotSession<P>,
    request: BlameRequest<'_>,
    control: &Control,
    (metadata_limit, edges_per_window): (usize, usize),
    remaining: usize,
    width: usize,
    parents: Option<&derive::segments::Parents>,
) -> Result<Option<(Vec<derive::segments::Endpoint>, usize)>> {
    let mut windows = Vec::with_capacity(width);
    let mut start = request.commit.to_owned();
    let mut traversed = 0;
    for _ in 0..width {
        let Some((end, edges)) = derive::segments::warm_window(
            session,
            BlameRequest {
                commit: &start,
                path: request.path,
            },
            control,
            metadata_limit,
            edges_per_window.min(remaining - traversed),
            parents,
        )?
        else {
            return Ok(None);
        };
        if end.is_some() && edges == 0 {
            return Err(invalid("initial warm graph bound exceeded"));
        }
        windows.push(derive::segments::Endpoint { start, end });
        traversed += edges;
        match end {
            Some(endpoint) => start = endpoint.commit,
            None => break,
        }
    }
    Ok(Some((windows, traversed)))
}

fn session(
    env: &Environment,
    source: &Arc<Source>,
    budget: &CapacityBudget,
    control: &Control,
) -> Result<SnapshotSession<git_rs_core::pack::ranges::RangePackSet<RangeStore>>> {
    let read = env.resources.read_limits(&env.options);
    let provider = RangeStore::open_with_decoder_options(
        source.clone(),
        env.store.clone(),
        env.files.clone(),
        budget.clone(),
        read,
        git_rs_core::pack::DecoderOptions {
            cache_bytes: 192 << 20,
            ..env.resources.decoder_options()
        },
        control,
    )?
    .with_prepared_reads()
    .with_verification_journal(control)?;
    SnapshotSession::open(
        provider,
        &source.identity(),
        control.clone(),
        budget.clone(),
        read,
    )
}

fn is_ready(
    env: &Environment,
    held: &WarmSource,
    target: &Target,
    control: &Control,
) -> Result<bool> {
    let key = artifact_key(
        &held.source.snapshot,
        &target.principal,
        &target.query,
        &env.options,
        env.resources,
    )?;
    Ok(lookup::exact_body(env, &held.source, &key, control)?.is_some())
}

fn ordinary(
    env: &Environment,
    slot: crate::metadata::warm::Target<'_>,
    limits: Limits,
    end: Instant,
    target: Target,
    budget: &CapacityBudget,
) -> Result<()> {
    let operation = limits.operation(end);
    let control = Control::new(operation.deadline());
    operation.enter(|| {
        let held = Source::acquire_warm(slot, operation.clone(), budget)?
            .ok_or_else(|| invalid("initial warm fallback source unavailable"))?;
        target.check(&held)?;
        let result = derive::derive_source(
            env.clone(),
            held.source,
            target.principal,
            target.query,
            derive::Lane::Reconcile,
            &control,
            budget,
        )?;
        if matches!(slot, crate::metadata::warm::Target::Head(..))
            && !matches!(result, super::super::Outcome::Complete(_))
        {
            return Err(invalid("repository warm fallback did not complete"));
        }
        Ok(())
    })
}

fn finalize(
    env: &Environment,
    slot: crate::metadata::warm::Target<'_>,
    limits: Limits,
    end: Instant,
    target: Target,
    budget: &CapacityBudget,
    receipt: LocalSegmentRun,
) -> Result<()> {
    let operation = limits.operation(end);
    let control = Control::new(operation.deadline());
    operation.enter(|| {
        let held = Source::acquire_warm(slot, operation.clone(), budget)?
            .ok_or_else(|| invalid("initial warm final source unavailable"))?;
        target.check(&held)?;
        if is_ready(env, &held, &target, &control)? {
            return Ok(());
        }
        let source = &held.source;
        let cache = env
            .derived
            .as_ref()
            .ok_or_else(|| invalid("missing warm cache"))?;
        let writer = env
            .writer
            .as_ref()
            .ok_or_else(|| invalid("missing warm signing key"))?;
        let key = artifact_key(
            &source.snapshot,
            &target.principal,
            &target.query,
            &env.options,
            env.resources,
        )?;
        let seconds = control.remaining().as_secs() as i32;
        let BuildLookup::Claimed(build) = BlameBuilds::new(cache).claim(
            &key,
            Arc::new(SourceAccess {
                source: source.clone(),
                key: key.clone(),
            }),
            BuildLimits {
                hard_seconds: seconds,
                lease_seconds: seconds.min(15),
            },
        )?
        else {
            return Err(invalid("initial warm final body already claimed"));
        };
        let tip = gix_hash::ObjectId::from(target.query.commit.0);
        let request = BlameRequest {
            commit: &tip,
            path: &target.query.path,
        };
        let certificate = optional_body_io(&control, build.deadline(), |owner| {
            with_body_renewal(&build, owner, || {
                let session = session(env, source, budget, &control)?;
                let blame = receipt
                    .finish(&session, request, &env.options)?
                    .ok_or_else(|| invalid("initial warm summary not complete"))?;
                if !blame.can_certify_local_attribution() {
                    return Err(invalid("initial warm summary is not locally attributable"));
                }
                let body = Porcelain::encode_complete(
                    &blame,
                    &control,
                    budget,
                    env.options.output_limit(),
                )?;
                // Retain local attribution for the optional map only if the
                // required body's staging buffer still fits.
                let certificate = budget
                    .reservation(MAX_CHUNK_BYTES)
                    .is_ok()
                    .then_some((session, blame));
                target.check(&held)?;
                let published = optional_body_io(
                    &control,
                    Instant::now() + body_stage_time(body.len()),
                    |_| {
                        publish_body(
                            cache,
                            &build,
                            &body,
                            Some(writer),
                            &control,
                            budget,
                            &env.observer,
                        )
                    },
                )?;
                if published != Some(true) {
                    return Err(invalid("initial warm body publication not confirmed"));
                }
                Ok(certificate)
            })
        })?
        .flatten()
        .ok_or_else(|| invalid("initial warm body publication not confirmed"))?;
        target.check(&held)?;
        if let Some((session, blame)) = certificate {
            completed::publish_local(
                env,
                source,
                &session,
                &target.principal,
                request,
                &blame,
                &control,
                budget,
            )?;
        }
        target.check(&held)
    })
}
