//! Authenticated, immutable, complete Rust-core line-porcelain serving and reuse.
use crate::derived_cache::{
    Access, ArtifactKey, ArtifactKind, BlameArtifacts, CacheConfig, CompleteArtifact, DerivedCache,
    KeyParts, MAX_CHUNK_BYTES, StagedChunk,
};
use crate::repository::blame_source::Source;
use crate::{Result, engine::Engine, invalid, process, protocol::Oid};
use git_rs_core::{
    CapacityBudget, Control,
    blame::{BlameError, BlameOptions, ProducerVersion},
    porcelain::CompletePorcelain,
};
use std::{
    io::Write,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

#[path = "blame_batch.rs"]
pub(crate) mod batch;
#[path = "blame_completed.rs"]
mod completed;
#[path = "blame_derive.rs"]
mod derive;
#[path = "history_index.rs"]
pub(crate) mod history_index;
#[path = "blame_hot.rs"]
mod hot;
#[path = "blame_jobs.rs"]
mod jobs;
#[path = "blame_lineage.rs"]
mod lineage;
#[path = "blame_lookup.rs"]
mod lookup;
#[path = "blame_memo.rs"]
pub(crate) mod memo;
#[path = "blame_reconcile.rs"]
pub mod reconcile;
#[path = "blame_replacement.rs"]
mod replacement;
#[path = "blame_resources.rs"]
mod resources;
#[path = "blame_warm.rs"]
mod warm;
pub use derive::WorkStatistics;
pub use jobs::{Completed, JOB_BYTES, JobEvent, JobObserver, Jobs};
pub use resources::ResourceProfile;
pub use warm::{WarmDisposition, WarmPolicy, WarmStatistics};

pub const MAX_BLOB: u64 = 128 * 1024 * 1024;
pub const MAX_OUTPUT: u64 = 256 * 1024 * 1024;
#[derive(Clone)]
pub struct Request {
    commit: Oid,
    path: Vec<u8>,
    groups: Option<(u32, u32)>,
}
impl Request {
    pub(crate) fn for_groups(&self, first: u32, last: u32) -> Self {
        Self {
            groups: Some((first, last)),
            ..self.clone()
        }
    }
    pub fn commit(&self) -> Oid {
        self.commit
    }
    pub fn path(&self) -> &[u8] {
        &self.path
    }
    pub fn parse(commit: &str, query: &str) -> Result<Self> {
        if query.len() > 5 + 3 * 4096 {
            return Err(invalid("oversized encoded blame query"));
        }
        let commit = Oid::parse(commit.as_bytes())?;
        let encoded = query
            .strip_prefix("path=")
            .filter(|value| !value.contains('&'))
            .ok_or_else(|| invalid("blame requires exactly one path query"))?;
        if encoded.len() > 3 * 4096 {
            return Err(invalid("oversized encoded blame path"));
        }
        let mut cursor = encoded.as_bytes().iter();
        while let Some(byte) = cursor.next() {
            if *byte == b'%'
                && !(cursor.next().is_some_and(u8::is_ascii_hexdigit)
                    && cursor.next().is_some_and(u8::is_ascii_hexdigit))
            {
                return Err(invalid("invalid blame path encoding"));
            }
        }
        let path = percent_encoding::percent_decode_str(encoded).collect::<Vec<_>>();
        Self::from_raw(commit, path)
    }

    fn from_raw(commit: Oid, path: Vec<u8>) -> Result<Self> {
        if commit == Oid::ZERO
            || path.is_empty()
            || path.len() > 4096
            || path.contains(&0)
            || path
                .split(|byte| *byte == b'/')
                .any(|part| part.is_empty() || part == b"." || part == b"..")
        {
            return Err(invalid("invalid immutable blame target"));
        }
        Ok(Self {
            commit,
            path,
            groups: None,
        })
    }
}
pub struct Blame {
    jobs: Jobs<Outcome>,
    cache: Option<DerivedCache>,
    observer: Option<Arc<dyn Observer>>,
    writer: Option<batch::WriterProof>,
    warming: Option<WarmPolicy>,
    options: BlameOptions,
    resources: ResourceProfile,
    reuse: bool,
    body_lookup: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Preparing,
    SourceAcquired,
    CacheHit,
    Staging,
    Publishing,
    Complete,
    CheckpointDecoded,
    CheckpointImported,
    CheckpointInstalled,
    CheckpointPublished,
    BodyBuildClaimed,
    BodyBuildPending,
    BodyBuildUnavailable,
    PreflightTip,
    PreflightWalk,
    SegmentPlanning,
    SegmentPlanned,
    WorkSetPrepared,
    ParentBodyHit,
    ReplacementSeedHit,
    CompletedMapHit,
    CompletedMapPublished,
}
/// In-process observation outside source/cache/workset/scheduler locks. Callbacks
/// must honor the original control/deadline, including the statistics callback.
pub trait Observer: Send + Sync {
    fn observe(&self, phase: Phase, control: &Control) -> Result<()>;
    /// Actual completed core work, including independent warm jobs. Not progress.
    fn work_completed(&self, _warm: bool, _statistics: WorkStatistics, _control: &Control) {}
    /// Opt in to a numeric summary after each core attribution attempt.
    fn wants_attribution_progress(&self) -> bool {
        false
    }
    /// Called once after the core returns, even after a stop. Do not perform I/O.
    fn attribution_progress(
        &self,
        _snapshot: git_rs_core::blame::BlameProgressSnapshot,
        _elapsed: Duration,
        _completed: bool,
    ) {
    }
    /// A source-provider lookup attempt, before any cache access. `header_only`
    /// distinguishes a header lookup from a verified-object lookup. This is
    /// not a count of pack ranges or underlying delta reads. Keep callbacks
    /// bounded and in-process; do not perform I/O or log object IDs.
    fn source_read(&self, _id: &gix_hash::oid, _header_only: bool, _control: &Control) {}
    /// Closed per-provider counters, including cancelled attempts. No I/O.
    fn range_verification_closed(&self, _stats: git_rs_core::pack::ranges::VerificationStats) {}
}
fn observe(observer: &Option<Arc<dyn Observer>>, phase: Phase, control: &Control) -> Result<()> {
    control.check()?;
    if let Some(observer) = observer {
        observer.observe(phase, control)?;
    }
    control.check()?;
    Ok(())
}
impl Default for Blame {
    fn default() -> Self {
        Self::new(1, 0).expect("start bounded core blame executor")
    }
}
impl Blame {
    pub fn resource_profile(&self) -> ResourceProfile {
        self.resources
    }

    pub fn cpu(&self) -> Arc<crate::cpu_jobs::CpuJobs> {
        self.jobs.cpu()
    }
    pub fn admitted(&self) -> usize {
        self.jobs.admitted()
    }
    pub fn waiters(&self) -> usize {
        self.jobs.waiters()
    }
    pub fn warming_statistics(&self) -> Option<WarmStatistics> {
        self.warming.as_ref().map(WarmPolicy::statistics)
    }
    pub fn new(concurrency: usize, waiters: usize) -> Result<Self> {
        Self::new_with_resource_profile(concurrency, waiters, ResourceProfile::BaselineV1)
    }

    pub fn new_with_resource_profile(
        concurrency: usize,
        waiters: usize,
        resources: ResourceProfile,
    ) -> Result<Self> {
        Self::new_with_resource_profiles(concurrency, waiters, resources, Default::default())
    }

    /// Both policies share one actual work/result pool; their byte caps are independent.
    pub fn new_with_resource_profiles(
        concurrency: usize,
        waiters: usize,
        resources: ResourceProfile,
        receive: crate::receive::ResourceProfile,
    ) -> Result<Self> {
        // Administrative engines have no serving allocation. A larger fetch
        // lane must not prevent a small backup, truncate or history read.
        let cpu = crate::cpu_jobs::CpuJobs::with_upload_job_bytes(
            concurrency,
            waiters,
            resources,
            receive,
            None,
            crate::cpu_jobs::JOB_BYTES,
        )?;
        Self::from_cpu(resources, cpu)
    }

    /// Only a sized large reader may add an ordinary receive slot. The budget
    /// is shared job capacity after subtracting cache and runtime headroom.
    pub fn new_with_serving_budget(
        concurrency: usize,
        waiters: usize,
        resources: ResourceProfile,
        receive: crate::receive::ResourceProfile,
        jobs_budget: Option<usize>,
    ) -> Result<Self> {
        let cpu = crate::cpu_jobs::CpuJobs::with_profiles(
            concurrency,
            waiters,
            resources,
            receive,
            jobs_budget,
        )?;
        Self::from_cpu(resources, cpu)
    }

    fn from_cpu(resources: ResourceProfile, cpu: crate::cpu_jobs::CpuJobs) -> Result<Self> {
        ProducerVersion::verified()?;
        Ok(Self {
            jobs: Jobs::with_cpu(Arc::new(cpu)),
            cache: None,
            observer: None,
            writer: None,
            warming: None,
            options: resources.blame_options()?,
            resources,
            reuse: true,
            body_lookup: true,
        })
    }
    pub fn with_capacity(self, concurrency: usize, waiters: usize) -> Result<Self> {
        self.resources.validate_capacity(concurrency, waiters)?;
        ProducerVersion::verified()?;
        Ok(Self {
            jobs: Jobs::with_cpu(Arc::new(self.jobs.cpu().resized(concurrency, waiters)?)),
            cache: self.cache,
            observer: self.observer,
            writer: self.writer,
            warming: self.warming,
            options: self.options,
            resources: self.resources,
            reuse: self.reuse,
            body_lookup: self.body_lookup,
        })
    }
    /// Without an independent signing key, complete bodies retain the explicit
    /// trusted-cache-writer contract; content digests are not authenticity proofs.
    pub fn with_cache(mut self, cache: DerivedCache) -> Self {
        self.cache = Some(cache);
        self.writer = None; // never carry a signing namespace across cache changes
        self.warming = None;
        self
    }
    /// Configuration and signer are constructed together: callers cannot pair a
    /// proof for namespace A with a cache opened for namespace B. Signing mode
    /// authenticates BOTH complete bodies and reusable checkpoints; unsigned or
    /// incompatible bodies become misses, never a trusted-writer fallback.
    pub fn with_authenticated_cache(
        mut self,
        config: CacheConfig,
        key_file: &Path,
    ) -> Result<Self> {
        self.resources.check_signed_cache(&config)?;
        let writer = batch::WriterProof::load(&config, key_file)?;
        self.cache = Some(DerivedCache::open(config)?);
        self.writer = Some(writer);
        Ok(self)
    }
    /// Explicit in-process configuration/test counterpart; never an HTTP API.
    pub fn with_authenticated_cache_key(mut self, config: CacheConfig, key: &[u8]) -> Result<Self> {
        self.resources.check_signed_cache(&config)?;
        let writer = batch::WriterProof::from_key(&config, key)?;
        self.cache = Some(DerivedCache::open(config)?);
        self.writer = Some(writer);
        Ok(self)
    }
    pub fn with_warming(mut self, policy: WarmPolicy) -> Result<Self> {
        if self.cache.is_none() || self.writer.is_none() {
            return Err(invalid(
                "warming requires explicitly authenticated checkpoint cache",
            ));
        }
        self.warming = Some(policy);
        Ok(self)
    }
    pub fn with_observer(mut self, observer: Arc<dyn Observer>) -> Self {
        self.observer = Some(observer);
        self
    }
    /// In-process fixture configuration only. No production CLI/HTTP selector.
    /// Immutable after construction; ALWAYS bypasses ready-body lookup so the
    /// fixture measures core work rather than a ready final response.
    #[doc(hidden)]
    pub fn with_test_options(mut self, options: BlameOptions, reuse: bool) -> Self {
        // Fixture tuning cannot change the service's history or output bounds.
        self.options = options
            .with_commit_limit(self.options.read_limits().max_graph_objects)
            .and_then(|o| o.with_output_limit(self.options.output_limit()))
            .expect("validated service limits");
        self.reuse = reuse;
        self.body_lookup = false;
        self
    }
    fn environment(&self, engine: &Engine) -> derive::Environment {
        derive::Environment {
            store: engine.store.clone(),
            files: engine.cache.clone(),
            derived: self.cache.clone(),
            writer: self.writer.clone(),
            observer: self.observer.clone(),
            options: self.options.clone(),
            resources: self.resources,
            reuse: self.reuse,
            body_lookup: self.body_lookup,
        }
    }
}
pub enum Response {
    Busy,
    NotFound,
    TooLarge,
    Complete(CompleteResponse),
}
// At most four admitted owners; inline statistics avoid another uncharged heap owner.
#[allow(clippy::large_enum_variant)]
enum Outcome {
    NotFound,
    TooLarge,
    Complete(Body),
}
struct Body {
    bytes: Bytes,
    source: Arc<Source>,
    work: Option<WorkStatistics>,
}
enum Bytes {
    Local(CompletePorcelain),
    Cached(CompleteArtifact),
    Groups(git_rs_core::porcelain::IndexedGroups),
    Resident(hot::Selection),
}
pub struct CompleteResponse {
    owner: Arc<Completed<Outcome>>,
}
impl CompleteResponse {
    pub(crate) fn resident_groups(&self) -> Option<(&[u8], [u8; 32])> {
        match &self.body().bytes {
            Bytes::Resident(selection) => Some(selection.parts()),
            _ => None,
        }
    }
    pub(crate) fn groups(&self) -> Option<&git_rs_core::porcelain::IndexedGroups> {
        match &self.body().bytes {
            Bytes::Groups(groups) => Some(groups),
            _ => None,
        }
    }
    fn body(&self) -> &Body {
        match &**self.owner {
            Outcome::Complete(body) => body,
            _ => unreachable!("complete response constructor"),
        }
    }
    /// None on a final-body hit or when memo integration is disabled. Never count
    /// a ready final response as avoided fresh mapping computation.
    pub fn work_statistics(&self) -> Option<WorkStatistics> {
        self.body().work
    }
    pub fn len(&self) -> u64 {
        match &self.body().bytes {
            Bytes::Local(body) => body.len(),
            Bytes::Cached(body) => body.len() as u64,
            Bytes::Groups(groups) => groups.header_bytes(),
            Bytes::Resident(selection) => selection.parts().0.len() as u64,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn deadline(&self) -> Instant {
        self.body().source.operation.deadline()
    }
    pub fn check(&self) -> Result<()> {
        ProducerVersion::verified()?;
        self.body().source.check()
    }
    pub fn write_to(&self, output: &mut impl Write) -> Result<()> {
        self.check()?;
        let mut remaining = self.len();
        let mut tail = None;
        let mut consume = |chunks: &[&[u8]]| -> Result<()> {
            for chunk in chunks {
                process::check_operation()?;
                self.body().source.operation.check()?;
                let length = chunk.len().min(remaining.saturating_sub(1) as usize);
                for bytes in chunk[..length].chunks(32 * 1024) {
                    process::check_operation()?;
                    self.body().source.operation.check()?;
                    output.write_all(bytes)?;
                }
                if length < chunk.len() {
                    tail = chunk.last().copied();
                }
                remaining -= chunk.len() as u64;
            }
            Ok(())
        };
        match &self.body().bytes {
            Bytes::Local(body) => {
                for chunk in body.chunks() {
                    consume(&[chunk])?;
                }
            }
            Bytes::Cached(body) => body.with_chunks(consume)?,
            Bytes::Groups(_) | Bytes::Resident(_) => {
                return Err(invalid("group selection requires group transport"));
            }
        }
        // Preserve the source/runtime/cache pre-tail and post-flush fences.
        self.check()?;
        if let Some(byte) = tail {
            output.write_all(&[byte])?;
        }
        output.flush()?;
        self.check()
    }
}
impl Engine {
    pub fn blame(&self, slug: &str, principal: &str, query: &Request) -> Result<Response> {
        crate::auth::repository(slug)?;
        crate::auth::principal(principal)?;
        ProducerVersion::verified()?;
        let mut key = Vec::new();
        for field in [
            slug.as_bytes(),
            principal.as_bytes(),
            &query.commit.0,
            &query.path,
        ] {
            key.extend_from_slice(&(field.len() as u32).to_be_bytes());
            key.extend_from_slice(field);
        }
        // Only in-process jobs select their output. Artifact keys always
        // name complete versions independent of the requested line interval.
        if let Some((first, last)) = query.groups {
            key.extend_from_slice(&first.to_be_bytes());
            key.extend_from_slice(&last.to_be_bytes());
        }
        let (slug, principal, query, environment) = (
            slug.to_owned(),
            principal.to_owned(),
            query.clone(),
            self.blame.environment(self),
        );
        let result = self
            .blame
            .jobs
            .run(key, self.operation_seconds, move |control, budget| {
                derive::derive(environment, slug, principal, query, None, control, budget)
            })?;
        let Some(owner) = result else {
            return Ok(Response::Busy);
        };
        Ok(match &**owner {
            Outcome::NotFound => Response::NotFound,
            Outcome::TooLarge => Response::TooLarge,
            Outcome::Complete(_) => {
                let response = CompleteResponse { owner };
                response.check()?;
                Response::Complete(response)
            }
        })
    }
    pub(crate) fn warm_after_confirmed(
        &self,
        slug: &str,
        principal: &str,
        receipt: crate::receive::Receipt,
    ) -> WarmDisposition {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let pending = receipt.after_cleanup(|snapshot, generation, operation, commands| {
                self.blame.prepare_warm_confirmed(
                    self.blame.environment(self),
                    slug,
                    principal,
                    snapshot,
                    generation,
                    operation,
                    commands,
                )
            });
            match pending {
                Some(Ok(task)) => self.blame.submit_warm(task),
                Some(Err(disposition)) => disposition,
                None => WarmDisposition::NoTarget,
            }
        }))
        .unwrap_or(WarmDisposition::Rejected)
    }
}
struct SourceAccess {
    source: Arc<Source>,
    key: ArtifactKey,
}
fn check_source(source: &Source, expected: &ArtifactKey, key: &ArtifactKey) -> Result<()> {
    if key != expected {
        return Err(invalid("blame cache authority scope mismatch"));
    }
    ProducerVersion::verified()?;
    source.check()
}
impl Access for SourceAccess {
    fn check(&self, key: &ArtifactKey) -> Result<()> {
        check_source(&self.source, &self.key, key)
    }
}
pub(crate) fn artifact_key(
    snapshot: &crate::metadata::Snapshot,
    principal: &str,
    query: &Request,
    options: &BlameOptions,
    resources: ResourceProfile,
) -> Result<ArtifactKey> {
    // Generation still fences the live source; it is not part of the immutable body key.
    ArtifactKey::new(KeyParts {
        repository: snapshot.id.as_bytes(),
        security: principal.as_bytes(),
        object_format: "sha1",
        kind: "complete-blame-v2",
        inputs: &[
            &snapshot.storage_epoch.to_be_bytes(),
            &query.commit.0,
            &query.path,
        ],
        options: options.canonical_bytes(),
        representation: "native-root-line-porcelain-v1",
        producer: &memo::Profile::verified(options, resources)?.id,
    })
}
fn optional_cache<T>(control: &Control, work: impl FnOnce() -> Result<T>) -> Result<Option<T>> {
    optional_cache_for(control, Duration::from_secs(2), work)
}
fn optional_cache_for<T>(
    control: &Control,
    limit: Duration,
    work: impl FnOnce() -> Result<T>,
) -> Result<Option<T>> {
    control.check()?;
    process::check_operation()?;
    let deadline = control.deadline().min(Instant::now() + limit);
    let operation = process::Operation::bounded(deadline);
    let result = operation.enter(|| {
        operation.check()?;
        work()
    });
    control.check()?; // an optional cache failure must not hide a real job stop
    process::check_operation()?;
    match result {
        Ok(value) if operation.check().is_ok() => Ok(Some(value)),
        Err(error) if codec_runtime_failure(error.as_ref()) => Err(error),
        _ => Ok(None),
    }
}

// The independent signed-body lane must not borrow time from its source/CPU
// owner, or from a narrower operation already entered by the caller.
fn optional_body_io<T>(
    control: &Control,
    deadline: Instant,
    work: impl FnOnce(&Arc<process::Operation>) -> Result<T>,
) -> Result<Option<T>> {
    control.check()?;
    process::check_operation()?;
    let parent = process::Operation::current()
        .ok_or_else(|| invalid("body cache requires an operation owner"))?;
    let operation = parent.child(deadline.min(control.deadline()));
    let result = operation.enter(|| {
        operation.check()?;
        work(&operation)
    });
    control.check()?;
    parent.check()?;
    match result {
        Err(error) if codec_runtime_failure(error.as_ref()) => Err(error),
        Ok(value) if operation.check().is_ok() => Ok(Some(value)),
        _ => Ok(None),
    }
}

const BODY_PROBE_TIME: Duration = Duration::from_secs(2);
// A ready hint is not authenticated evidence. This cap includes the probe,
// root verification and children, and fits inside the default 30s read hold.
const LARGE_BODY_READ_TIME: Duration = Duration::from_secs(24);

fn body_stage_time(bytes: u64) -> Duration {
    // 4 MiB units; budget serial PUT + verified GET + PG pin round trips.
    // Default-size bodies retain their 34s ceiling. A larger opted-in
    // transaction is still bounded by the job, source and build deadlines.
    BODY_PROBE_TIME + Duration::from_millis(500 * bytes.div_ceil(MAX_CHUNK_BYTES as u64))
}

/// Renew the *same* build through staging, root CAS and unknown-commit
/// confirmation. Neither renewal nor join can inherit a longer CPU deadline.
fn with_body_renewal<T>(
    build: &crate::derived_cache::BuildLease,
    operation: &Arc<process::Operation>,
    stage: impl FnOnce() -> Result<T>,
) -> Result<Option<T>> {
    build.check_authority()?;
    if !build.renew()? {
        return Ok(None);
    }
    struct Stop<'a>(&'a std::sync::mpsc::Sender<()>);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    std::thread::scope(|scope| {
        let (done, finished) = std::sync::mpsc::channel();
        let stop = Stop(&done);
        scope.spawn(move || {
            let interval = Duration::from_secs(2);
            while finished.recv_timeout(interval) == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            {
                if operation.check().is_err() {
                    break;
                }
                let rpc = operation.child(
                    build
                        .deadline()
                        .min(Instant::now() + Duration::from_secs(1)),
                );
                if !rpc.enter(|| build.renew()).unwrap_or(false) {
                    break; // per-chunk and root CAS still fence lost authority
                }
            }
        });
        let result = stage();
        drop(stop);
        result.map(Some)
    })
}
fn codec_runtime_failure(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if matches!(
            error.downcast_ref::<BlameError>(),
            Some(BlameError::CodecRuntime(_))
        ) || error.is::<git_rs_core::CodecRuntimeError>()
        {
            return true;
        }
        match error.source() {
            Some(source) => error = source,
            None => return false,
        }
    }
}
fn publish_body(
    cache: &DerivedCache,
    build: &crate::derived_cache::BuildLease,
    body: &CompletePorcelain,
    writer: Option<&batch::WriterProof>,
    control: &Control,
    budget: &CapacityBudget,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<bool> {
    let Some(staged) = stage_body(cache, build, body, control, budget, observer)? else {
        return Ok(false);
    };
    staged.publish(build, writer, control, observer)
}

struct StagedBody {
    artifacts: BlameArtifacts,
    chunks: Vec<StagedChunk>,
}

fn stage_body(
    cache: &DerivedCache,
    build: &crate::derived_cache::BuildLease,
    body: &CompletePorcelain,
    control: &Control,
    budget: &CapacityBudget,
    observer: &Option<Arc<dyn Observer>>,
) -> Result<Option<StagedBody>> {
    control.check()?;
    process::check_operation()?;
    let size = usize::try_from(body.len())?;
    let Some(artifacts) = BlameArtifacts::for_staging(cache, size) else {
        return Ok(None);
    };
    observe(observer, Phase::Staging, control)?;
    ProducerVersion::verified()?;
    let mut chunks = Vec::with_capacity(size.div_ceil(MAX_CHUNK_BYTES));
    if size == 0 {
        return Ok(Some(StagedBody { artifacts, chunks }));
    }
    if size <= MAX_CHUNK_BYTES
        && let Some(bytes) = body.chunks().next().filter(|bytes| bytes.len() == size)
    {
        let Some(chunk) = artifacts.stage_chunk(build, bytes)? else {
            return Ok(None);
        };
        chunks.push(chunk);
        return Ok(Some(StagedBody { artifacts, chunks }));
    }
    let mut buffer = budget.buffer(size.min(MAX_CHUNK_BYTES))?;
    for mut bytes in body.chunks() {
        while !bytes.is_empty() {
            control.check()?;
            process::check_operation()?;
            let start = buffer.as_slice().len();
            let length = bytes.len().min(MAX_CHUNK_BYTES - start).min(32 * 1024);
            let (part, rest) = bytes.split_at(length);
            buffer.extend_from_slice(part)?;
            bytes = rest;
            if buffer.as_slice().len() == MAX_CHUNK_BYTES {
                let Some(chunk) = artifacts.stage_chunk(build, buffer.as_slice())? else {
                    return Ok(None);
                };
                chunks.push(chunk);
                buffer.resize(0, 0)?;
            }
        }
    }
    if !buffer.as_slice().is_empty() {
        let Some(chunk) = artifacts.stage_chunk(build, buffer.as_slice())? else {
            return Ok(None);
        };
        chunks.push(chunk);
    }
    Ok(Some(StagedBody { artifacts, chunks }))
}

impl StagedBody {
    fn publish(
        self,
        build: &crate::derived_cache::BuildLease,
        writer: Option<&batch::WriterProof>,
        control: &Control,
        observer: &Option<Arc<dyn Observer>>,
    ) -> Result<bool> {
        observe(observer, Phase::Publishing, control)?;
        ProducerVersion::verified()?;
        if let Some(writer) = writer {
            self.artifacts
                .publish_body_authenticated(build, &self.chunks, |key, manifest| {
                    writer.body_tag(key, manifest, control)
                })
        } else {
            self.artifacts
                .publish(build, ArtifactKind::CompleteBody, &self.chunks)
        }
    }
}

#[cfg(test)]
mod resource_tests {
    use super::*;

    #[test]
    fn nested_cache_work_cannot_escape_a_shorter_owner_or_an_ancestor_stop() {
        let parent = process::Operation::new(10);
        let control = Control::new(Instant::now() + Duration::from_secs(60));
        let result = parent.enter(|| {
            optional_cache_for(&control, Duration::from_secs(30), || {
                optional_body_io(&control, control.deadline(), |nested| {
                    assert_eq!(nested.deadline(), parent.deadline());
                    parent.cancel();
                    assert!(process::check_operation().is_err());
                    assert!(nested.check().is_err());
                    Ok(())
                })
            })
        });
        assert!(result.is_err());

        let healthy = process::Operation::new(10);
        healthy.enter(|| {
            let denied = optional_cache_for(&control, Duration::ZERO, || -> Result<()> {
                panic!("an expired cache window cannot enter work")
            });
            assert!(denied.unwrap().is_none());
            healthy.check().unwrap();
        });
    }

    #[test]
    fn capacity_reconfiguration_keeps_the_actual_large_job_allowance() {
        let service = Blame::new_with_resource_profile(1, 0, ResourceProfile::LargeV1)
            .unwrap()
            .with_capacity(1, 0)
            .unwrap();
        let output = process::Operation::new(5)
            .enter(|| {
                service.jobs.run(b"reconfigured".to_vec(), 5, |_, budget| {
                    let _reservation = budget.reservation(4usize << 30)?;
                    assert!(budget.reservation(1).is_err());
                    Ok(Outcome::NotFound)
                })
            })
            .unwrap()
            .unwrap();
        assert_eq!(service.admitted(), 1);
        assert!(
            service
                .cpu()
                .try_admit(process::Operation::new(5))
                .unwrap()
                .is_none()
        );
        drop(output);
        // The worker may still be dropping its completion owner. A bounded
        // public retry observes the actual cleanup acknowledgement, not sleep.
        let deadline = Instant::now() + Duration::from_secs(3);
        while service.admitted() != 0 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
    }
}
