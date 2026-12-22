//! Native full push to an empty held source. One immutable backing moves from
//! framing through validation into publication, in RAM or private S3 ranges.
use super::*;
use crate::metrics::BootstrapStage;
use git_rs_core::receive::packed::{
    InventoryFailure, PackRanges, Packed, Progress, ReuseStatistics,
};
use std::io::Read;

pub(super) enum Body {
    Memory(CapacityBuffer),
    Staged(Box<crate::blob::StagedPack>),
}

/// A staging preflight, not a publication grant. The empty snapshot can only
/// accept creations. Recheck the live byte prefix before either upload without
/// holding a transaction while reading the client or contacting storage.
pub(super) fn check_staging<'a>(
    source: &Source,
    names: impl ExactSizeIterator<Item = &'a [u8]> + Clone,
    control: &Control,
    capacity: &CapacityBudget,
) -> Result<()> {
    source.check()?;
    control.check()?;
    // Both callers supply the same bounded command batch (up to 10,000
    // names of 1,024 bytes each). Never materialize the whole ACL here.
    if names.len() == 0 {
        return Err(invalid("missing staging commands"));
    }
    let bytes = 1024 + names.clone().map(|name| 2 * name.len() + 18).sum::<usize>();
    let mut reservation = capacity.reservation(bytes)?;
    let mut query = String::with_capacity(bytes);
    reservation.resize(query.capacity())?;
    use std::fmt::Write as _;
    write!(
        query,
        "SELECT 1 WHERE 0 < ALL(ref_write_levels({}::uuid,{},",
        metadata::text(&source.snapshot.id),
        metadata::text(&source.principal),
    )?;
    metadata::append_bytea_array(&mut query, names)?;
    query.push_str("));");
    control.check()?;
    if metadata::sql(&query)?.trim() != "1" {
        return Err(invalid("ref write denied"));
    }
    control.check()?;
    Ok(())
}

pub(super) fn run_http(
    session: ReceiveSession<'_>,
    request: &http::Request,
    input: &mut impl BufRead,
    encoding: transport::Encoding,
    profile: ResourceProfile,
) -> Result<Option<Completed<Prepared>>> {
    let stage = BootstrapStage::Body.start(true);
    if encoding != transport::Encoding::Identity {
        return Err(invalid(
            "large bootstrap HTTP receive requires identity encoding",
        ));
    }
    if !session.source.snapshot.refs.is_empty() || !session.source.snapshot.packs.is_empty() {
        return Err(invalid(
            "large bootstrap requires a source with no refs or packs",
        ));
    }
    let io = session.admitted.io_control();
    let control = io.control();
    let capacity = session.admitted.budget();
    let reader_capacity = capacity.reservation(32 * 1024)?;
    let mut body = BufReader::with_capacity(32 * 1024, request.body(input));
    let section = CommandSection::read(
        &mut body,
        control,
        capacity.clone(),
        CommandLimits::default(),
    )?;
    let bytes = if body.fill_buf()?.is_empty() {
        Body::Memory(capacity.buffer(0)?)
    } else {
        let CommandSection::Commands(batch) = &section else {
            return Err(invalid("unexpected input after HTTP no-op"));
        };
        const HEADER: usize = gix::odb::pack::data::header::SIZE;
        let mut header = [0; HEADER];
        body.read_exact(&mut header)?;
        let (_, count) = gix::odb::pack::data::header::decode(&header)?;
        if count as usize > profile.limits().1.max_incoming_objects {
            return Err(invalid("large receive pack count exceeds profile"));
        }
        let mut copy = |output: &mut dyn Write| -> Result<()> {
            output.write_all(&header)?;
            transport::copy_controlled(&mut body, output, None, &|| {
                io.operation().check()?;
                control.check()?;
                Ok(())
            })
        };
        if profile == ResourceProfile::MultipartBootstrapV1 {
            let source = &session.source;
            let commands = batch.commands();
            if count == 0
                || commands
                    .iter()
                    .any(|cmd| !cmd.old().is_null() || cmd.new().is_null())
            {
                return Err(invalid("bootstrap requires new refs and incoming objects"));
            }
            check_staging(
                source,
                commands.iter().map(|cmd| cmd.name()),
                control,
                capacity,
            )?;
            let plan = crate::blob::UploadPlan::begin(
                source.store.clone(),
                &source.snapshot.id,
                &source.operation_id,
            )?;
            Body::Staged(Box::new(plan.stage(
                io.operation().clone(),
                control,
                capacity,
                copy,
            )?))
        } else {
            let limit = profile
                .body_limit()
                .ok_or_else(|| invalid("missing in-memory body limit"))?;
            let mut bytes = capacity.buffer(32 * 1024)?;
            copy(&mut transport::MemoryOutput {
                bytes: &mut bytes,
                control,
                limit: usize::try_from(limit)?,
            })?;
            Body::Memory(bytes)
        }
    };
    // At this point Body has checked terminal HTTP framing; neither a partial
    // body nor buffered bytes beyond the terminal boundary can enter the job.
    drop(body);
    drop(reader_capacity);
    stage.complete();
    session.admitted.run(Job {
        source: session.source,
        section,
        bytes,
        profile,
    })
}

struct Job {
    source: Source,
    section: CommandSection,
    bytes: Body,
    profile: ResourceProfile,
}

impl CpuJob for Job {
    type Output = Prepared;

    fn run(self, control: &Control, capacity: &CapacityBudget) -> Result<Prepared> {
        let commands = match self.section {
            CommandSection::Commands(commands) => commands,
            CommandSection::Noop(token) => return noop(self.source, token, control, capacity),
        };
        let capabilities = commands.capabilities();
        let projection = CommandProjection::from_batch(&commands, capacity, control)?;
        let validation = validate(
            &self.source,
            commands,
            &projection,
            self.bytes,
            self.profile,
            control,
            capacity,
        )
        .map(Preparation::Changes);
        Ok(Prepared {
            validation,
            commands: projection,
            capabilities,
            control: control.clone(),
            capacity: capacity.clone(),
            source: self.source,
        })
    }
}

fn validate(
    source: &Source,
    commands: CommandBatch,
    projection: &CommandProjection,
    mut bytes: Body,
    profile: ResourceProfile,
    control: &Control,
    capacity: &CapacityBudget,
) -> Result<ValidatedPack> {
    let inventory = BootstrapStage::Inventory.start(true);
    source.check()?;
    let size = match &bytes {
        Body::Memory(buf) => buf.as_slice().len() as u64,
        Body::Staged(pack) => pack.size(),
    };
    if size == 0 {
        return Err(invalid("bootstrap updates require an incoming pack"));
    }
    let identity = source.identity();
    let (read_limits, receive_limits) = profile.limits();
    let decoder_budget = budget::Budget::new(capacity.clone())?;
    let mut substage: Option<metrics::BootstrapStageGuard> = None;
    let mut reuse = ReuseStatistics::default();
    let packed = metrics::measure(Metric::Phase(Phase::ReceivePackPrepare), || {
        let report = |progress| {
            let next = match progress {
                Progress::Checksum => BootstrapStage::InventoryChecksum,
                Progress::Entries => BootstrapStage::InventoryEntries,
                Progress::Sort => BootstrapStage::InventorySort,
                Progress::Resolving { .. } => return,
                Progress::Reuse(delta) => {
                    reuse.hits += delta.hits;
                    reuse.avoided_ancestor_bytes += delta.avoided_ancestor_bytes;
                    metrics::bootstrap_reuse(None, delta);
                    return;
                }
                Progress::EntryBatch {
                    objects,
                    logical_bytes,
                    checkpoints,
                } => {
                    metrics::bootstrap_inventory(objects, logical_bytes, checkpoints);
                    return;
                }
            };
            if let Some(previous) = substage.replace(next.start(true)) {
                previous.complete();
            }
        };
        match &bytes {
            Body::Memory(buf) => Packed::open_forest(
                buf.as_slice(),
                &identity,
                control,
                capacity,
                &decoder_budget,
                read_limits,
                receive_limits,
                report,
            ),
            Body::Staged(pack) => Packed::open_ranges(
                pack.as_ref(),
                &identity,
                control,
                capacity,
                &decoder_budget,
                read_limits,
                receive_limits,
                report,
            ),
        }
    });
    metrics::bootstrap_reuse(Some(packed.is_ok()), reuse);
    if let Err(error) = &packed
        && let Some(reason) = error.downcast_ref::<InventoryFailure>()
    {
        metrics::bootstrap_inventory_failure(*reason);
    }
    let packed = packed?;
    if let Some(last) = substage {
        last.complete();
    }
    inventory.complete();
    let (objects, logical, checkpoints) = packed.statistics();
    let graph = BootstrapStage::Graph.start(true);
    let snapshot = SnapshotSession::open(
        &packed,
        &identity,
        control.clone(),
        capacity.clone(),
        read_limits,
    )?;
    let validated = metrics::measure(Metric::Phase(Phase::Graph), || {
        git_rs_core::receive::ReceiveSession::new(snapshot, receive_limits)?
            .run_packed(commands, &source.snapshot)
    });
    metrics::bootstrap_work(
        size,
        objects as u64,
        logical,
        checkpoints.max(packed.statistics().2),
    );
    let validated = validated?;
    validated.check()?;
    let accepted = validated.commands().commands();
    if accepted.len() != projection.updates().len() {
        return Err(invalid("bootstrap command projection length changed"));
    }
    for (core, sql) in accepted.iter().zip(projection.updates()) {
        control.check()?;
        if oid(core.old())? != sql.old
            || oid(core.new())? != sql.new
            || core.name() != sql.name.as_slice()
        {
            return Err(invalid("bootstrap command projection changed"));
        }
    }
    let count = validated.incoming_objects();
    if count == 0 {
        return Err(invalid("bootstrap updates require incoming objects"));
    }
    // Reuse must not erase historical semantic warnings. Packs from earlier
    // releases or packs that produced warnings remain on the bounded walk.
    let closed_entries = validated.warnings().is_empty().then_some(count);
    let mut ff_capacity = capacity.reservation(validated.fast_forward().len())?;
    let mut fast_forward = Vec::new();
    fast_forward.try_reserve_exact(validated.fast_forward().len())?;
    ff_capacity.resize(fast_forward.capacity())?;
    fast_forward.extend_from_slice(validated.fast_forward());
    drop(validated);
    graph.complete();

    // v2: fanout and headers, 20-byte IDs, CRCs, offsets (at most 8 extra
    // bytes each), and two SHA-1 digests. Reserve the full worst case once.
    let max_index = 8 + 4 * 256 + count * (20 + 4 + 4 + 8) + 40;
    let index_stage = BootstrapStage::Index.start(true);
    let mut index = capacity.buffer(max_index)?;
    packed.write_index(
        &mut transport::MemoryOutput {
            bytes: &mut index,
            control,
            limit: max_index,
        },
        control,
    )?;
    index_stage.complete();
    let hash = packed.hash().to_string();
    drop(packed);
    if let Body::Staged(pack) = &mut bytes {
        pack.release_pages();
    }
    source.check()?;
    control.check()?;
    Ok(ValidatedPack {
        pack: Some(PackBytes::Bootstrap {
            hash,
            pack: bytes,
            index,
        }),
        fast_forward,
        closed_entries,
        _capacity: ff_capacity,
    })
}
