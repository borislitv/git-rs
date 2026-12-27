//! Complete, portable transitions on strictly linear, same-path regular files.
//! No allocator state, token IDs, source handles or pending traversal is exported.
//! Only the physical producer can return a LocalBlock. Replay produces renderable
//! bytes, never a new certificate. Unsupported topology stays with native blame.
use super::*;
use crate::porcelain::{
    CompletePorcelain, GroupTable, IndexedGroups, RenderOrigin, commit_metadata, indexed_body,
    indexed_groups,
};
use crate::storage::Map;
use gix_diff::blob::{Algorithm, Diff, byte_input::OwnedByteInput, control};

/// A standalone cache record includes a 28-byte envelope and a 32-byte MAC.
pub const BLOCK_LIMIT: usize = (8 << 20) - 32 - 28;
pub const INDEX_LIMIT: usize = MAX_BODY_BYTES - 32 - 28;
const INVALID: BlameError = BlameError::Corrupt("invalid lineage transition");
type Id = [u8; 20];
const ROOT: Id = [0; 20];

// A terminal step attributes the root itself; only nonterminal steps consume
// physical parent edges. Never allow a broader general-purpose graph session
// to take lineage past the native blame ceiling.
fn commit_limit(limits: ReadLimits) -> usize {
    limits
        .max_graph_objects
        .min(limits.max_graph_edges.saturating_add(1))
        .min(BlameOptions::MAX_COMMIT_LIMIT)
}

/// Youngest commit in the next block and its physical blob. The terminal
/// transition is explicitly marked and cannot be substituted for an open one.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Link {
    pub commit: Id,
    pub blob: Id,
}

pub struct LocalBlock {
    bytes: CapacityBuffer,
    next: Option<Link>,
    steps: usize,
    limit: usize,
}

impl LocalBlock {
    pub fn bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }
    pub fn next(&self) -> Option<Link> {
        self.next
    }
    pub fn steps(&self) -> usize {
        self.steps
    }
}

/// A contiguous run of *physical* work. This capability has no constructor
/// from wire bytes. In particular, Replay cannot mint a signing input.
pub struct LocalSpan {
    raw: CapacityBuffer,
    start: Id,
    budget: CapacityBudget,
    count: usize,
    limit: usize,
}

pub struct LocalProjection {
    bytes: CapacityBuffer,
    next: Option<Link>,
    steps: usize,
}

impl LocalProjection {
    pub fn bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }
    pub fn next(&self) -> Option<Link> {
        self.next
    }
    pub fn steps(&self) -> usize {
        self.steps
    }
}

impl LocalSpan {
    pub fn new(start: Id, budget: &CapacityBudget) -> Result<Self, BlameError> {
        Ok(Self {
            raw: budget.buffer(0)?,
            start,
            budget: budget.clone(),
            count: 0,
            limit: BlameOptions::MAX_COMMIT_LIMIT,
        })
    }

    pub fn push(&mut self, block: &LocalBlock, control: &Control) -> Result<(), BlameError> {
        let limit = self.limit.min(block.limit);
        let count = self.count + block.steps();
        if count + usize::from(block.next().is_some()) > limit {
            return Err(BlameError::WorkLimit);
        }
        let size = block.bytes().len() as u32;
        self.raw
            .extend_controlled(&size.to_be_bytes(), INDEX_LIMIT, control)?;
        self.raw
            .extend_controlled(block.bytes(), INDEX_LIMIT, control)?;
        self.limit = limit;
        self.count = count;
        Ok(())
    }

    pub fn steps(&self) -> usize {
        self.count
    }
    pub fn len_bytes(&self) -> usize {
        self.raw.as_slice().len()
    }

    pub fn compact(self, control: &Control) -> Result<LocalProjection, BlameError> {
        let mut r = Reader(self.raw.as_slice());
        let mut replay = Replay::bounded(self.start, control, &self.budget, self.limit);
        while !r.0.is_empty() {
            replay.authenticated(r.field()?)?;
        }
        if replay.count != self.count || self.count == 0 {
            return Err(INVALID);
        }
        let next = replay.expected;
        let full = replay.reduce()?;
        let mut bytes = self.budget.buffer(96)?;
        bytes.extend_from_slice(b"GLP1")?;
        // The first physical header already binds the young commit, blob and line count.
        bytes.extend_from_slice(&self.raw.as_slice()[8..52])?;
        let (end, lines) = next.unwrap_or((
            Link {
                commit: ROOT,
                blob: ROOT,
            },
            0,
        ));
        bytes.extend_from_slice(&end.commit)?;
        bytes.extend_from_slice(&end.blob)?;
        bytes.extend_from_slice(&lines.to_be_bytes())?;
        bytes.extend_from_slice(&(self.count as u32).to_be_bytes())?;
        full.encode(&mut bytes, control, &self.budget, self.count)?;
        Ok(LocalProjection {
            bytes,
            next: next.map(|(l, _)| l),
            steps: self.count,
        })
    }
}

struct Version {
    link: Link,
    parent: Option<ObjectId>,
    data: VerifiedObject,
    lines: u32,
}

/// A block walks backwards. The parent of one comparison is the child of the
/// next one, so keep its line sequence and dictionary while this lane is live.
/// No token or allocator state crosses the physical block boundary.
struct WindowDiff<'a> {
    input: OwnedByteInput,
    allocations: control::Allocations,
    cause: Arc<Cause>,
    control: &'a Control,
    prepared: Option<Id>,
}

/// Git's zero-context comparison excludes the shared tail in whole KiB
/// units, keeping the first line through its LF. This changes slider choices
/// even for edits that are far from EOF. Count only complete omitted lines;
/// the first matched block may begin in the middle of a line.
fn omitted_lines(old: &[u8], new: &[u8], control: &Control) -> Result<usize, BlameError> {
    let mut breaks = 0;
    for (a, b) in old.rchunks_exact(1024).zip(new.rchunks_exact(1024)) {
        control.check()?;
        if a != b {
            break;
        }
        breaks += a.iter().filter(|&&byte| byte == b'\n').count();
    }
    // With no final LF the unterminated line also belongs to the omitted
    // suffix. With no matched LF at all, the entire file remains visible.
    Ok(breaks.saturating_sub(usize::from(old.ends_with(b"\n"))))
}

impl<'a> WindowDiff<'a> {
    fn new(budget: &CapacityBudget, control: &'a Control) -> Result<Self, BlameError> {
        let cause = Arc::new(Cause::default());
        let allocator = Arc::new(BlameAllocator {
            budget: budget.batched()?,
            control: control.clone(),
            cause: cause.clone(),
        });
        Ok(Self {
            input: OwnedByteInput::default(),
            allocations: control::Allocations::new(allocator)
                .map_err(|_| cause.get().unwrap_or(INVALID))?,
            cause,
            control,
            prepared: None,
        })
    }

    fn prepare(
        input: &mut OwnedByteInput,
        version: &Version,
        check: &mut control::Check<'_>,
    ) -> Result<(), Cancelled> {
        let bytes = version.data.as_slice();
        let ranges = control::try_line_ranges(bytes, check)?;
        let len = ranges.len();
        let (before, _) = input.sequences_mut();
        before.clear();
        control::try_reserve(before, len, check)?;
        for (i, range) in ranges.into_iter().enumerate() {
            if i.is_multiple_of(32) {
                check(control::Checkpoint {
                    stage: Stage::Tokenize,
                    processed: i,
                })?;
            }
            let line = &bytes[range];
            // Same position from either end is just a hint. Require exact
            // bytes including the terminator. Long lines use controlled interning.
            let same = |j| {
                input
                    .after
                    .get(j)
                    .copied()
                    .filter(|&t| input.interner[t] == line)
            };
            let hit = if line.len() <= 4096 {
                same(i).or_else(|| input.after.len().checked_sub(len - i).and_then(same))
            } else {
                None
            };
            let token = match hit {
                Some(token) => token,
                None => input.try_intern(line, check)?,
            };
            input.sequences_mut().0.push(token);
        }
        Ok(())
    }

    fn edits(
        &mut self,
        old: &Version,
        new: &Version,
        out: &mut CapacityBuffer,
    ) -> Result<bool, BlameError> {
        let cause = &self.cause;
        let allocations = &mut self.allocations;
        let failed = |_: Cancelled| cause.get().unwrap_or(INVALID);
        let mut poll = blame_cpu_poll(self.control);
        let mut check = |event: control::Checkpoint| {
            let mut tick = |stage| {
                poll(stage).map_err(|stop| {
                    cause.record(stop.into());
                    Cancelled
                })
            };
            if let Stage::BackingFreed { address } = event.stage {
                allocations.freed(address);
            }
            tick(event.stage)?;
            match event.stage {
                Stage::Allocate => allocations.admit(event.processed),
                Stage::Backing { old, new } => allocations.allocated(old, new, event.processed),
                Stage::BackingOwned { address } => allocations.own(address, &mut |e| tick(e.stage)),
                _ => Ok(()),
            }
        };
        let input = &mut self.input;
        match self.prepared {
            None => Self::prepare(input, new, &mut check).map_err(failed)?,
            Some(id) if id == new.link.blob => (),
            Some(_) => return Err(INVALID),
        }
        let (before, after) = input.sequences_mut();
        std::mem::swap(before, after);
        Self::prepare(input, old, &mut check).map_err(failed)?;
        self.prepared = Some(old.link.blob);
        let additions = {
            // Trim only the comparison view. Line counts, replay coordinates
            // and the prepared side for the next edge still cover the full blob.
            let omitted = omitted_lines(old.data.as_slice(), new.data.as_slice(), self.control)?;
            let before = &input.before[..input.before.len().checked_sub(omitted).ok_or(INVALID)?];
            let after = &input.after[..input.after.len().checked_sub(omitted).ok_or(INVALID)?];
            let diff = Diff::try_compute_with(
                Algorithm::Myers,
                before,
                after,
                input.interner.num_tokens(),
                &mut check,
            )
            .and_then(|diff| {
                diff.try_postprocess_lines_with(before, after, &input.interner, &mut check)
            })
            .map_err(failed)?;
            let mut additions = false;
            for h in diff.try_hunks(&mut check).map_err(failed)? {
                self.control.check()?;
                if BLOCK_LIMIT - out.as_slice().len() < 20 {
                    return Err(BlameError::OutputTooLarge);
                }
                additions |= !h.after.is_empty();
                for value in [h.before.start, h.before.end, h.after.start, h.after.end] {
                    out.extend_from_slice(&value.to_be_bytes())?;
                }
            }
            additions
        };
        // All scratch vectors are gone. Only the controlled input is retained.
        allocations.begin_retention().map_err(failed)?;
        input
            .retain_backings(&mut |event| {
                if let Stage::Retain { address } = event.stage {
                    allocations.retain(address);
                }
                Ok(())
            })
            .map_err(failed)?;
        allocations
            .end_retention(&mut |event| {
                poll(event.stage).map_err(|stop| {
                    cause.record(stop.into());
                    Cancelled
                })
            })
            .map_err(failed)?;
        Ok(additions)
    }
}

impl Drop for WindowDiff<'_> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.input.clear_with_control(&mut |event| {
                if let Stage::BackingFreed { address } = event.stage {
                    self.allocations.freed(address);
                }
                self.control.check().map_err(|_| Cancelled)
            });
            drop(std::mem::take(&mut self.input));
            self.allocations
                .clear_with_control(&mut |_| self.control.check().map_err(|_| Cancelled));
        }
    }
}

impl<P: VerifiedObjectProvider> SnapshotSession<P> {
    fn version(&self, commit: &oid, path: &[u8]) -> Result<Option<Version>, BlameError> {
        let object = self.blame_commit(commit, self.blame_commit_header(commit)?)?;
        let mut tree = None;
        let mut parent = None;
        let mut author = false;
        for token in gix_object::CommitRefIter::from_bytes(
            self.blame_commit_header_bytes(&object)?,
            commit.kind(),
        ) {
            self.control.check()?;
            match token.map_err(|_| INVALID)? {
                Token::Tree { id } => tree = Some(id),
                Token::Parent { id } => {
                    if id.is_null() || parent.replace(id).is_some() {
                        return Ok(None);
                    }
                }
                Token::Author { .. } => {
                    author = true;
                    break;
                }
                _ => return Err(INVALID),
            }
        }
        if !author {
            return Err(INVALID);
        }
        let Some((blob, 0o100644 | 0o100755)) =
            self.blame_path_entry(tree.ok_or(INVALID)?, path, true)?
        else {
            return Ok(None);
        };
        let data = self.blame_object(
            &blob,
            self.blame_blob_header(&blob)?,
            "missing lineage blob",
        )?;
        let mut lines = u32::from(data.as_slice().last().is_some_and(|b| *b != b'\n'));
        for chunk in data.as_slice().chunks(32768) {
            self.control.check()?;
            lines += chunk.iter().filter(|b| **b == b'\n').count() as u32;
        }
        Ok(Some(Version {
            link: Link {
                commit: commit.as_bytes().try_into().map_err(|_| INVALID)?,
                blob: blob.as_slice().try_into().map_err(|_| INVALID)?,
            },
            parent,
            data,
            lines,
        }))
    }

    /// Encode complete edge edits, including deletion-only hunks. The writer
    /// exposes no API for signing imported data. A short block at root is valid.
    pub fn lineage_block(
        &self,
        request: BlameRequest<'_>,
        steps: usize,
    ) -> Result<Option<LocalBlock>, BlameError> {
        self.validate_blame_request(request)?;
        let limit = commit_limit(self.limits);
        // A requested window may end early at the root. Preserve the default
        // request ceiling even for tighter sessions; charge actual parents below.
        let max_steps = self
            .limits
            .max_graph_edges
            .min(limit.max(BlameOptions::DEFAULT_COMMIT_LIMIT));
        if steps == 0 || steps > max_steps {
            return Err(BlameError::WorkLimit);
        }
        let Some(mut new) = self.version(request.commit, request.path)? else {
            return Ok(None);
        };
        let mut out = self.capacity.buffer(BLOCK_LIMIT)?;
        out.extend_from_slice(b"GLN1")?;
        out.extend_from_slice(&new.link.commit)?;
        out.extend_from_slice(&new.link.blob)?;
        out.extend_from_slice(&new.lines.to_be_bytes())?;
        let mut diff = WindowDiff::new(&self.capacity, &self.control)?;
        for i in 1..=steps {
            self.control.check()?;
            let old = match new.parent {
                None => None,
                // The tip and i-1 parents have already been read. A terminal
                // transition at the root needs no additional physical commit.
                Some(_) if i >= limit => return Err(BlameError::WorkLimit),
                Some(parent) => match self.version(&parent, request.path)? {
                    Some(v) => Some(v),
                    None => return Ok(None),
                },
            };
            let start = out.as_slice().len();
            if BLOCK_LIMIT - start < 68 {
                return Err(BlameError::OutputTooLarge);
            }
            let next = old.as_ref().map(|v| v.link);
            let link = next.unwrap_or(Link {
                commit: ROOT,
                blob: ROOT,
            });
            out.extend_from_slice(&link.commit)?;
            out.extend_from_slice(&link.blob)?;
            out.extend_from_slice(&old.as_ref().map_or(0, |v| v.lines).to_be_bytes())?;
            out.extend_from_slice(&[0; 4])?;
            let edits = out.as_slice().len();
            let changed = if let Some(old) = &old {
                old.link.blob != new.link.blob && diff.edits(old, &new, &mut out)?
            } else {
                if new.lines > 0 {
                    out.extend_from_slice(&[0; 12])?;
                    out.extend_from_slice(&new.lines.to_be_bytes())?;
                }
                new.lines > 0
            };
            let size = (out.as_slice().len() - edits) as u32;
            out.as_mut_slice()[edits - 4..edits].copy_from_slice(&size.to_be_bytes());
            if changed {
                let metadata = commit_metadata(self, &ObjectId::from(new.link.commit))?;
                let fields = metadata.as_slice();
                if fields.len() + 4 > BLOCK_LIMIT - out.as_slice().len() {
                    return Err(BlameError::OutputTooLarge);
                }
                out.extend_from_slice(&(fields.len() as u32).to_be_bytes())?;
                for bytes in fields.chunks(32768) {
                    self.control.check()?;
                    out.extend_from_slice(bytes)?;
                }
            } else {
                out.extend_from_slice(&[0; 4])?;
            }
            if next.is_none() || i == steps {
                return Ok(Some(LocalBlock {
                    bytes: out,
                    next,
                    steps: i,
                    limit,
                }));
            }
            new = old.ok_or(INVALID)?;
        }
        Err(INVALID)
    }
}

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], BlameError> {
        let (part, rest) = self.0.split_at_checked(n).ok_or(INVALID)?;
        self.0 = rest;
        Ok(part)
    }
    fn number(&mut self) -> Result<u32, BlameError> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().map_err(|_| INVALID)?,
        ))
    }
    fn link(&mut self) -> Result<Link, BlameError> {
        Ok(Link {
            commit: self.take(20)?.try_into().map_err(|_| INVALID)?,
            blob: self.take(20)?.try_into().map_err(|_| INVALID)?,
        })
    }
    fn field(&mut self) -> Result<&'a [u8], BlameError> {
        let len = self.number()?;
        self.take(len as usize)
    }
}

#[derive(Clone, Copy)]
struct Origin<'a> {
    commit: ObjectId,
    previous: Option<ObjectId>,
    fields: &'a [u8],
}

/// `None` identifies surviving coordinates in the older endpoint. Explicit
/// origins use offsets in the commit that introduced those lines.
#[derive(Clone, Copy)]
struct Run<'a> {
    origin: Option<Origin<'a>>,
    source: u32,
    count: u32,
}
struct Projection<'a>(ChargedVec<Run<'a>>);

impl<'a> Run<'a> {
    fn group(&self, path: &'a [u8]) -> (RenderOrigin<'_>, u32, u32) {
        let o = self.origin.as_ref().expect("resolved projection");
        (
            RenderOrigin {
                commit: &o.commit,
                metadata: o.fields,
                path,
                previous: o.previous.as_ref().map(|p| (p.as_ref(), path)),
                boundary: false,
            },
            self.source,
            self.count,
        )
    }
}

impl<'a> Projection<'a> {
    /// Ordered triples (source, length, origin slot). Slot zero projects into
    /// the older endpoint. A new slot carries its immutable metadata once.
    fn encode(
        &self,
        out: &mut CapacityBuffer,
        control: &Control,
        budget: &CapacityBudget,
        steps: usize,
    ) -> Result<(), BlameError> {
        let mut origins = Map::<ObjectId, u32>::new(budget.clone(), steps)
            .map_err(|e| source_error(e.as_ref()))?;
        let mut next = 1u32;
        let mut write = |bytes: &[u8]| out.extend_controlled(bytes, INDEX_LIMIT, control);
        for row in self.0.as_slice() {
            control.check()?;
            write(&row.source.to_be_bytes())?;
            write(&row.count.to_be_bytes())?;
            let Some(origin) = row.origin else {
                write(&0u32.to_be_bytes())?;
                continue;
            };
            if let Some(slot) = origins.get(&origin.commit) {
                write(&slot.to_be_bytes())?;
                continue;
            }
            origins
                .insert(origin.commit, next, control)
                .map_err(|e| source_error(e.as_ref()))?;
            write(&next.to_be_bytes())?;
            next += 1;
            write(origin.commit.as_slice())?;
            write(origin.previous.as_ref().map_or(&ROOT[..], |p| p.as_slice()))?;
            write(&(origin.fields.len() as u32).to_be_bytes())?;
            write(origin.fields)?;
        }
        Ok(())
    }

    fn decode(
        mut r: Reader<'a>,
        lines: u32,
        older: u32,
        steps: usize,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<Self, BlameError> {
        let mut result = Self::new(budget)?;
        let mut origins =
            ChargedVec::new(budget.clone(), steps).map_err(|e| source_error(e.as_ref()))?;
        let (mut at, mut inherited) = (0u32, 0u32);
        while !r.0.is_empty() {
            control.check()?;
            let (source, count, slot) = (r.number()?, r.number()?, r.number()? as usize);
            at = at
                .checked_add(count)
                .filter(|n| *n <= lines)
                .ok_or(INVALID)?;
            if count == 0 {
                return Err(INVALID);
            }
            let origin = if slot == 0 {
                if source < inherited {
                    return Err(INVALID);
                }
                inherited = source
                    .checked_add(count)
                    .filter(|n| *n <= older)
                    .ok_or(INVALID)?;
                None
            } else {
                if slot == origins.as_slice().len() + 1 {
                    let id: Id = r.take(20)?.try_into().map_err(|_| INVALID)?;
                    let parent: Id = r.take(20)?.try_into().map_err(|_| INVALID)?;
                    let fields = r.field()?;
                    if id == ROOT || fields.is_empty() {
                        return Err(INVALID);
                    }
                    origins
                        .push(
                            Origin {
                                commit: id.into(),
                                previous: (parent != ROOT).then(|| parent.into()),
                                fields,
                            },
                            control,
                        )
                        .map_err(|e| source_error(e.as_ref()))?;
                }
                Some(*origins.as_slice().get(slot - 1).ok_or(INVALID)?)
            };
            result.append(
                Run {
                    origin,
                    source,
                    count,
                },
                control,
            )?;
        }
        if at != lines {
            return Err(INVALID);
        }
        Ok(result)
    }

    fn new(budget: &CapacityBudget) -> Result<Self, BlameError> {
        ChargedVec::new(budget.clone(), MAX_BLOB_BYTES)
            .map(Self)
            .map_err(|e| source_error(e.as_ref()))
    }
    fn append(&mut self, run: Run<'a>, control: &Control) -> Result<(), BlameError> {
        if run.count == 0 {
            return Ok(());
        }
        if run
            .source
            .checked_add(run.count)
            .is_none_or(|n| n as usize > MAX_BLOB_BYTES)
        {
            return Err(INVALID);
        }
        if let Some(last) = self.0.as_mut_slice().last_mut()
            && last.origin.map(|o| o.commit) == run.origin.map(|o| o.commit)
            && last.source + last.count == run.source
        {
            last.count += run.count;
            return Ok(());
        }
        self.0
            .push(run, control)
            .map_err(|e| source_error(e.as_ref()))
    }
    fn through(
        self,
        older: Self,
        control: &Control,
        budget: &CapacityBudget,
    ) -> Result<Self, BlameError> {
        let mut output = Self::new(budget)?;
        let mut rows = older.0.as_slice();
        let mut at = 0;
        for &run in self.0.as_slice() {
            control.check()?;
            if run.origin.is_some() {
                output.append(run, control)?;
                continue;
            }
            let mut cursor = run.source;
            let end = cursor + run.count;
            while cursor < end {
                control.check()?;
                let base = rows.first().ok_or(INVALID)?;
                let next = at + base.count;
                if cursor >= next {
                    at = next;
                    rows = &rows[1..];
                    continue;
                }
                let count = end.min(next) - cursor;
                let offset = cursor.checked_sub(at).ok_or(INVALID)?;
                output.append(
                    Run {
                        origin: base.origin,
                        source: base.source + offset,
                        count,
                    },
                    control,
                )?;
                cursor += count;
            }
        }
        Ok(output)
    }
}

/// One reduction tree per read. Adjacent ranges of equal height are composed
/// immediately, rather than copying the entire history prefix on each edit.
pub struct Replay<'a> {
    stack: Vec<Option<Projection<'a>>>,
    expected: Option<(Link, u32)>,
    count: usize,
    limit: usize,
    control: Control,
    budget: CapacityBudget,
    start: Id,
    blob: Option<Id>,
}

impl<'a> Replay<'a> {
    pub fn new(start: Id, control: &Control, budget: &CapacityBudget) -> Self {
        Self::bounded(start, control, budget, BlameOptions::DEFAULT_COMMIT_LIMIT)
    }

    /// Enforce the authenticated producer's read policy during parsing, before
    /// allocating projection rows. Rendering rechecks the live session limits.
    pub fn with_limits(
        start: Id,
        control: &Control,
        budget: &CapacityBudget,
        limits: ReadLimits,
    ) -> Self {
        Self::bounded(start, control, budget, commit_limit(limits))
    }

    fn bounded(start: Id, control: &Control, budget: &CapacityBudget, limit: usize) -> Self {
        Self {
            stack: Vec::new(),
            limit,
            count: 0,
            expected: None,
            control: control.clone(),
            budget: budget.clone(),
            start,
            blob: None,
        }
    }
    /// Accept only a local physical block or a block whose entire writer MAC
    /// and expected key the caller verified before parsing. Every edge must
    /// consume both coordinate spaces exactly.
    pub fn authenticated(&mut self, bytes: &'a [u8]) -> Result<Option<Link>, BlameError> {
        self.control.check()?;
        let mut r = Reader(bytes);
        let compact = match r.take(4)? {
            b"GLP1" if bytes.len() <= INDEX_LIMIT => true,
            b"GLN1" if bytes.len() <= BLOCK_LIMIT => false,
            _ => return Err(INVALID),
        };
        let mut link = r.link()?;
        let mut n = r.number()?;
        if self.count == 0 {
            if link.commit != self.start {
                return Err(INVALID);
            }
            self.blob = Some(link.blob);
        } else if self.expected != Some((link, n)) {
            return Err(INVALID);
        }
        if r.0.is_empty() {
            return Err(INVALID);
        }
        if compact {
            let parent = r.link()?;
            let m = r.number()?;
            let steps = r.number()? as usize;
            if steps == 0
                || steps > self.limit - self.count
                || (steps == self.limit - self.count && parent.commit != ROOT)
                || link.commit == ROOT
                || link.blob == ROOT
                || n as usize > MAX_BLOB_BYTES
                || m as usize > MAX_BLOB_BYTES
                || (parent.commit == ROOT) != (parent.blob == ROOT)
                || (parent.commit == ROOT && m != 0)
            {
                return Err(INVALID);
            }
            let proj = Projection::decode(r, n, m, steps, &self.control, &self.budget)?;
            self.push(proj)?;
            self.count += steps;
            self.expected = (parent.commit != ROOT).then_some((parent, m));
            return Ok(self.expected.map(|(l, _)| l));
        }
        while !r.0.is_empty() {
            self.control.check()?;
            if self.count >= self.limit || n as usize > MAX_BLOB_BYTES || link.commit == ROOT {
                return Err(INVALID);
            }
            let parent = r.link()?;
            let m = r.number()?;
            let mut edits = Reader(r.field()?);
            let fields = r.field()?;
            if (parent.commit == ROOT) != (parent.blob == ROOT)
                || (parent.commit == ROOT && m != 0)
                || (self.count + 1 == self.limit && parent.commit != ROOT)
                || m as usize > MAX_BLOB_BYTES
            {
                return Err(INVALID);
            }
            let origin = Origin {
                commit: link.commit.into(),
                previous: (parent.commit != ROOT).then(|| parent.commit.into()),
                fields,
            };
            let mut proj = Projection::new(&self.budget)?;
            let (mut old, mut new) = (0, 0);
            while !edits.0.is_empty() {
                self.control.check()?;
                let (a, b, c, d) = (
                    edits.number()?,
                    edits.number()?,
                    edits.number()?,
                    edits.number()?,
                );
                if a < old
                    || c < new
                    || b < a
                    || d < c
                    || b > m
                    || d > n
                    || a - old != c - new
                    || (c < d && fields.is_empty())
                {
                    return Err(INVALID);
                }
                proj.append(
                    Run {
                        origin: None,
                        source: old,
                        count: a - old,
                    },
                    &self.control,
                )?;
                proj.append(
                    Run {
                        origin: Some(origin),
                        source: c,
                        count: d - c,
                    },
                    &self.control,
                )?;
                (old, new) = (b, d);
            }
            if m - old != n - new {
                return Err(INVALID);
            }
            proj.append(
                Run {
                    origin: None,
                    source: old,
                    count: m - old,
                },
                &self.control,
            )?;
            self.push(proj)?;
            self.count += 1;
            link = parent;
            n = m;
        }
        self.expected = (link.commit != ROOT).then_some((link, n));
        Ok(self.expected.map(|(l, _)| l))
    }

    pub fn steps(&self) -> usize {
        self.count
    }

    fn push(&mut self, mut proj: Projection<'a>) -> Result<(), BlameError> {
        let mut level = 0;
        while let Some(young) = self.stack.get_mut(level).and_then(Option::take) {
            proj = young.through(proj, &self.control, &self.budget)?;
            level += 1;
        }
        if level == self.stack.len() {
            self.stack.push(None);
        }
        self.stack[level] = Some(proj);
        Ok(())
    }

    fn reduce(&mut self) -> Result<Projection<'a>, BlameError> {
        let mut projections = self.stack.drain(..).flatten();
        let mut full = projections.next().ok_or(INVALID)?;
        for newer in projections {
            full = newer.through(full, &self.control, &self.budget)?;
        }
        Ok(full)
    }

    fn resolve<P: VerifiedObjectProvider>(
        &mut self,
        session: &SnapshotSession<P>,
        request: BlameRequest<'_>,
    ) -> Result<(VerifiedObject, Projection<'a>), BlameError> {
        session.validate_blame_request(request)?;
        if self.expected.is_some()
            || self.count == 0
            || self.count > commit_limit(session.limits)
            || request.commit.as_bytes() != self.start
            || !self.budget.shares_with(&session.capacity)
        {
            return Err(INVALID);
        }
        let version = session
            .version(request.commit, request.path)?
            .ok_or(INVALID)?;
        if Some(version.link.blob) != self.blob {
            return Err(INVALID);
        }
        let full = self.reduce()?;
        let mut lines = 0u32;
        for row in full.0.as_slice() {
            self.control.check()?;
            lines = lines.checked_add(row.count).ok_or(INVALID)?;
            if row.origin.is_none() {
                return Err(INVALID);
            }
        }
        if lines != version.lines {
            return Err(INVALID);
        }
        Ok((version.data, full))
    }

    pub fn render<P: VerifiedObjectProvider>(
        mut self,
        session: &SnapshotSession<P>,
        request: BlameRequest<'_>,
        max_bytes: usize,
    ) -> Result<CompletePorcelain, BlameError> {
        if max_bytes > BlameOptions::MAX_OUTPUT_LIMIT {
            return Err(BlameError::InvalidRequest);
        }
        let (data, full) = self.resolve(session, request)?;
        let groups = full.0.as_slice().iter().map(|row| row.group(request.path));
        indexed_body(
            data.as_slice(),
            groups,
            &self.control,
            &self.budget,
            max_bytes,
        )
    }

    pub fn groups<P: VerifiedObjectProvider>(
        self,
        session: &SnapshotSession<P>,
        request: BlameRequest<'_>,
        selection: (u32, u32),
        max_bytes: usize,
    ) -> Result<IndexedGroups, BlameError> {
        Ok(self
            .groups_with_table(session, request, selection, max_bytes, None)?
            .0)
    }

    /// Resolve once. Optional reader-local acceleration gets separate admission
    /// and must never prevent an otherwise valid small selection from fitting.
    pub fn groups_with_table<P: VerifiedObjectProvider>(
        mut self,
        session: &SnapshotSession<P>,
        request: BlameRequest<'_>,
        selection: (u32, u32),
        max_bytes: usize,
        resident: Option<&CapacityBudget>,
    ) -> Result<(IndexedGroups, Option<GroupTable>), BlameError> {
        if max_bytes > BlameOptions::MAX_OUTPUT_LIMIT {
            return Err(BlameError::InvalidRequest);
        }
        let (data, full) = self.resolve(session, request)?;
        let groups = || full.0.as_slice().iter().map(|row| row.group(request.path));
        let response = indexed_groups(
            data,
            groups(),
            selection,
            &self.control,
            &self.budget,
            max_bytes,
        )?;
        let table =
            resident.and_then(|budget| GroupTable::build(groups(), budget, &self.control).ok());
        self.control.check()?;
        Ok((response, table))
    }
}
