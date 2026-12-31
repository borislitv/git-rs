use super::semantics::Edge;
use super::storage::{ChargedVec, Map, Set, sort_controlled};
use super::{Command, PriorClosure, ReceiveLimits, Warning, nonnull, semantics};
use crate::objects::{Result, VerifiedObject, invalid};
use crate::{SnapshotSession, VerifiedObjectProvider};
use gix_hash::ObjectId;
use gix_object::Kind;

#[derive(Clone, Copy)]
enum Frame {
    Enter(Edge),
    Leave(ObjectId, Kind, bool),
}

// A gitlink names a commit in a different repository. A single ordinary
// entry anywhere in the tree requires the full descendant proof.
fn leaf_tree(id: &ObjectId, data: &[u8], control: &crate::Control) -> Result<bool> {
    if data.is_empty() {
        return Ok(true);
    }
    if !data.starts_with(b"160000 ") {
        return Ok(false);
    }
    let mut entries = gix_object::TreeRefIter::from_bytes(data, id.kind());
    let check = || {
        control
            .check()
            .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))
    };
    while let Some(entry) = entries.next_controlled(&check)? {
        if !entry.mode.is_commit() {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Clone, Copy)]
struct Completion {
    kind: Kind,
    warned: bool,
}

impl Completion {
    fn clean(kind: Kind) -> Self {
        Self {
            kind,
            warned: false,
        }
    }
}

pub(super) struct Work<'a, P> {
    snapshot: &'a SnapshotSession<P>,
    prior: Option<&'a dyn PriorClosure>,
    limits: ReceiveLimits,
    decoded: u64,
    reads: usize,
    edges: usize,
    visited: usize,
    complete: Map<ObjectId, Completion>,
    gitmodules: Map<ObjectId, bool>,
    warnings_seen: Set<(ObjectId, semantics::WarningKind)>,
    warnings: ChargedVec<Warning>,
}

impl<'a, P: VerifiedObjectProvider> Work<'a, P> {
    pub fn new(
        snapshot: &'a SnapshotSession<P>,
        limits: ReceiveLimits,
        prior: Option<&'a dyn PriorClosure>,
    ) -> Result<Self> {
        // Proven boundaries are exempt from the new-object limit, but each
        // still needs a verified read. Packed inventory has no prior source.
        let max_complete = if prior.is_some() {
            limits.max_object_reads
        } else {
            snapshot.limits.max_graph_objects
        };
        Ok(Self {
            snapshot,
            prior,
            limits,
            decoded: 0,
            reads: 0,
            edges: 0,
            visited: 0,
            complete: Map::new(snapshot.capacity.clone(), max_complete)?,
            gitmodules: Map::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?,
            warnings_seen: Set::new(snapshot.capacity.clone(), limits.max_warnings)?,
            warnings: ChargedVec::new(snapshot.capacity.clone(), limits.max_warnings)?,
        })
    }

    fn record(&mut self, id: ObjectId, result: Completion, prior: bool) -> Result<()> {
        if !prior {
            if self.visited >= self.snapshot.limits.max_graph_objects {
                return Err(invalid("receive visited-object limit exceeded"));
            }
            self.visited += 1;
        }
        self.complete.insert(id, result, &self.snapshot.control)
    }

    pub fn complete_packed_leaf(&mut self, id: ObjectId, kind: Kind) -> Result<()> {
        if kind == Kind::Blob {
            self.record(id, Completion::clean(kind), false)?;
        }
        Ok(())
    }

    pub fn complete_incoming_blob(&mut self, id: ObjectId) -> Result<()> {
        if self.complete.get(&id).is_none() {
            let proven = match self.prior {
                Some(prior) => prior.contains_leaf(&id)?,
                None => false,
            };
            self.record(id, Completion::clean(Kind::Blob), proven)?;
        }
        Ok(())
    }

    pub fn charge(&mut self, size: usize) -> Result<()> {
        self.snapshot.control.check()?;
        self.reads = self
            .reads
            .checked_add(1)
            .filter(|reads| *reads <= self.limits.max_object_reads)
            .ok_or_else(|| invalid("receive object-read budget exceeded"))?;
        self.decoded = self
            .decoded
            .checked_add(u64::try_from(size)?)
            .filter(|bytes| *bytes <= self.limits.max_decoded_bytes)
            .ok_or_else(|| invalid("receive aggregate decoded-byte budget exceeded"))?;
        Ok(())
    }

    pub fn read(&mut self, id: &ObjectId) -> Result<VerifiedObject> {
        nonnull(id)?;
        // Admission is established before allocation by the provider. Charge
        // aggregate CPU work after the exact verified physical size is known.
        let object = self
            .snapshot
            .verified_object(id)?
            .ok_or_else(|| invalid("missing receive graph object"))?;
        self.charge(object.as_slice().len())?;
        Ok(object)
    }

    pub fn inspect(
        &mut self,
        id: &ObjectId,
        kind: Kind,
        bytes: &[u8],
        mut edge: impl FnMut(Edge) -> Result<()>,
    ) -> Result<bool> {
        let snapshot = self.snapshot;
        let control = &snapshot.control;
        let edges = &mut self.edges;
        let warnings = &mut self.warnings;
        let warnings_seen = &mut self.warnings_seen;
        let mut warned = false;
        semantics::inspect(
            *id,
            kind,
            bytes,
            control,
            &snapshot.capacity,
            snapshot.limits.max_metadata_bytes,
            snapshot.limits.max_graph_edges,
            |value| {
                control.check()?;
                *edges = edges
                    .checked_add(1)
                    .filter(|edges| *edges <= snapshot.limits.max_graph_edges)
                    .ok_or_else(|| invalid("receive aggregate edge budget exceeded"))?;
                edge(value)
            },
            |warning| {
                warned = true;
                if warnings_seen.insert((warning.object, warning.kind), control)? {
                    warnings.push(warning, control)?;
                }
                Ok(())
            },
        )?;
        Ok(warned)
    }

    pub fn warning_free(&self, id: &ObjectId) -> bool {
        self.complete.get(id).is_some_and(|result| !result.warned)
    }

    pub fn closure(&mut self, root: ObjectId, expected: Option<Kind>) -> Result<()> {
        self.snapshot.control.check()?;
        if let Some(result) = self.complete.get(&root) {
            if expected.is_some_and(|expected| expected != result.kind) {
                return Err(invalid("unexpected receive root object type"));
            }
            return Ok(());
        }
        // Consume this read on the first frame; never hold its bytes across
        // the traversal of its children or issue a separate header lookup.
        let object = self.read(&root)?;
        let kind = object.header().kind;
        let mut root_object = Some(object);
        if expected.is_some_and(|expected| expected != kind) {
            return Err(invalid("unexpected receive root object type"));
        }
        let snapshot = self.snapshot;
        let mut stack = ChargedVec::new(
            snapshot.capacity.clone(),
            snapshot
                .limits
                .max_graph_edges
                .checked_add(snapshot.limits.max_graph_objects)
                .ok_or_else(|| invalid("receive graph worklist overflow"))?,
        )?;
        let mut active = Set::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?;
        stack.push(
            Frame::Enter(Edge {
                id: root,
                kind,
                parent: false,
                gitmodules: false,
            }),
            &snapshot.control,
        )?;
        // Save the parent's accumulated warnings at entry. Propagate a
        // child's result at exit, including when another root visited it
        // first and its diagnostic has already been reported.
        let mut warned = false;
        while let Some(frame) = stack.pop() {
            snapshot.control.check()?;
            match frame {
                Frame::Leave(id, kind, parent_warned) => {
                    active.remove(&id);
                    self.record(id, Completion { kind, warned }, false)?;
                    warned |= parent_warned;
                }
                Frame::Enter(edge) => {
                    let completed = self.complete.get(&edge.id).copied();
                    if let Some(result) = completed {
                        if result.kind != edge.kind {
                            return Err(invalid("receive graph edge type mismatch"));
                        }
                        warned |= result.warned;
                        if !edge.gitmodules {
                            continue;
                        }
                        if let Some(parse_warning) = self.gitmodules.get(&edge.id) {
                            warned |= *parse_warning;
                            continue;
                        }
                    }
                    let object = match root_object.take() {
                        Some(object) => {
                            debug_assert_eq!(edge.id, root);
                            object
                        }
                        None => self.read(&edge.id)?,
                    };
                    if object.header().kind != edge.kind {
                        return Err(invalid("receive graph edge type mismatch"));
                    }
                    // A .gitmodules warning belongs to each naming tree, not
                    // to the same bytes reached through an ordinary blob edge.
                    if edge.gitmodules {
                        let parse_warning = super::gitmodules::validate(
                            object.as_slice(),
                            &snapshot.control,
                            &snapshot.capacity,
                            snapshot.limits.max_metadata_bytes,
                        )?;
                        self.gitmodules
                            .insert(edge.id, parse_warning, &snapshot.control)?;
                        if parse_warning {
                            self.warnings.push(
                                Warning {
                                    object: edge.id,
                                    kind: semantics::WarningKind::GitmodulesParse,
                                },
                                &snapshot.control,
                            )?;
                            warned = true;
                        }
                        if completed.is_some() {
                            continue;
                        }
                    }
                    if active.contains(&edge.id) {
                        return Err(invalid("receive object graph cycle"));
                    }
                    if let Some(prior) = self.prior {
                        let leaf = edge.kind == Kind::Blob
                            || (edge.kind == Kind::Tree
                                && leaf_tree(&edge.id, object.as_slice(), &snapshot.control)?);
                        let closed = if leaf {
                            prior.contains_leaf(&edge.id)?
                        } else {
                            prior.contains(&edge.id)?
                        };
                        if closed {
                            self.record(edge.id, Completion::clean(edge.kind), true)?;
                            continue;
                        }
                    }
                    active.insert(edge.id, &snapshot.control)?;
                    stack.push(Frame::Leave(edge.id, edge.kind, warned), &snapshot.control)?;
                    warned = self.inspect(&edge.id, edge.kind, object.as_slice(), |child| {
                        stack.push(Frame::Enter(child), &snapshot.control)
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Called only after typed closure of every new target. Group only the
    /// ancestry queries; both result vectors stay in command order.
    pub fn fast_forwards(&mut self, commands: &[Command]) -> Result<ChargedVec<bool>> {
        let snapshot = self.snapshot;
        let mut results = ChargedVec::new(snapshot.capacity.clone(), commands.len())?;
        let mut queries = ChargedVec::new(snapshot.capacity.clone(), commands.len())?;
        for (i, command) in commands.iter().enumerate() {
            let trivial = command.old().is_null() || command.old() == command.new();
            results.push(trivial, &snapshot.control)?;
            if !trivial && !command.new().is_null() && !command.name().starts_with(b"refs/tags/") {
                queries.push(i, &snapshot.control)?;
            }
        }
        sort_controlled(
            queries.as_mut_slice(),
            &snapshot.capacity,
            &snapshot.control,
            |&a, &b| commands[a].new().cmp(&commands[b].new()),
        )?;
        let mut rest = queries.as_slice();
        while let Some(&first) = rest.first() {
            let tip = commands[first].new();
            let end = rest.partition_point(|&i| commands[i].new() == tip);
            let (group, tail) = rest.split_at(end);
            rest = tail;
            // Each unique old commit has a representative result slot.
            // Non-commit old objects are legal only outside refs/heads/.
            let mut wanted = Map::new(snapshot.capacity.clone(), group.len())?;
            let mut remaining = 0;
            for &i in group {
                snapshot.control.check()?;
                let old = commands[i].old();
                let slot = match wanted.get(&old) {
                    Some(&slot) => slot,
                    None => {
                        let kind = match self.complete.get(&old) {
                            Some(result) => result.kind,
                            None => self.read(&old)?.header().kind,
                        };
                        let slot = (kind == Kind::Commit).then_some(i);
                        remaining += usize::from(slot.is_some());
                        wanted.insert(old, slot, &snapshot.control)?;
                        slot
                    }
                };
                if slot.is_none() && commands[i].name().starts_with(b"refs/heads/") {
                    return Err(invalid("old branch target is not a physical commit"));
                }
            }
            if remaining == 0
                || self
                    .complete
                    .get(&tip)
                    .is_some_and(|r| r.kind != Kind::Commit)
            {
                continue;
            }
            self.mark_ancestors(tip, &wanted, remaining, results.as_mut_slice())?;
            for &i in group {
                snapshot.control.check()?;
                if let Some(&Some(slot)) = wanted.get(&commands[i].old()) {
                    results.as_mut_slice()[i] = results.as_slice()[slot];
                }
            }
        }
        Ok(results)
    }

    fn mark_ancestors(
        &mut self,
        descendant: ObjectId,
        wanted: &Map<ObjectId, Option<usize>>,
        mut remaining: usize,
        results: &mut [bool],
    ) -> Result<()> {
        let snapshot = self.snapshot;
        let mut pending =
            ChargedVec::new(snapshot.capacity.clone(), snapshot.limits.max_graph_edges)?;
        let mut seen = Set::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?;
        pending.push(descendant, &snapshot.control)?;
        while let Some(id) = pending.pop() {
            snapshot.control.check()?;
            if !seen.insert(id, &snapshot.control)? {
                continue;
            }
            let object = self.read(&id)?;
            if object.header().kind != Kind::Commit {
                return Err(invalid("branch parent is not a commit"));
            }
            self.inspect(&id, Kind::Commit, object.as_slice(), |edge| {
                if edge.parent {
                    if let Some(slot) = wanted.get(&edge.id) {
                        let slot = slot.ok_or_else(|| invalid("branch parent is not a commit"))?;
                        if !results[slot] {
                            results[slot] = true;
                            remaining -= 1;
                        }
                    }
                    // A match is not a traversal boundary: another requested
                    // old commit may be farther back, even inside prior closure.
                    if remaining != 0 {
                        pending.push(edge.id, &snapshot.control)?;
                    }
                }
                Ok(())
            })?;
            if remaining == 0 {
                break;
            }
        }
        Ok(())
    }

    pub fn finish(self) -> ChargedVec<Warning> {
        self.warnings
    }
}
