use super::semantics::Edge;
use super::storage::{ChargedVec, Map, Set};
use super::{PriorClosure, ReceiveLimits, Warning, nonnull, semantics};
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

pub(super) struct Work<'a, P> {
    snapshot: &'a SnapshotSession<P>,
    limits: ReceiveLimits,
    decoded: u64,
    reads: usize,
    edges: usize,
    complete: Set<ObjectId>,
    warned: Set<ObjectId>,
    packed_complete: Option<Map<ObjectId, Kind>>,
    gitmodules_done: Set<ObjectId>,
    warnings_seen: Set<(ObjectId, semantics::WarningKind)>,
    warnings: ChargedVec<Warning>,
}

impl<'a, P: VerifiedObjectProvider> Work<'a, P> {
    pub fn new(
        snapshot: &'a SnapshotSession<P>,
        limits: ReceiveLimits,
        packed: bool,
    ) -> Result<Self> {
        Ok(Self {
            snapshot,
            limits,
            decoded: 0,
            reads: 0,
            edges: 0,
            complete: Set::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?,
            warned: Set::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?,
            packed_complete: packed
                .then(|| Map::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects))
                .transpose()?,
            gitmodules_done: Set::new(
                snapshot.capacity.clone(),
                snapshot.limits.max_graph_objects,
            )?,
            warnings_seen: Set::new(snapshot.capacity.clone(), limits.max_warnings)?,
            warnings: ChargedVec::new(snapshot.capacity.clone(), limits.max_warnings)?,
        })
    }

    pub fn complete_packed_leaf(&mut self, id: ObjectId, kind: Kind) -> Result<()> {
        if kind == Kind::Blob
            && let Some(complete) = &mut self.packed_complete
        {
            complete.insert(id, kind, &self.snapshot.control)?;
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
        !self.warned.contains(id)
    }

    pub fn closure(
        &mut self,
        root: ObjectId,
        expected: Option<Kind>,
        prior: Option<&dyn PriorClosure>,
    ) -> Result<()> {
        if let Some(kind) = self.packed_complete.as_ref().and_then(|map| map.get(&root)) {
            self.snapshot.control.check()?;
            if expected.is_some_and(|expected| expected != *kind) {
                return Err(invalid("unexpected receive root object type"));
            }
            return Ok(());
        }
        // An ordinary root needs a verified read to establish its type.
        // Consume that same object on the first frame; never hold its bytes
        // across the traversal of its children. Packed roots use headers.
        let mut root_object = if self.packed_complete.is_none() {
            Some(self.read(&root)?)
        } else {
            None
        };
        let kind = match &root_object {
            Some(object) => object.header().kind,
            None => {
                self.snapshot
                    .header(&root)?
                    .ok_or_else(|| invalid("missing packed receive root"))?
                    .kind
            }
        };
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
                    if let Some(complete) = &mut self.packed_complete {
                        complete.insert(id, kind, &snapshot.control)?;
                    } else {
                        self.complete.insert(id, &snapshot.control)?;
                        if warned {
                            self.warned.insert(id, &snapshot.control)?;
                        }
                    }
                    warned |= parent_warned;
                }
                Frame::Enter(edge) => {
                    if let Some(kind) = self
                        .packed_complete
                        .as_ref()
                        .and_then(|map| map.get(&edge.id))
                    {
                        if *kind != edge.kind {
                            return Err(invalid("receive graph edge type mismatch"));
                        }
                        if !edge.gitmodules || self.gitmodules_done.contains(&edge.id) {
                            continue;
                        }
                    }
                    // Check type even if a different typed edge visited this ID.
                    // An OID-only visited fast path before this check is unsound.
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
                    // Filename-derived context must be checked before an OID-only
                    // completion shortcut, including a previously ordinary blob.
                    if edge.gitmodules
                        && self.gitmodules_done.insert(edge.id, &snapshot.control)?
                        && super::gitmodules::validate(
                            object.as_slice(),
                            &snapshot.control,
                            &snapshot.capacity,
                            snapshot.limits.max_metadata_bytes,
                        )?
                    {
                        let warning = Warning {
                            object: edge.id,
                            kind: semantics::WarningKind::GitmodulesParse,
                        };
                        if self
                            .warnings_seen
                            .insert((edge.id, warning.kind), &snapshot.control)?
                        {
                            self.warnings.push(warning, &snapshot.control)?;
                        }
                    }
                    // This diagnostic belongs to the naming tree, not to
                    // the same bytes reached through an ordinary blob edge.
                    if edge.gitmodules {
                        warned |= self
                            .warnings_seen
                            .contains(&(edge.id, semantics::WarningKind::GitmodulesParse));
                    }
                    if active.contains(&edge.id) {
                        return Err(invalid("receive object graph cycle"));
                    }
                    if self.complete.contains(&edge.id)
                        || self
                            .packed_complete
                            .as_ref()
                            .is_some_and(|map| map.get(&edge.id).is_some())
                    {
                        warned |= self.warned.contains(&edge.id);
                        continue;
                    }
                    if let Some(prior) = prior {
                        let leaf = edge.kind == Kind::Blob
                            || (edge.kind == Kind::Tree
                                && leaf_tree(&edge.id, object.as_slice(), &snapshot.control)?);
                        let closed = if leaf {
                            prior.contains_leaf(&edge.id)?
                        } else {
                            prior.contains(&edge.id)?
                        };
                        if closed {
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

    /// Called only after typed closure of the complete descendant graph.
    pub fn is_fast_forward(
        &mut self,
        ancestor: ObjectId,
        descendant: ObjectId,
        branch: bool,
    ) -> Result<bool> {
        if self.read(&ancestor)?.header().kind != Kind::Commit {
            if !branch {
                return Ok(false);
            }
            return Err(invalid("old branch target is not a physical commit"));
        }
        let snapshot = self.snapshot;
        let mut pending =
            ChargedVec::new(snapshot.capacity.clone(), snapshot.limits.max_graph_edges)?;
        let mut seen = Set::new(snapshot.capacity.clone(), snapshot.limits.max_graph_objects)?;
        pending.push(descendant, &snapshot.control)?;
        while let Some(id) = pending.pop() {
            snapshot.control.check()?;
            if id == ancestor {
                return Ok(true);
            }
            if !seen.insert(id, &snapshot.control)? {
                continue;
            }
            let object = self.read(&id)?;
            if object.header().kind != Kind::Commit {
                if !branch && id == descendant {
                    return Ok(false);
                }
                return Err(invalid("branch parent is not a commit"));
            }
            let mut direct_parent = false;
            self.inspect(&id, Kind::Commit, object.as_slice(), |edge| {
                if edge.parent {
                    if edge.id == ancestor {
                        direct_parent = true;
                    } else {
                        pending.push(edge.id, &snapshot.control)?;
                    }
                }
                Ok(())
            })?;
            if direct_parent {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn finish(self) -> ChargedVec<Warning> {
        self.warnings
    }
}
