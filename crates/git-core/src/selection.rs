//! Complete typed object selection for fetch, backup and catalog compaction.
//! Commit ordering for history truncation is a separate topological contract.

use crate::{
    SnapshotSession, VerifiedObjectProvider,
    executor::CapacityError,
    objects::{Result, invalid, metadata_header_end},
    storage::{ChargedVec, Map, Set},
};
use gix_hash::ObjectId;
use gix_object::{Kind, commit::ref_iter::Token};

pub struct ObjectSelection {
    ids: ChargedVec<ObjectId>,
    // Physical inventories record membership without probing graph types.
    membership: Map<ObjectId, Option<Kind>>,
    identity: crate::SnapshotIdentity,
}

impl ObjectSelection {
    pub fn iter(&self) -> impl Iterator<Item = ObjectId> + '_ {
        self.ids.as_slice().iter().copied()
    }
    pub fn len(&self) -> usize {
        self.ids.as_slice().len()
    }
    pub fn is_empty(&self) -> bool {
        self.ids.as_slice().is_empty()
    }
    pub fn contains(&self, id: &ObjectId) -> bool {
        self.membership.get(id).is_some()
    }
    pub fn identity(&self) -> &crate::SnapshotIdentity {
        &self.identity
    }

    /// An explicit physical catalog inventory. Unlike a ref closure this must
    /// preserve unreachable objects; it cannot be used as want authorization.
    pub fn catalog<P: VerifiedObjectProvider>(
        session: &SnapshotSession<P>,
        ids: impl IntoIterator<Item = ObjectId>,
    ) -> Result<Self> {
        let mut selection = Self::empty(session)?;
        for id in ids {
            selection.insert(session, id, None)?;
        }
        Ok(selection)
    }

    fn empty<P: VerifiedObjectProvider>(session: &SnapshotSession<P>) -> Result<Self> {
        Ok(Self {
            ids: ChargedVec::new(session.capacity.clone(), session.limits.max_graph_objects)?,
            membership: Map::new(session.capacity.clone(), session.limits.max_graph_objects)?,
            identity: session.identity().clone(),
        })
    }
    fn insert<P: VerifiedObjectProvider>(
        &mut self,
        session: &SnapshotSession<P>,
        id: ObjectId,
        kind: Option<Kind>,
    ) -> Result<()> {
        session.control.check()?;
        if id.kind() != session.identity().object_hash || id.is_null() {
            return Err(invalid("selection object identity is invalid"));
        }
        // The typed walk already checked duplicates; catalogs can overlap.
        if kind.is_none() && self.contains(&id) {
            return Ok(());
        }
        self.membership.insert(id, kind, &session.control)?;
        self.ids.push(id, &session.control)
    }
}

#[derive(Clone, Copy)]
enum Frame {
    Enter {
        id: ObjectId,
        expected: Option<Kind>,
    },
    Leave(ObjectId),
}

type TagCandidate = std::result::Result<(ObjectId, ObjectId), crate::StopReason>;

// include-tag prepends eligible tag closures in reverse ref order (the walk is
// LIFO). A tag can point into *any* shared subtree. Preserve the exact pack
// order without re-probing objects or decoding that subtree a second time.
struct TagOrder {
    children: ChargedVec<ObjectId>,
    ranges: Map<ObjectId, (usize, usize)>,
}

impl TagOrder {
    // Replay is a small incremental-fetch optimization, not an inventory of
    // every edge in a clone. Larger graphs keep just the live DFS stack.
    const MAX_EDGES: usize = 4096;

    fn apply<P: VerifiedObjectProvider>(
        self,
        session: &SnapshotSession<P>,
        selection: &mut ObjectSelection,
        mut tags: ChargedVec<ObjectId>,
    ) -> Result<()> {
        let control = &session.control;
        let mut ordered = ChargedVec::new(session.capacity.clone(), selection.len())?;
        let mut seen = Set::new(session.capacity.clone(), session.limits.max_graph_objects)?;
        while let Some(id) = tags.pop() {
            if !seen.insert(id, control)? {
                continue;
            }
            if selection.contains(&id) {
                ordered.push(id, control)?;
            }
            // An omitted shallow commit can still lead to included parents.
            if let Some(&(start, end)) = self.ranges.get(&id) {
                for child in &self.children.as_slice()[start..end] {
                    tags.push(*child, control)?;
                }
            }
        }
        // Every node reached above has all its descendants visited. Removing
        // those from the original DFS leaves exactly the remaining root order.
        for id in selection.iter() {
            control.check()?;
            if !seen.contains(&id) {
                ordered.push(id, control)?;
            }
        }
        selection.ids = ordered;
        Ok(())
    }
}

impl<P: VerifiedObjectProvider> SnapshotSession<P> {
    /// Select roots, all typed tag/tree/blob edges and all commit parents except
    /// explicit shallow boundaries. Excluded objects must come from a separately
    /// established common-history closure. No timestamps prune ancestry.
    pub fn select_objects(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
        excluded: Option<&ObjectSelection>,
        shallow: &[ObjectId],
    ) -> Result<ObjectSelection> {
        self.select_with(roots, excluded, shallow, false, std::iter::empty())
            .map(|(selection, _)| selection)
    }

    pub(crate) fn select_upload(
        &self,
        roots: impl Iterator<Item = ObjectId> + Clone,
        common: &[ObjectId],
        client_shallow: &[ObjectId],
        boundaries: &[ObjectId],
        tags: impl Iterator<Item = (ObjectId, Option<ObjectId>)> + Clone,
    ) -> Result<ObjectSelection> {
        // Only a closure built here, with these exact transfer limits and no
        // client frontier, proves we may stop at an omitted commit.
        let excluded = self.select_objects(common.iter().copied(), None, client_shallow)?;
        // Borrow the catalog even if thousands of tags are unrelated. Poll
        // while filtering too, including a long run of non-annotated refs.
        let candidates = tags.filter_map(|(id, peeled)| {
            if let Err(stop) = self.control.check() {
                return Some(Err(stop));
            }
            let target = peeled?;
            (!excluded.contains(&target)).then_some(Ok((id, target)))
        });
        let complete = client_shallow.is_empty();
        let selection = match self.select_with(
            roots.clone(),
            Some(&excluded),
            boundaries,
            complete,
            candidates.clone(),
        ) {
            Ok((selection, false)) => return Ok(selection),
            Ok((selection, true)) => selection,
            // Even a small replay can contend with the provider's workspace.
            // Only budget exhaustion can disable it, never a validation,
            // allocation, cancellation or I/O error.
            Err(error)
                if error.downcast_ref() == Some(&CapacityError::Exhausted)
                    && candidates.clone().next().is_some() =>
            {
                self.select_with(
                    roots.clone(),
                    Some(&excluded),
                    boundaries,
                    complete,
                    std::iter::empty(),
                )?
                .0
            }
            Err(error) => return Err(error),
        };
        // Original bounded two-pass order: only retain eligible tag roots
        // across the second pass, not the first closure or any edge index.
        let mut tags = ChargedVec::new(self.capacity.clone(), crate::MAX_REFS)?;
        for candidate in candidates {
            let (id, target) = candidate?;
            if selection.contains(&target) {
                tags.push(id, &self.control)?;
            }
        }
        if tags.as_slice().is_empty() {
            return Ok(selection);
        }
        drop(selection);
        self.select_with(
            roots.chain(tags.as_slice().iter().copied()),
            Some(&excluded),
            boundaries,
            complete,
            std::iter::empty(),
        )
        .map(|(selection, _)| selection)
    }

    fn select_with(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
        excluded: Option<&ObjectSelection>,
        shallow: &[ObjectId],
        complete_common: bool,
        candidates: impl Iterator<Item = TagCandidate> + Clone,
    ) -> Result<(ObjectSelection, bool)> {
        self.control.check()?;
        if excluded.is_some_and(|selection| selection.identity() != self.identity()) {
            return Err(invalid("excluded closure belongs to a different snapshot"));
        }
        let mut selection = ObjectSelection::empty(self)?;
        // Keep checked kinds in the output index. Only omitted IDs need
        // temporary storage; both indexes share one traversal limit.
        let excluded = excluded.filter(|selection| !selection.is_empty());
        let mut omitted_kinds = Map::new(self.capacity.clone(), self.limits.max_graph_objects)?;
        let mut remaining = self.limits.max_graph_objects;
        let mut active = Set::new(self.capacity.clone(), self.limits.max_graph_objects)?;
        let mut boundaries = Set::new(self.capacity.clone(), self.limits.max_graph_objects)?;
        for id in shallow {
            boundaries.insert(*id, &self.control)?;
        }
        let max_pending = self
            .limits
            .max_graph_edges
            .checked_add(self.limits.max_graph_objects)
            .ok_or_else(|| invalid("selection worklist size overflow"))?;
        let mut pending = ChargedVec::new(self.capacity.clone(), max_pending)?;
        for id in roots {
            pending.push(Frame::Enter { id, expected: None }, &self.control)?;
        }
        let mut order = None;
        let mut candidates = candidates.peekable();
        if candidates.peek().is_some() {
            // When all remaining tags point directly at wants, their inclusion
            // is already certain. Walk in final order with no edge recording.
            let mut wanted = Set::new(self.capacity.clone(), self.limits.max_graph_objects)?;
            for frame in pending.as_slice() {
                if let Frame::Enter { id, .. } = frame {
                    wanted.insert(*id, &self.control)?;
                }
            }
            for candidate in candidates.clone() {
                let (id, target) = candidate?;
                if !wanted.contains(&target) && !wanted.contains(&id) {
                    order = Some(TagOrder {
                        children: ChargedVec::new(
                            self.capacity.clone(),
                            self.limits.max_graph_edges,
                        )?,
                        ranges: Map::new(self.capacity.clone(), self.limits.max_graph_objects)?,
                    });
                    break;
                }
            }
            if order.is_none() {
                for candidate in candidates.clone() {
                    let (id, _) = candidate?;
                    pending.push(Frame::Enter { id, expected: None }, &self.control)?;
                }
            }
        }
        let mut needs_tag_pass = false;
        let mut tags = ChargedVec::new(self.capacity.clone(), max_pending)?;
        let mut edges = 0usize;
        loop {
            let Some(frame) = pending.pop() else {
                if order.is_none() || !tags.as_slice().is_empty() {
                    break;
                }
                // Freeze eligibility before adding any tags. Resume the same
                // typed walk and charge new objects and edges to its limits.
                for candidate in candidates.by_ref() {
                    let (id, target) = candidate?;
                    if selection.contains(&target) {
                        tags.push(id, &self.control)?;
                        pending.push(Frame::Enter { id, expected: None }, &self.control)?;
                    }
                }
                if tags.as_slice().is_empty() {
                    break;
                }
                continue;
            };
            self.control.check()?;
            let (id, expected) = match frame {
                Frame::Leave(id) => {
                    active.remove(&id);
                    continue;
                }
                Frame::Enter { id, expected } => (id, expected),
            };
            let omitted = excluded.is_some_and(|selection| selection.contains(&id));
            let known = if omitted {
                omitted_kinds.get(&id).copied()
            } else {
                selection.membership.get(&id).copied().flatten()
            };
            // Only reuse a probe from this walk, never the excluded closure's
            // potentially different transfer limits. Check every typed edge.
            let kind = match known {
                Some(kind) => kind,
                None => {
                    remaining = remaining
                        .checked_sub(1)
                        .ok_or_else(|| invalid("selected graph object limit exceeded"))?;
                    self.transfer_header(&id)?
                        .ok_or_else(|| invalid("missing selected physical object"))?
                        .kind
                }
            };
            if expected.is_some_and(|expected| kind != expected) {
                return Err(invalid("selected graph edge type mismatch"));
            }
            if known.is_some() {
                if active.contains(&id) {
                    return Err(invalid("selected object graph cycle"));
                }
                continue;
            }
            if omitted {
                omitted_kinds.insert(id, kind, &self.control)?;
                // A common commit can be shallow. Follow its newly requested
                // parents during deepen, but prune complete trees and blobs.
                if matches!(kind, Kind::Tree | Kind::Blob)
                    || (kind == Kind::Commit && complete_common)
                {
                    continue;
                }
            } else {
                selection.insert(self, id, Some(kind))?;
            }
            active.insert(id, &self.control)?;
            pending.push(Frame::Leave(id), &self.control)?;
            let start = order
                .as_ref()
                .map_or(0, |order| order.children.as_slice().len());
            let mut child = |target: ObjectId, kind: Kind| -> Result<()> {
                edges = edges
                    .checked_add(1)
                    .filter(|edges| *edges <= self.limits.max_graph_edges)
                    .ok_or_else(|| invalid("selected graph edge limit exceeded"))?;
                if edges > TagOrder::MAX_EDGES && order.is_some() {
                    order = None;
                    needs_tag_pass = true;
                }
                if let Some(order) = &mut order {
                    order.children.push(target, &self.control)?;
                }
                pending.push(
                    Frame::Enter {
                        id: target,
                        expected: Some(kind),
                    },
                    &self.control,
                )
            };
            match kind {
                Kind::Blob => {}
                Kind::Tree => {
                    let tree = self.required(&id, Kind::Tree)?;
                    let mut entries =
                        gix_object::TreeRefIter::from_bytes(tree.data.as_slice(), id.kind());
                    while let Some(entry) = entries.next_controlled(&|| check(&self.control))? {
                        if entry.mode.is_commit() {
                            continue;
                        }
                        child(
                            entry.oid.to_owned(),
                            if entry.mode.is_tree() {
                                Kind::Tree
                            } else {
                                Kind::Blob
                            },
                        )?;
                    }
                }
                Kind::Commit => {
                    let commit = self.required(&id, Kind::Commit)?;
                    let end = metadata_header_end(
                        commit.data.as_slice(),
                        self.limits.max_metadata_bytes,
                        &self.control,
                    )?;
                    for token in gix_object::CommitRefIter::from_bytes(
                        &commit.data.as_slice()[..end],
                        id.kind(),
                    ) {
                        self.control.check()?;
                        match token? {
                            Token::Tree { id } => child(id, Kind::Tree)?,
                            Token::Parent { id: parent } if !boundaries.contains(&id) => {
                                child(parent, Kind::Commit)?
                            }
                            Token::Author { .. } => break,
                            _ => {}
                        }
                    }
                }
                Kind::Tag => {
                    let (target, kind) = self.tag_target(&id)?;
                    child(target, kind)?;
                }
            }
            if let Some(order) = &mut order {
                let end = order.children.as_slice().len();
                if start != end {
                    order.ranges.insert(id, (start, end), &self.control)?;
                }
            }
        }
        drop(pending);
        drop(active);
        drop(omitted_kinds);
        drop(boundaries);
        if let Some(order) = order
            && !tags.as_slice().is_empty()
        {
            order.apply(self, &mut selection, tags)?;
        }
        self.control.check()?;
        Ok((selection, needs_tag_pass))
    }
}

impl<S: crate::pack::ranges::PackSource> SnapshotSession<crate::pack::ranges::RangePackSet<S>> {
    /// Enumerate every physical catalog object, independently of ref reachability.
    /// Only compaction/backup administration may use this as a storage inventory;
    /// it never authorizes an upload-pack want.
    pub fn catalog_objects(&self) -> Result<ObjectSelection> {
        self.catalog_objects_except(&Default::default())
    }

    /// Retain only proven full-object packs, self-contained OFS bootstraps or
    /// self-contained REF rewrites. The new pack must be disjoint, but all
    /// source packs remain available for reconstruction.
    pub fn catalog_objects_except(
        &self,
        retained: &std::collections::BTreeSet<usize>,
    ) -> Result<ObjectSelection> {
        let mut selection = ObjectSelection::empty(self)?;
        let mut checked = Set::new(self.capacity.clone(), retained.len())?;
        self.provider.for_each_object_in(
            &self.control,
            |pack| !retained.contains(&pack),
            |id| {
                if !self.retained_copy(&id, retained, &mut checked)? {
                    selection.insert(self, id, None)?;
                }
                Ok(())
            },
        )?;
        self.control.check()?;
        Ok(selection)
    }
}

fn check(control: &crate::Control) -> gix_error::Result {
    control
        .check()
        .map_err(|error| gix_error::Error::from_boxed(Box::new(error)))
}
