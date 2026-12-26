//! Complete typed object selection for fetch, backup and catalog compaction.
//! Commit ordering for history truncation is a separate topological contract.

use crate::{
    SnapshotSession, VerifiedObjectProvider,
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
        let mut pending = ChargedVec::new(
            self.capacity.clone(),
            self.limits
                .max_graph_edges
                .checked_add(self.limits.max_graph_objects)
                .ok_or_else(|| invalid("selection worklist size overflow"))?,
        )?;
        for id in roots {
            pending.push(Frame::Enter { id, expected: None }, &self.control)?;
        }
        let mut edges = 0usize;
        while let Some(frame) = pending.pop() {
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
                if matches!(kind, Kind::Tree | Kind::Blob) {
                    continue;
                }
            } else {
                selection.insert(self, id, Some(kind))?;
            }
            active.insert(id, &self.control)?;
            pending.push(Frame::Leave(id), &self.control)?;
            let mut child = |target: ObjectId, kind: Kind| -> Result<()> {
                edges = edges
                    .checked_add(1)
                    .filter(|edges| *edges <= self.limits.max_graph_edges)
                    .ok_or_else(|| invalid("selected graph edge limit exceeded"))?;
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
        }
        self.control.check()?;
        Ok(selection)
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
