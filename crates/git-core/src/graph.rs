//! Exhaustive parent traversal, deliberately independent of timestamps.
//! Worklists and results own charged byte buffers, not logical cache weights.

use crate::executor::{CapacityError, CapacityReservation};
use gix_hash::{ObjectId, oid};
use gix_object::{Kind, commit::ref_iter::Token};
use hashbrown::HashTable;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

use crate::CapacityBuffer;
use crate::objects::{Result, SnapshotSession, VerifiedObjectProvider, invalid};
use crate::storage::{ChargedVec, Map, Set};

/// Complete reachable commit IDs in deterministic traversal order (for a fixed
/// input ref order). This is neither timestamp nor topological sorting. Keeping
/// this result alive retains its full backing-capacity reservation.
pub struct Reachable {
    ids: IdList,
}

impl Reachable {
    pub fn iter(&self) -> impl Iterator<Item = ObjectId> + '_ {
        self.ids
            .bytes
            .as_slice()
            .chunks_exact(self.ids.width)
            .map(ObjectId::from_bytes_or_panic)
    }
    pub fn len(&self) -> usize {
        self.ids.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

// Worklist/output storage is flat; membership uses a separately admitted
// maintained hash table, not an O(history^2) scan of this list.
struct IdList {
    bytes: CapacityBuffer,
    width: usize,
    max: usize,
}

pub(crate) struct Seen {
    table: HashTable<ObjectId>,
    hash: RandomState,
    _capacity: CapacityReservation,
    admitted_entries: usize,
}

impl Seen {
    fn new<P: VerifiedObjectProvider>(session: &SnapshotSession<P>) -> Result<Self> {
        Self::allocate(session, session.limits.max_graph_objects.min(16))
    }
    fn allocate<P: VerifiedObjectProvider>(
        session: &SnapshotSession<P>,
        max: usize,
    ) -> Result<Self> {
        session.control.check()?;
        // Hashbrown uses a power-of-two bucket count with <= 7/8 occupancy.
        // Twice the requested capacity plus the control-group tail is a
        // conservative pre-admission bound; reconcile with allocation_size().
        let buckets = max
            .checked_mul(2)
            .and_then(usize::checked_next_power_of_two)
            .ok_or_else(|| invalid("graph hash allocation overflow"))?;
        let upper = buckets
            .checked_mul(std::mem::size_of::<ObjectId>() + 1)
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or_else(|| invalid("graph hash allocation overflow"))?;
        let mut reservation = session.capacity.reservation(upper)?;
        let hash = RandomState::new();
        let mut table = HashTable::new();
        table
            .try_reserve(max, |id| hash.hash_one(id))
            .map_err(|_| invalid("graph hash allocation failed"))?;
        reservation.resize(table.allocation_size())?;
        session.control.check()?;
        Ok(Self {
            table,
            hash,
            _capacity: reservation,
            admitted_entries: max,
        })
    }
    pub(crate) fn contains(&self, id: &ObjectId) -> bool {
        self.table
            .find(self.hash.hash_one(id), |other| other == id)
            .is_some()
    }
    fn insert<P: VerifiedObjectProvider>(
        &mut self,
        id: ObjectId,
        session: &SnapshotSession<P>,
    ) -> Result<()> {
        if self.table.len() >= self.admitted_entries {
            let next = self
                .admitted_entries
                .saturating_mul(2)
                .min(session.limits.max_graph_objects);
            if next <= self.table.len() {
                return Err(invalid("graph object limit exceeded"));
            }
            let mut replacement = Self::allocate(session, next)?;
            // Rebuild explicitly instead of allowing HashTable to rehash the
            // complete history inside an uninterruptible reserve operation.
            for old in self.table.iter() {
                session.control.check()?;
                replacement
                    .table
                    .insert_unique(replacement.hash.hash_one(old), *old, |id| {
                        replacement.hash.hash_one(id)
                    });
            }
            std::mem::swap(self, &mut replacement);
            // Old table is freed before its capacity reservation is released.
        }
        session.control.check()?;
        self.table
            .insert_unique(self.hash.hash_one(id), id, |id| self.hash.hash_one(id));
        Ok(())
    }
}

impl IdList {
    fn new<P: VerifiedObjectProvider>(session: &SnapshotSession<P>, max: usize) -> Result<Self> {
        Ok(Self {
            bytes: session.capacity.buffer(0)?,
            width: session.identity().object_hash.len_in_bytes(),
            max,
        })
    }
    fn len(&self) -> usize {
        self.bytes.as_slice().len() / self.width
    }
    fn push<P: VerifiedObjectProvider>(
        &mut self,
        id: &oid,
        session: &SnapshotSession<P>,
    ) -> Result<()> {
        session.control.check()?;
        if self.len() >= self.max {
            return Err(invalid("graph object/edge limit exceeded"));
        }
        let length = self.bytes.as_slice().len();
        let needed = length
            .checked_add(self.width)
            .ok_or_else(|| invalid("graph capacity overflow"))?;
        if needed > self.bytes.capacity() {
            let entries = self.len().saturating_mul(2).max(16).min(self.max);
            let capacity = entries
                .checked_mul(self.width)
                .ok_or_else(|| invalid("graph capacity overflow"))?;
            let mut replacement = session.capacity.buffer(capacity)?;
            for from in self.bytes.as_slice().chunks(64 * 1024) {
                session.control.check()?;
                let start = replacement.as_slice().len();
                replacement.resize(start + from.len(), 0)?;
                replacement.as_mut_slice()[start..].copy_from_slice(from);
            }
            self.bytes = replacement;
        }
        self.bytes.resize(needed, 0)?;
        self.bytes.as_mut_slice()[length..needed].copy_from_slice(id.as_bytes());
        Ok(())
    }
    fn pop(&mut self) -> Option<ObjectId> {
        let length = self.bytes.as_slice().len();
        if length == 0 {
            return None;
        }
        let next = length - self.width;
        let id = ObjectId::from_bytes_or_panic(&self.bytes.as_slice()[next..]);
        self.bytes
            .resize(next, 0)
            .expect("shrinking a capacity buffer");
        Some(id)
    }
}

#[derive(Clone, Copy)]
struct Peeled {
    target: ObjectId,
    kind: Kind,
    depth: usize,
}

/// One probe policy and snapshot per batch. Only completed suffixes are reusable;
/// a slot still being filled belongs to the current chain and detects cycles.
pub(crate) struct TagPeeler<'a, P> {
    session: &'a SnapshotSession<P>,
    probe: fn(&SnapshotSession<P>, &oid) -> Result<Option<gix_object::Header>>,
    tags: Map<ObjectId, usize>,
    suffixes: ChargedVec<Option<Peeled>>,
}

impl<'a, P: VerifiedObjectProvider> TagPeeler<'a, P> {
    pub(crate) fn new(
        session: &'a SnapshotSession<P>,
        probe: fn(&SnapshotSession<P>, &oid) -> Result<Option<gix_object::Header>>,
    ) -> Result<Self> {
        // At most a completed batch and one in-progress chain. This is not
        // a quota on how many disjoint chains a ref listing may contain.
        let max = session.limits.max_graph_objects.saturating_mul(2);
        Ok(Self {
            session,
            probe,
            tags: Map::new(session.capacity.clone(), max)?,
            suffixes: ChargedVec::new(session.capacity.clone(), max)?,
        })
    }

    /// A completed suffix index must not displace a required tip or ref.
    /// Use only for read-only probes or container operations that fail
    /// admission before mutating.
    pub(crate) fn admit<T>(&mut self, mut insert: impl FnMut() -> Result<T>) -> Result<T> {
        match insert() {
            Err(error)
                if !self.suffixes.as_slice().is_empty()
                    && error.downcast_ref() == Some(&CapacityError::Exhausted) =>
            {
                *self = Self::new(self.session, self.probe)?;
                insert()
            }
            result => result,
        }
    }

    pub(crate) fn peel(&mut self, id: ObjectId) -> Result<(ObjectId, Kind)> {
        if self.suffixes.as_slice().len() >= self.session.limits.max_graph_objects
            && self.tags.get(&id).is_none()
        {
            *self = Self::new(self.session, self.probe)?;
        }
        match self.peel_chain(id, true) {
            Err(error)
                if !self.suffixes.as_slice().is_empty()
                    && error.downcast_ref() == Some(&CapacityError::Exhausted) =>
            {
                // A long chain may fit the original active-ID set but not a
                // suffix index. Release it and retain only cycle/depth checks.
                *self = Self::new(self.session, self.probe)?;
                self.peel_chain(id, false)
            }
            result => result,
        }
    }

    fn peel_chain(&mut self, mut id: ObjectId, memoize: bool) -> Result<(ObjectId, Kind)> {
        let mut active = None;
        let session = self.session;
        let start = self.suffixes.as_slice().len();
        let mut expected = None;
        let mut result = loop {
            session.control.check()?;
            let cached = self.tags.get(&id);
            let kind = if cached.is_some() {
                Kind::Tag
            } else {
                (self.probe)(session, &id)?
                    .ok_or_else(|| {
                        invalid(if expected.is_some() {
                            "missing tag target"
                        } else {
                            "missing ref target"
                        })
                    })?
                    .kind
            };
            if expected.is_some_and(|expected| kind != expected) {
                return Err(invalid("tag target type mismatch"));
            }
            if kind != Kind::Tag {
                break Peeled {
                    target: id,
                    kind,
                    depth: 0,
                };
            }
            if let Some(&slot) = cached {
                break self.suffixes.as_slice()[slot].ok_or_else(|| invalid("tag cycle"))?;
            }
            if memoize {
                let slot = self.suffixes.as_slice().len();
                if slot - start >= session.limits.max_graph_objects {
                    return Err(invalid("graph object limit exceeded"));
                }
                self.suffixes.push(None, &session.control)?;
                self.tags.insert(id, slot, &session.control)?;
            } else {
                let seen = match &mut active {
                    Some(seen) => seen,
                    None => active.insert(Seen::new(session)?),
                };
                if seen.contains(&id) {
                    return Err(invalid("tag cycle"));
                }
                seen.insert(id, session)?;
            }
            let (target, kind) = session.tag_target(&id)?;
            id = target;
            expected = Some(kind);
        };
        let path = &mut self.suffixes.as_mut_slice()[start..];
        if path.len() > session.limits.max_graph_objects - result.depth {
            return Err(invalid("graph object limit exceeded"));
        }
        for slot in path.iter_mut().rev() {
            session.control.check()?;
            result.depth += 1;
            *slot = Some(result);
        }
        Ok((result.target, result.kind))
    }
}

impl<P: VerifiedObjectProvider> SnapshotSession<P> {
    /// Inclusive ancestry. Even equal IDs must name a physical commit. A positive
    /// match does not hide missing/corrupt other parents: the walk completes.
    pub fn is_ancestor(&self, ancestor: &oid, descendant: &oid) -> Result<bool> {
        self.required(ancestor, Kind::Commit)?;
        let mut tips = IdList::new(self, self.limits.max_graph_edges)?;
        tips.push(descendant, self)?;
        self.walk_commits(tips, Some(ancestor), |_, _| Ok(()))?
            .map(|(_, found)| found)
            .ok_or_else(|| invalid("graph edge limit exceeded"))
    }

    /// All commits reachable from byte-named ref tips, peeling annotated tags.
    /// Only commits are returned, not a full tag/tree/blob or pack-object closure.
    /// Direct tree/blob refs are valid but add no commits. Each ref's tag chain
    /// is independently bounded by `max_graph_objects`, not the pack delta limit.
    /// Ref visibility and authorization belong to the caller's pinned snapshot.
    pub fn reachable_from_refs<'a>(
        &self,
        refs: impl IntoIterator<Item = (&'a [u8], ObjectId)>,
    ) -> Result<Reachable> {
        let mut peeler = TagPeeler::new(self, Self::header)?;
        let mut tips = IdList::new(self, self.limits.max_graph_objects)?;
        let mut refs_seen = 0usize;
        for (_, id) in refs {
            self.control.check()?;
            refs_seen = refs_seen
                .checked_add(1)
                .ok_or_else(|| invalid("ref count limit exceeded"))?;
            if refs_seen > self.limits.max_graph_objects {
                return Err(invalid("ref count limit exceeded"));
            }
            let (target, kind) = peeler.peel(id)?;
            if kind == Kind::Commit {
                peeler.admit(|| tips.push(&target, self))?;
            }
        }
        drop(peeler);
        self.ordered_commits(tips, |_, _| Ok(()))
    }

    /// Already peeled and type-checked roots. Keep the walk's membership
    /// directly when neither visitation order nor a duplicate ID list is needed.
    pub(crate) fn reachable_commits(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
    ) -> Result<Seen> {
        self.try_reachable_commits(roots)?
            .ok_or_else(|| invalid("graph edge limit exceeded"))
    }

    fn try_reachable_commits(
        &self,
        roots: impl IntoIterator<Item = ObjectId>,
    ) -> Result<Option<Seen>> {
        let mut tips = IdList::new(self, self.limits.max_graph_objects)?;
        for id in roots {
            tips.push(&id, self)?;
        }
        Ok(self
            .walk_commits(tips, None, |_, _| Ok(()))?
            .map(|(seen, _)| seen))
    }

    /// deepen-not historically applies the edge quota per exclusion, and
    /// the distinct-commit quota to the union. Only an exhausted aggregate
    /// edge counter warrants splitting the walk; propagate all other errors.
    pub(crate) fn excluded_commits(&self, roots: &Set<ObjectId>) -> Result<Seen> {
        if roots.iter().take(2).count() < 2 {
            return self.reachable_commits(roots.iter().copied());
        }
        if let Some(seen) = self.try_reachable_commits(roots.iter().copied())? {
            return Ok(seen);
        }
        let mut union = Seen::new(self)?;
        for &root in roots.iter() {
            let history = self.reachable_commits([root])?;
            for &id in history.table.iter() {
                self.control.check()?;
                if !union.contains(&id) {
                    union.insert(id, self)?;
                }
            }
        }
        Ok(union)
    }

    pub(crate) fn visit_commits(
        &self,
        tip: ObjectId,
        visit: impl FnMut(ObjectId, &crate::Object) -> Result<()>,
    ) -> Result<Reachable> {
        let mut tips = IdList::new(self, self.limits.max_graph_objects)?;
        tips.push(&tip, self)?;
        self.ordered_commits(tips, visit)
    }

    fn ordered_commits(
        &self,
        tips: IdList,
        mut visit: impl FnMut(ObjectId, &crate::Object) -> Result<()>,
    ) -> Result<Reachable> {
        let mut ids = IdList::new(self, self.limits.max_graph_objects)?;
        self.walk_commits(tips, None, |id, object| {
            ids.push(&id, self)?;
            visit(id, object)
        })?
        .ok_or_else(|| invalid("graph edge limit exceeded"))?;
        Ok(Reachable { ids })
    }

    fn walk_commits(
        &self,
        mut pending: IdList,
        target: Option<&oid>,
        mut visit: impl FnMut(ObjectId, &crate::Object) -> Result<()>,
    ) -> Result<Option<(Seen, bool)>> {
        // Initial tips were bounded separately. Until pop, multiple pending
        // edges may name the same commit, so this is not a unique-object set.
        // Each parent push is still charged to the aggregate edge counter.
        pending.max = pending.len().saturating_add(self.limits.max_graph_edges);
        let mut membership = Seen::new(self)?;
        let mut edges = 0usize;
        let mut found = false;
        while let Some(id) = pending.pop() {
            self.control.check()?;
            if membership.contains(&id) {
                continue;
            }
            let object = self.required(&id, Kind::Commit)?;
            membership.insert(id, self)?;
            visit(id, &object)?;
            found |= target.is_some_and(|target| id.as_ref() == target);
            // parent_ids() deliberately suppresses parse errors, so use tokens.
            for token in gix_object::CommitRefIter::from_bytes(object.data.as_slice(), id.kind()) {
                self.control.check()?;
                match token? {
                    Token::Parent { id } => {
                        if edges == self.limits.max_graph_edges {
                            return Ok(None);
                        }
                        edges += 1;
                        pending.push(&id, self)?;
                    }
                    // Parents form the contiguous header segment before author.
                    // Full strict commit validation belongs to receive, not graph
                    // walking. Avoid allocating unfolded signature/extra headers.
                    Token::Author { .. } => break,
                    _ => {}
                }
            }
        }
        self.control.check()?;
        Ok(Some((membership, found)))
    }
}
