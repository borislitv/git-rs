//! Continuous branch-head reconciliation. Counts select work, never authorize
//! a cache read or publication. Every file reacquires its live SQL scope.
use super::{
    derive::{Environment, segments::Parent},
    initial, setting,
};
use crate::blame::history_index::{Block, ROWS, Row, Store};
use crate::{
    Result,
    derived_cache::CacheMaintenance,
    invalid,
    metadata::warm::{self, Head, Target},
    object_source::Source,
    process::Operation,
    protocol::Oid,
    repository::blame_source::LazySnapshot,
};
use git_rs_core::{CapacityBudget, Control, SnapshotSession};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    hash::{DefaultHasher, Hash, Hasher},
    thread,
    time::{Duration, Instant},
};

#[path = "blame_path_census.rs"]
mod census;
#[path = "blame_graph_warm.rs"]
mod graph;

const MAX_EDGES: usize = 8_000_000;
const SELECTION_BYTES: usize = 8 << 20;
const RETAINED_BYTES: usize = 512 << 20;
type Id = gix_hash::ObjectId;

// Keep exact IDs and parent hints in small sorted pages. A per-commit
// BTreeMap node estimate would evict even a path-free 4,194,304-commit
// census at every rotation. Charge actual page capacity and directory keys.
#[derive(Default)]
pub(in crate::blame) struct Parents {
    pages: BTreeMap<Id, Vec<(Id, Parent)>>,
    slots: usize,
    len: usize,
}

impl Parents {
    fn cost(&self) -> usize {
        self.pages.len() * 160 + self.slots * size_of::<(Id, Parent)>()
    }

    fn len(&self) -> usize {
        self.len
    }

    pub(in crate::blame) fn get(&self, id: &Id) -> Option<&Parent> {
        let (_, page) = self.pages.range(..=*id).next_back()?;
        let i = page.binary_search_by_key(id, |&(key, _)| key).ok()?;
        Some(&page[i].1)
    }

    fn contains_key(&self, id: &Id) -> bool {
        self.get(id).is_some()
    }

    // Only unseen commits are inserted. The first page covers the entire
    // lower tail; subsequent pages start at their smallest ID.
    fn insert(&mut self, id: Id, parent: Parent) {
        const PAGE: usize = 128;
        if self.pages.is_empty() {
            self.pages.insert(Id::from([0; 20]), Vec::new());
        }
        let (_, page) = self.pages.range_mut(..=id).next_back().expect("first page");
        let i = page.partition_point(|&(key, _)| key < id);
        self.slots -= page.capacity();
        if page.len() == page.capacity() {
            page.reserve_exact(8);
        }
        page.insert(i, (id, parent));
        self.len += 1;
        if page.len() == PAGE {
            let right = page.split_off(PAGE / 2);
            page.shrink_to_fit();
            self.slots += page.capacity() + right.capacity();
            self.pages.insert(right[0].0, right);
        } else {
            self.slots += page.capacity();
        }
    }

    fn extend(&mut self, delta: Self) {
        if self.len == 0 {
            *self = delta;
            return;
        }
        for (id, parent) in delta.pages.into_values().flatten() {
            self.insert(id, parent);
        }
    }
}

#[derive(Default)]
struct Counts {
    changed: BTreeMap<Vec<u8>, u32>,
    hot: BTreeMap<Vec<u8>, u32>,
    bytes: usize,
}
impl Counts {
    // A private delta has no promotions yet. Keep the original key in the
    // history row and copy it only on the first occurrence in this walk.
    fn record_local(&mut self, path: &[u8]) -> Result<()> {
        if let Some(changes) = self.changed.get_mut(path) {
            *changes = changes.saturating_add(1);
            Ok(())
        } else {
            self.add(path.to_vec(), 1, u32::MAX)
        }
    }

    fn merge(&mut self, mut delta: Self, threshold: u32) -> Result<()> {
        if self.bytes == 0 {
            // The delta already owns a complete, charged, sorted path map.
            // Move only the promoted keys; don't rebuild the cold majority.
            delta
                .hot
                .extend(delta.changed.extract_if(.., |_, n| *n > threshold));
            *self = delta;
            return Ok(());
        }
        // Only overlapping keys can bring an oversized sum back under the
        // cap. Resolve that case before changing any confirmed counts.
        if self.bytes + delta.bytes > census::PATH_BYTES {
            let extra: usize = delta
                .changed
                .keys()
                .filter(|k| !self.changed.contains_key(*k) && !self.hot.contains_key(*k))
                .map(|k| k.len() + 96)
                .sum();
            if self.bytes + extra > census::PATH_BYTES {
                return Err(invalid("warm census path capacity exceeded"));
            }
        }
        for (path, n) in delta.changed {
            self.add(path, n, threshold)?;
        }
        Ok(())
    }

    fn add(&mut self, path: Vec<u8>, n: u32, threshold: u32) -> Result<()> {
        use std::collections::btree_map::Entry;
        if let Some(changes) = self.hot.get_mut(&path) {
            *changes = changes.saturating_add(n);
            return Ok(());
        }
        // Counts can only increase in a proven continuation. On crossing the
        // threshold move the key, keeping just one charged copy per path.
        match self.changed.entry(path) {
            Entry::Occupied(mut entry) => {
                *entry.get_mut() = entry.get().saturating_add(n);
                if *entry.get() > threshold {
                    let (path, changes) = entry.remove_entry();
                    self.hot.insert(path, changes);
                }
            }
            Entry::Vacant(entry) => {
                self.bytes += entry.key().len() + 96;
                if self.bytes > census::PATH_BYTES {
                    return Err(invalid("warm census path capacity exceeded"));
                }
                if n > threshold {
                    self.hot.insert(entry.into_key(), n);
                } else {
                    entry.insert(n);
                }
            }
        }
        Ok(())
    }
}
#[derive(Default)]
struct Index {
    heads: Vec<Head>,
    head_bytes: usize,
    order: Option<TipOrder>,
    seen: Parents,
    counts: Counts,
    selection: Selection,
    reused: usize,
    edges: usize,
    partial: Option<Box<Census>>,
}

// A partial walk is private to the exact head list and base index. Never
// expose its unconfirmed counts or parent hints to target selection.
struct Census {
    delta: Index,
    need: BTreeSet<Id>,
    head: usize,
    pending: Vec<Id>,
}

// Alias suppression depends on both the exact head listing and where the
// pass started. Cache it with the evictable index, not the progress cursor.
struct TipOrder {
    first: usize,
    unique: Box<[bool]>,
}

// Only an ordering hint, never a source claim or evidence of readiness.
struct Position {
    branch: Vec<u8>,
    tip: Oid,
    boundary: Boundary,
}

#[derive(Default)]
struct Boundary {
    path: Vec<u8>,
    interrupted: bool,
}

#[derive(Default)]
struct Cursor {
    scope: Option<u64>,
    listing: Option<u64>,
    visited: usize,
    first: usize,
    head: Option<usize>,
    next: Option<Position>,
    stop: Boundary,
    resume: initial::Resume,
    attempted: usize,
    failures: usize,
}

impl Cursor {
    // At most one unfinished target and one wrap boundary.
    const BASE: usize = size_of::<Self>() + 128;
    const MAX_HINT: usize = Self::BASE + crate::protocol::MAX_REF + 2 * 4096;

    fn bind<'a>(
        &mut self,
        scope: Option<(&str, &str, u64)>,
        heads: impl Iterator<Item = (&'a [u8], Oid)>,
    ) {
        let mut hash = DefaultHasher::new();
        scope.hash(&mut hash);
        let scope = Some(hash.finish());
        let mut same = None;
        let mut successor = None;
        for (i, (branch, tip)) in heads.enumerate() {
            (branch, tip.0).hash(&mut hash);
            if let Some(next) = &self.next {
                if same.is_none() && tip == next.tip {
                    same = Some(i);
                }
                if successor.is_none() && branch >= next.branch.as_slice() {
                    successor = Some((i, branch == next.branch.as_slice()));
                }
            }
        }
        let listing = Some(hash.finish());
        if self.scope != scope || self.listing != listing {
            // Discard the unfinished calculation, even for an unchanged tip.
            // Prefer a live alias of that tip, otherwise seek by branch.
            let (first, keep_path) = if self.scope == scope {
                same.map(|i| (i, true)).or(successor).unwrap_or_default()
            } else {
                (0, false)
            };
            *self = Self {
                scope,
                listing,
                first,
                next: self.next.take().filter(|_| keep_path),
                // A moving peer branch invalidates the partial graph, but
                // replaying the same prefix must not consume every turn.
                visited: if self.scope == scope && self.visited != usize::MAX {
                    self.visited
                } else {
                    0
                },
                ..Self::default()
            };
        }
    }

    // A generation can change in the middle of a pass even with no peers
    // waiting. Keep only the ordering hint, never a partial computation,
    // successful count or permission from the aborted delivery.
    fn retry(self) -> Option<Self> {
        let visited = if self.visited == usize::MAX {
            0
        } else {
            self.visited
        };
        (self.next.is_some() || visited != 0).then_some(Self {
            scope: self.scope,
            visited,
            next: self.next,
            ..Self::default()
        })
    }

    // Use virtual head numbers so an unchanged listing can resume on either
    // side of the wrap. Split only the starting tip, visiting its prefix last.
    fn order<'a, F: Fn(usize) -> Oid>(
        &mut self,
        len: usize,
        cache: &'a mut Option<TipOrder>,
        tip: F,
    ) -> impl Iterator<Item = (usize, usize, bool)> + use<'a, F> {
        if self.head.is_none() {
            self.stop = self.next.take().map(|p| p.boundary).unwrap_or_default();
            self.head = Some(self.first);
        }
        let start = self.head.expect("started pass");
        let wrap = self.first + len;
        let end = wrap + usize::from(!self.stop.path.is_empty());
        let first = self.first;
        if cache.as_ref().is_some_and(|order| order.first != first) {
            *cache = None;
        }
        (start..end).filter_map(move |number| {
            let index = number % len;
            let prefix = number == wrap;
            if !prefix && len > 1 {
                let order = cache.get_or_insert_with(|| {
                    let mut seen = BTreeSet::new();
                    TipOrder {
                        first,
                        unique: (first..wrap).map(|n| seen.insert(tip(n % len))).collect(),
                    }
                });
                if !order.unique[number - first] {
                    return None;
                }
            }
            Some((number, index, prefix))
        })
    }

    fn remaining<'a>(
        &self,
        head: usize,
        prefix: bool,
        selected: &'a BTreeSet<Vec<u8>>,
    ) -> std::collections::btree_set::Range<'a, Vec<u8>> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        // Resume an interrupted calculation in place on an unchanged listing.
        // If it had to be discarded, retry it *after* the other targets, lest
        // one expensive file consume every turn while another branch moves.
        let boundary = self.stop.path.as_slice();
        let start = if Some(head) == self.head
            && let Some(next) = &self.next
        {
            Included(next.boundary.path.as_slice())
        } else if head != self.first {
            Unbounded
        } else if self.stop.interrupted {
            Excluded(boundary)
        } else {
            Included(boundary)
        };
        let end = if !prefix {
            Unbounded
        } else if self.stop.interrupted {
            Included(boundary)
        } else {
            Excluded(boundary)
        };
        selected.range::<[u8], _>((start, end))
    }

    fn resume_at(&mut self, head: usize, branch: &[u8], tip: Oid, path: &[u8], interrupted: bool) {
        self.head = Some(head);
        self.next = Some(Position {
            branch: branch.to_vec(),
            tip,
            boundary: Boundary {
                path: path.to_vec(),
                interrupted,
            },
        });
    }

    fn cost(&self) -> usize {
        Self::BASE
            + self.stop.path.capacity()
            + self
                .next
                .as_ref()
                .map_or(0, |p| p.branch.capacity() + p.boundary.path.capacity())
            + self.resume.cost()
    }
}

// Poll only at safe boundaries. Keep a lone worker running at full speed,
// but also bound a turn made up of many cheap cache hits or empty tips.
struct Turn {
    enabled: bool,
    remaining: usize,
    deadline: Instant,
}

impl Turn {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            remaining: 16,
            deadline: Instant::now() + Duration::from_secs(10),
        }
    }

    fn rotate(&mut self) -> Result<bool> {
        if !self.enabled {
            return Ok(false);
        }
        self.remaining -= 1;
        if self.remaining != 0 && Instant::now() < self.deadline {
            return Ok(false);
        }
        *self = Self::new(true);
        let deadline = Instant::now() + Duration::from_secs(5);
        Operation::until(Operation::current().map_or(deadline, |op| deadline.min(op.deadline())))
            .enter(warm::pending)
    }
}

// Counts are global across branches. Even an unchanged tip can gain a hot path
// when another branch moves. The threshold is fixed for the worker lifetime.
#[derive(Default)]
struct Selection {
    tips: BTreeMap<Oid, BTreeSet<Vec<u8>>>,
    bytes: usize,
    // Above the cross-sweep cache limit, keep just the current tip for
    // this pass. Its storage still competes for the shared retention cap.
    active: Option<(Oid, BTreeSet<Vec<u8>>, usize)>,
}

impl Selection {
    fn retain(&mut self, heads: &[Head]) {
        self.active = None;
        if self.tips.is_empty() {
            return;
        }
        let live: BTreeSet<_> = heads.iter().map(|h| h.tip).collect();
        self.tips.retain(|tip, paths| {
            if live.contains(tip) {
                return true;
            }
            self.bytes -= Self::cost(paths);
            false
        });
    }

    fn cost(paths: &BTreeSet<Vec<u8>>) -> usize {
        192 + paths.iter().map(|p| p.len() + 96).sum::<usize>()
    }

    fn paths(
        &mut self,
        tip: Oid,
        scan: impl FnOnce() -> Result<BTreeSet<Vec<u8>>>,
    ) -> Result<&BTreeSet<Vec<u8>>> {
        use std::collections::btree_map::Entry;
        if self.active.as_ref().is_some_and(|a| a.0 == tip) {
            return Ok(&self.active.as_ref().expect("active tip").1);
        }
        match self.tips.entry(tip) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let paths = scan()?;
                let bytes = Self::cost(&paths);
                if self.bytes + bytes > SELECTION_BYTES {
                    return Ok(&self.active.insert((tip, paths, bytes)).1);
                }
                self.bytes += bytes;
                Ok(entry.insert(paths))
            }
        }
    }
}

fn with_snapshot<T>(
    env: &Environment,
    head: &Head,
    seconds: u64,
    bytes: usize,
    f: impl FnOnce(&SnapshotSession<LazySnapshot>, &Control, &std::sync::Arc<Source>) -> Result<T>,
) -> Result<T> {
    let operation = Operation::new(seconds);
    let control = Control::new(operation.deadline());
    let budget = CapacityBudget::new(bytes);
    operation.enter(|| {
        let held = graph::acquire(Target::Head(head, &[]), &budget, &operation, Some(&control))?;
        let limits = env.resources.read_limits(&env.options);
        let provider = LazySnapshot::new_with_resource_profile(
            held.source.clone(),
            env.store.clone(),
            env.files.clone(),
            budget.clone(),
            limits,
            env.resources,
            &control,
        )?;
        let s = SnapshotSession::open(
            provider,
            &held.source.identity(),
            control.clone(),
            budget,
            limits,
        )?;
        let result = f(&s, &control, &held.source)?;
        held.source.check()?;
        Ok(result)
    })
}

struct Commit {
    tree: Id,
    parents: Vec<Id>,
}

// Fetch commit metadata ahead of the more expensive tree comparisons. The
// directory is only a split hint. Every restored row still requires a MAC.
fn window(
    s: &SnapshotSession<LazySnapshot>,
    start: Id,
    store: Option<&Store<'_>>,
    seen: impl Fn(&Id) -> bool,
    control: &Control,
) -> Result<(VecDeque<Commit>, bool)> {
    let mut commits = VecDeque::new();
    let mut ids = Vec::new();
    let mut current = start;
    for _ in 0..64 {
        control.check()?;
        let (tree, parents) = census::commit(s, current)?;
        let next = parents.first().copied();
        commits.push_back(Commit { tree, parents });
        let Some(parent) = next.filter(|id| !seen(id)) else {
            break;
        };
        if store.is_some() {
            ids.push(parent);
        }
        current = parent;
    }
    if let Some(store) = store
        && !ids.is_empty()
        && let Some(index) = store.boundary(&ids, control)?
    {
        commits.truncate(index + 1);
        return Ok((commits, true));
    }
    Ok((commits, false))
}

// Until every old tip has been encountered the retained graph may include
// unreachable history. Only a speculative combined overflow permits a recount.
fn census_room(
    base: usize,
    delta: usize,
    limit: usize,
    confirmed: bool,
    error: &str,
) -> Result<bool> {
    if base + delta <= limit {
        Ok(true)
    } else if !confirmed && delta <= limit {
        Ok(false)
    } else {
        Err(invalid(error))
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "The completed census moves straight into the caller; avoid boxing this transient result"
)]
enum Walk {
    Complete(Index),
    Recount,
    Suspended,
}

// Stop at already-counted commits. Retaining old counts is sound only when
// *every* old branch tip was encountered: their ancestry is then still reachable.
fn advance(
    env: &Environment,
    heads: &[Head],
    base: &mut Index,
    seconds: u64,
    bytes: usize,
    turn: &mut Turn,
    cursor: &mut Cursor,
) -> Result<Walk> {
    let Census {
        mut delta,
        mut need,
        head: first,
        mut pending,
    } = match base.partial.take().filter(|p| p.delta.heads == heads) {
        Some(partial) => *partial,
        None => Census {
            delta: Index::default(),
            need: base.heads.iter().map(|h| Id::from(h.tip.0)).collect(),
            head: 0,
            pending: Vec::new(),
        },
    };
    delta.heads = Vec::new();
    let max_commits = crate::capacity_limits::get().warm_commits;
    let mut diff = None;
    for (number, head) in heads.iter().enumerate().skip(first) {
        if pending.is_empty() {
            pending.push(Id::from(head.tip.0));
        }
        while let Some(&start) = pending.last() {
            if base.seen.contains_key(&start) || delta.seen.contains_key(&start) {
                pending.pop();
                need.remove(&start);
                continue;
            }
            let fits = with_snapshot(env, head, seconds, bytes, |s, control, source| {
                let store = env
                    .derived
                    .as_ref()
                    .zip(env.writer.as_ref())
                    .map(|(cache, proof)| Store::new(cache, proof, source, &head.principal));
                let cached = match &store {
                    Some(store) => store.load(&start.as_slice().try_into()?, control)?,
                    None => None,
                };
                let mut fresh = Block::default();
                let mut ahead = VecDeque::new();
                let mut boundary = false;
                let limit = cached.as_ref().map_or(ROWS, Vec::len);
                let mut rows = cached.into_iter().flatten();
                for _ in 0..limit {
                    let Some(id) = pending.pop() else { break };
                    control.check()?;
                    if base.seen.contains_key(&id) {
                        need.remove(&id);
                        break;
                    }
                    if delta.seen.contains_key(&id) {
                        break;
                    }
                    if !census_room(
                        base.seen.len(),
                        delta.seen.len() + 1,
                        max_commits,
                        need.is_empty(),
                        "warm census commit capacity exceeded",
                    )? {
                        return Ok(false);
                    }
                    let (row, local) = if let Some(row) = rows.next() {
                        if id.as_slice() != row.id {
                            return Err(invalid("history index cursor mismatch"));
                        }
                        delta.reused += 1;
                        (row, false)
                    } else {
                        if ahead.is_empty() {
                            (ahead, boundary) = window(
                                s,
                                id,
                                store.as_ref(),
                                |p| base.seen.contains_key(p) || delta.seen.contains_key(p),
                                control,
                            )?;
                        }
                        let Commit { tree, parents } =
                            ahead.pop_front().expect("window includes start");
                        let old_tree = match ahead.front() {
                            Some(parent) => Some(parent.tree),
                            None => parents
                                .first()
                                .map(|p| census::commit(s, *p).map(|(t, _)| t))
                                .transpose()?,
                        };
                        let changes = census::changed(
                            s,
                            old_tree,
                            tree,
                            diff.get_or_insert_with(census::state),
                            control,
                        )?;
                        (
                            Row {
                                id: id.as_slice().try_into()?,
                                parents: parents
                                    .iter()
                                    .map(|p| p.as_slice().try_into())
                                    .collect::<std::result::Result<_, _>>()?,
                                files: changes.files,
                                other: changes.other,
                            },
                            true,
                        )
                    };
                    delta.seen.insert(
                        id,
                        match row.parents.as_slice() {
                            [] => Parent::Root,
                            [parent] => Parent::One(Id::from(*parent)),
                            _ => Parent::Merge,
                        },
                    );
                    delta.edges += row.parents.len();
                    if !census_room(
                        base.edges,
                        delta.edges,
                        MAX_EDGES,
                        need.is_empty(),
                        "warm census graph edge capacity exceeded",
                    )? {
                        return Ok(false);
                    }
                    // Visit first parents contiguously; never put two unrelated
                    // sides of a merge in the same authenticated chain.
                    pending.extend(row.parents.iter().rev().copied().map(Id::from));
                    let end = row.parents.is_empty() || (boundary && ahead.is_empty());
                    if local && let Some(store) = &store {
                        for path in &row.files {
                            control.check()?;
                            delta.counts.record_local(path)?;
                        }
                        if let Some(full) = fresh.push(row) {
                            store.save(full, control)?;
                        }
                    } else {
                        for path in row.files {
                            control.check()?;
                            delta.counts.add(path, 1, u32::MAX)?;
                        }
                    }
                    if end {
                        break;
                    }
                }
                if let Some(store) = store {
                    store.save(fresh, control)?;
                }
                Ok(true)
            })?;
            if !fits {
                return Ok(Walk::Recount);
            }
            // Index eviction can force a replay. Do not spend the next
            // turn merely reconstructing the previous high-water mark.
            let visited = base.seen.len() + delta.seen.len();
            if visited > cursor.visited && turn.rotate()? {
                cursor.visited = visited;
                base.partial = Some(Box::new(Census {
                    delta,
                    need,
                    head: number,
                    pending,
                }));
                return Ok(Walk::Suspended);
            }
        }
    }
    Ok(if need.is_empty() {
        Walk::Complete(delta)
    } else {
        Walk::Recount
    })
}

struct Visit<'a> {
    repo: &'a str,
    claim: Option<&'a warm::Claim>,
    turn: Turn,
    cursor: Cursor,
}

fn pass(
    env: &Environment,
    visit: &mut Visit<'_>,
    index: &mut Index,
    threshold: u32,
    limits: initial::Limits,
    seconds: u64,
) -> Result<initial::Completion> {
    let claim = visit.claim;
    let list = || {
        Operation::new(5).enter(|| match claim {
            Some(c) => c.heads(),
            None => warm::heads(visit.repo),
        })
    };
    let heads = list()?;
    let changed = heads != index.heads;
    let turn = &mut visit.turn;
    let cursor = &mut visit.cursor;
    if limits.adaptive {
        cursor.bind(
            heads
                .first()
                .map(|h| (h.repo.as_str(), h.principal.as_str(), h.epoch)),
            heads.iter().map(|h| (h.branch.as_slice(), h.tip)),
        );
    }
    let census_bytes = if limits.adaptive {
        limits.bytes
    } else {
        env.resources.job_bytes()
    };
    let mut scanned = 0;
    let mut restored = 0;
    if let Some(duration) = limits.graph
        && let Some(head) = heads.first()
    {
        let Some(claim) = claim else {
            return Err(invalid("graph warm requires an exact repository binding"));
        };
        if !Operation::new(5).enter(warm::single_repository)? {
            return Err(invalid("graph warm requires an exact repository binding"));
        }
        if changed {
            graph::preload(env, head, claim, limits, duration)?;
        }
    }
    if changed {
        if !index.heads.is_empty()
            && !heads
                .first()
                .zip(index.heads.first())
                .is_some_and(|(a, b)| {
                    (&a.repo, &a.principal, a.epoch) == (&b.repo, &b.principal, b.epoch)
                })
        {
            *index = Index::default();
        }
        let delta = loop {
            match advance(env, &heads, index, seconds, census_bytes, turn, cursor)? {
                Walk::Complete(delta) => break delta,
                Walk::Recount => {
                    // Ref deletion, reset or a non-provable fast-forward:
                    // never retain contributions from unreachable history.
                    *index = Index::default();
                }
                Walk::Suspended => {
                    let delta = &mut index.partial.as_mut().expect("paused census").delta;
                    // Resumption required the exact same listing.
                    if delta.head_bytes == 0 {
                        delta.head_bytes = Index::listing_cost(&heads);
                    }
                    delta.heads = heads;
                    return Ok(initial::Completion::Suspended);
                }
            }
        };
        if list()? != heads {
            return Err(invalid("repository heads changed during census"));
        }
        let previous = index.counts.hot.len();
        index.counts.merge(delta.counts, threshold)?;
        index.order = None;
        index.head_bytes = Index::listing_cost(&heads);
        if previous == index.counts.hot.len() {
            index.selection.retain(&heads);
        } else {
            // A new candidate can exist even on tips that did not move.
            index.selection = Selection::default();
        }
        scanned = delta.seen.len();
        restored = delta.reused;
        index.edges += delta.edges;
        index.seen.extend(delta.seen);
    }
    // Even stable tips need the new scheduling token on every delivery.
    index.heads = heads;
    index.partial = None;
    cursor.visited = usize::MAX;
    let mut tip_scans = 0;
    let mut tip_trees = 0;
    let mut order = cursor
        .order(index.heads.len(), &mut index.order, |i| index.heads[i].tip)
        .peekable();
    while !index.counts.hot.is_empty()
        && let Some((number, i, prefix)) = order.next()
    {
        let head = &index.heads[i];
        let selected = index.selection.paths(head.tip, || {
            tip_scans += 1;
            with_snapshot(env, head, seconds, census_bytes, |s, control, _| {
                let (tree, _) = census::commit(s, Id::from(head.tip.0))?;
                census::select(s, tree, &index.counts.hot, control, &mut tip_trees)
            })
        });
        if let Some(duration) = limits.graph {
            // Only a dedicated, single-repository queue owner can acquire
            // graph lanes. A selection does not confer any source authority.
            let selected = selected?;
            let paths = cursor.remaining(number, prefix, selected);
            let progress = graph::warm(
                env,
                head,
                claim.expect("dedicated graph claim"),
                paths,
                // On an interrupted pass preserve the wrap boundary and retry
                // the discarded path last, even if it is the heaviest one.
                cursor.stop.path.is_empty().then_some(&index.counts.hot),
                limits,
                duration,
            )?;
            if let Some(path) = progress.interrupted {
                cursor.resume_at(number, &head.branch, head.tip, path, true);
                return Err(invalid("graph warm lost queue ownership"));
            }
            cursor.attempted += progress.finished;
            cursor.failures += progress.failed;
        } else if let Ok(selected) = selected {
            // A selection is not evidence that a body is ready or still authorized.
            let mut paths = cursor.remaining(number, prefix, selected).peekable();
            while let Some(path) = paths.next() {
                match initial::run_head(
                    env,
                    head,
                    path,
                    limits,
                    &index.seen,
                    &mut cursor.resume,
                    || turn.rotate(),
                ) {
                    Ok(initial::Completion::Ready) => {}
                    Ok(initial::Completion::Suspended) => {
                        cursor.resume_at(number, &head.branch, head.tip, path, true);
                        return Ok(initial::Completion::Suspended);
                    }
                    Err(error) => {
                        if crate::metrics::timing_details_enabled() {
                            eprintln!("warm_target_failed: {error}");
                        }
                        // Isolate failures, but do not forget the retry when
                        // this pass spans several scheduling claims.
                        if let Some(claim) = claim
                            && let Err(error) = Operation::new(5).enter(|| claim.renew())
                        {
                            cursor.resume_at(number, &head.branch, head.tip, path, true);
                            return Err(error);
                        }
                        cursor.resume = initial::Resume::default();
                        cursor.failures += 1;
                    }
                }
                cursor.attempted += 1;
                if let Some(next) = paths.peek()
                    && turn.rotate()?
                {
                    cursor.resume_at(number, &head.branch, head.tip, next, false);
                    return Ok(initial::Completion::Suspended);
                }
            }
        } else {
            if let Some(claim) = claim
                && let Err(error) = Operation::new(5).enter(|| claim.renew())
            {
                let next = &index.heads[order.peek().map_or(cursor.first, |t| t.1)];
                cursor.resume_at(0, &next.branch, next.tip, &[], false);
                return Err(error);
            }
            cursor.resume = initial::Resume::default();
            cursor.failures += 1;
        }
        index.selection.active = None;
        if let Some(&(number, i, _)) = order.peek()
            && turn.rotate()?
        {
            let next = &index.heads[i];
            cursor.resume_at(number, &next.branch, next.tip, &[], false);
            return Ok(initial::Completion::Suspended);
        }
    }
    if limits.graph.is_some() && list()? != index.heads {
        return Err(invalid("repository heads changed during graph warm"));
    }
    eprintln!(
        "repository_warm index_hits={restored} tip_scans={tip_scans} commits={} heads={} selected={} failures={} census_new={scanned} candidates={} tip_trees={tip_trees}",
        index.seen.len(),
        index.heads.len(),
        cursor.attempted,
        cursor.failures,
        index.counts.hot.len(),
    );
    if cursor.failures != 0 {
        return Err(invalid("repository warm targets will be retried"));
    }
    Ok(initial::Completion::Ready)
}

impl Index {
    fn listing_cost(heads: &[Head]) -> usize {
        heads.iter().map(|h| h.branch.len() + 384).sum()
    }

    fn cost(&self) -> usize {
        512 + self.seen.cost()
            + self.counts.bytes
            + self.selection.bytes
            + self.selection.active.as_ref().map_or(0, |a| a.2)
            + self.partial.as_ref().map_or(0, |p| {
                p.delta.cost() + p.need.len() * 128 + p.pending.capacity() * size_of::<Id>()
            })
            + self.head_bytes
            + self.order.as_ref().map_or(0, |o| o.unique.len())
    }
}

/// One active repository at a time. Only retain bounded RAM across sweeps;
/// eviction affects reuse, never which repositories or files get processed.
fn sweep(
    env: &Environment,
    indexes: &mut BTreeMap<String, Index>,
    threshold: u32,
    limits: initial::Limits,
    seconds: u64,
) -> Result<()> {
    let mut next = BTreeMap::new();
    let mut cursor = None;
    let mut bytes = 0;
    loop {
        let page = Operation::new(5).enter(|| warm::repositories(cursor.as_deref()))?;
        if page.is_empty() {
            break;
        }
        cursor = page.last().cloned();
        for repo in page {
            let mut index = indexes.remove(&repo).unwrap_or_default();
            if let Err(error) = pass(
                env,
                &mut Visit {
                    repo: &repo,
                    claim: None,
                    turn: Turn::new(false),
                    cursor: Cursor::default(),
                },
                &mut index,
                threshold,
                limits,
                seconds,
            ) {
                eprintln!("repository warm pass incomplete: {error}");
            }
            let cost = index.cost();
            if !index.heads.is_empty() && bytes + cost <= RETAINED_BYTES {
                bytes += cost;
                next.insert(repo, index);
            }
        }
    }
    if cursor.is_none() {
        eprintln!(
            "repository_warm index_hits=0 tip_scans=0 commits=0 heads=0 selected=0 failures=0 census_new=0 candidates=0 tip_trees=0"
        );
    }
    *indexes = next;
    Ok(())
}

// Cursors have priority over the two independently replayable optimizations:
// admitted lineage prefixes and census indexes. All share the original cap.
#[derive(Default)]
struct Retained {
    indexes: BTreeMap<String, Index>,
    cursors: BTreeMap<String, Cursor>,
    cursor_bytes: usize,
    index_bytes: usize,
}

impl Retained {
    fn take(&mut self, repo: &str) -> (Index, Cursor, Turn) {
        let index = self
            .indexes
            .remove(repo)
            .inspect(|i| self.index_bytes -= i.cost());
        let cursor = self
            .cursors
            .remove(repo)
            .inspect(|c| self.cursor_bytes -= c.cost());
        // Reserve room for both scheduling boundaries. In the extreme
        // case where only scheduling hints fill the cap, finish this pass
        // rather than repeatedly dropping its cursor and warming path one.
        let limit = RETAINED_BYTES - Cursor::MAX_HINT;
        if self.cursor_bytes > limit {
            for other in self.cursors.values_mut() {
                self.cursor_bytes -= other.resume.evict();
                if self.cursor_bytes <= limit {
                    break;
                }
            }
        }
        let room = self.cursor_bytes <= limit;
        (
            index.unwrap_or_default(),
            cursor.unwrap_or_default(),
            Turn::new(room),
        )
    }

    fn put(&mut self, repo: String, mut index: Index, paused: Option<Cursor>) {
        if paused.as_ref().is_none_or(|c| c.head.is_none()) {
            index.selection.active = None;
        }
        if let Some(mut cursor) = paused {
            if self.cursor_bytes + cursor.cost() > RETAINED_BYTES {
                cursor.resume.evict();
            }
            self.cursor_bytes += cursor.cost();
            self.cursors.insert(repo.clone(), cursor);
        }
        let mut cost = index.cost();
        if self.cursor_bytes + cost > RETAINED_BYTES
            && let Some((_, _, bytes)) = index.selection.active.take()
        {
            // Prefer a tip rescan to replaying the entire census.
            cost -= bytes;
        }
        let retain = (!index.heads.is_empty() || index.partial.is_some())
            && self.cursor_bytes + cost <= RETAINED_BYTES;
        if retain {
            self.index_bytes += cost;
            self.indexes.insert(repo, index);
        }
        if self.index_bytes + self.cursor_bytes > RETAINED_BYTES {
            // A tip can be resolved again without replaying its history.
            // Consider all active selections, not just this turn's tip.
            for index in self.indexes.values_mut() {
                if let Some((_, _, bytes)) = index.selection.active.take() {
                    self.index_bytes -= bytes;
                    if self.index_bytes + self.cursor_bytes <= RETAINED_BYTES {
                        return;
                    }
                }
            }
            // Evict cross-sweep caches before interrupting an active walk.
            // If even the paused walks cannot coexist, use stable victim
            // order rather than evicting each other's frontier every turn.
            let idle = self
                .indexes
                .extract_if(.., |repo, _| !self.cursors.contains_key(repo));
            for (_, evicted) in idle {
                self.index_bytes -= evicted.cost();
                if self.index_bytes + self.cursor_bytes <= RETAINED_BYTES {
                    return;
                }
            }
            while self.index_bytes + self.cursor_bytes > RETAINED_BYTES {
                let (_, evicted) = self.indexes.pop_first().expect("charged retained index");
                self.index_bytes -= evicted.cost();
            }
        }
    }
}

fn dispatch(
    env: &Environment,
    retained: &mut Retained,
    threshold: u32,
    limits: initial::Limits,
    seconds: u64,
    interval: u64,
) -> Result<bool> {
    let Some(claim) = Operation::new(5).enter(warm::Claim::next)? else {
        return Ok(false);
    };
    let (mut index, cursor, turn) = retained.take(&claim.repo);
    let mut visit = Visit {
        repo: &claim.repo,
        claim: Some(&claim),
        cursor,
        turn: if limits.graph.is_some() {
            Turn::new(false)
        } else {
            turn
        },
    };
    let pass = pass(env, &mut visit, &mut index, threshold, limits, seconds);
    let delay = match &pass {
        Ok(initial::Completion::Ready) => interval,
        Ok(initial::Completion::Suspended) => 1,
        Err(_) => interval.min(5),
    };
    let acknowledged = Operation::new(5).enter(|| claim.finish(delay));
    let cursor = match &pass {
        Ok(initial::Completion::Suspended) => {
            eprintln!("repository warm turn suspended; continuing on next claim");
            Some(visit.cursor)
        }
        Ok(initial::Completion::Ready) => None,
        Err(_) => visit.cursor.retry(),
    };
    // A replacement may already own the claim. Even then keep the ordering
    // hint, never a successful count or an expired source authorization.
    let cursor = if acknowledged.is_err() {
        cursor.and_then(Cursor::retry)
    } else {
        cursor
    };
    retained.put(claim.repo, index, cursor);
    acknowledged?;
    pass.map(|_| true)
}

pub(super) fn run(
    env: &Environment,
    limits: initial::Limits,
    seconds: u64,
    interval: u64,
) -> Result<()> {
    let threshold = setting(
        "GIT_RS_WARM_MIN_COMMITS",
        1000,
        crate::capacity_limits::get().warm_commits as u64,
    )? as u32;
    let mut retained = Retained::default();
    // This deployment owns an inline PostgreSQL namespace. Reuse the normal
    // leased, grace-period-aware GC. Never use the source S3 key for cleanup.
    let maintenance = env
        .derived
        .as_ref()
        .filter(|_| std::env::var_os("GIT_RS_CACHE_S3_ENDPOINT").is_none())
        .map(CacheMaintenance::new);
    let mut next_maintenance = Instant::now();
    loop {
        if Instant::now() >= next_maintenance
            && let Some(maintenance) = &maintenance
            && let Err(error) = Operation::new(10).enter(|| -> Result<()> {
                if let Some(lease) = maintenance.claim()? {
                    maintenance.expire_batch(&lease)?;
                    maintenance.retire_payloads(&lease)?;
                    maintenance.delete_retired(&lease)?;
                }
                Ok(())
            })
        {
            eprintln!("repository warm cache reclamation incomplete: {error}");
        }
        if Instant::now() >= next_maintenance {
            next_maintenance = Instant::now() + Duration::from_secs(interval);
        }
        if limits.adaptive {
            match dispatch(env, &mut retained, threshold, limits, seconds, interval) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => eprintln!("repository warm dispatch incomplete: {error}"),
            }
            thread::sleep(Duration::from_secs(1));
            continue;
        }
        if let Err(error) = sweep(env, &mut retained.indexes, threshold, limits, seconds) {
            eprintln!("repository warm pass incomplete: {error}");
        }
        thread::sleep(Duration::from_secs(interval));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recount_only_when_unproven_old_history_causes_overflow() -> Result<()> {
        // Two disjoint four-edge branches each fit; their union would not.
        assert!(!census_room(4, 4, 7, false, "edges")?);
        assert!(census_room(0, 4, 7, true, "edges")?);
        assert!(census_room(4, 3, 7, true, "edges")?);
        assert!(census_room(4, 4, 7, true, "edges").is_err());
        assert!(census_room(4, 8, 7, false, "edges").is_err());
        assert!(census_room(0, 8, 7, true, "edges").is_err());
        Ok(())
    }

    #[test]
    fn census_promotes_once_and_rejects_overflow_before_mutating_counts() -> Result<()> {
        let mut counts = Counts::default();
        let mut delta = Counts::default();
        for path in [b"a", b"a", b"b"] {
            delta.record_local(path)?;
        }
        counts.merge(delta, 1)?;
        assert_eq!(counts.hot[b"a".as_slice()], 2);
        assert_eq!(counts.changed[b"b".as_slice()], 1);
        assert_eq!(counts.bytes, 2 * 97);

        // Model a full index: repeated keys still fit but one new key
        // must reject the entire delta, including earlier promotions.
        counts.bytes = census::PATH_BYTES;
        let mut delta = Counts::default();
        delta.record_local(b"b")?;
        delta.record_local(b"c")?;
        assert!(counts.merge(delta, 1).is_err());
        assert_eq!(counts.changed[b"b".as_slice()], 1);
        let mut delta = Counts::default();
        delta.record_local(b"a")?;
        delta.record_local(b"b")?;
        counts.merge(delta, 1)?;
        assert_eq!(counts.hot[b"a".as_slice()], 3);
        assert_eq!(counts.hot[b"b".as_slice()], 2);
        assert!(counts.changed.is_empty());
        assert_eq!(counts.bytes, census::PATH_BYTES);
        Ok(())
    }

    #[test]
    fn graph_starts_long_histories_first_without_losing_paths_or_ordinals() -> Result<()> {
        let mut counts = Counts::default();
        for (path, changes) in [(b'a', 3), (b'b', 6), (b'c', 6), (b'd', 2), (0xff, 3)] {
            counts.add(vec![path], changes, 2)?;
        }
        // Incremental censuses can promote a cold path and reorder a hot one.
        counts.add(vec![b'd'], 2, 2)?;
        counts.add(vec![0xff], 50, 2)?;
        let paths = counts.hot.keys().cloned().collect::<BTreeSet<_>>();
        let order = |lanes, priorities| {
            graph::schedule(paths.range::<[u8], _>(..), priorities, lanes)
                .map(|(i, path)| (i, path[0]))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            order(2, Some(&counts.hot)),
            [(4, 0xff), (1, b'b'), (0, b'a'), (2, b'c'), (3, b'd')]
        );
        let original = [(0, b'a'), (1, b'b'), (2, b'c'), (3, b'd'), (4, 0xff)];
        assert_eq!(order(2, None), original);
        assert_eq!(order(1, Some(&counts.hot)), original);
        assert_eq!(order(5, Some(&counts.hot)), original);
        Ok(())
    }

    #[test]
    fn moving_peer_branch_does_not_repeat_the_same_hot_paths() {
        let mut cursor = Cursor::default();
        let quota = Turn::new(true).remaining;
        let paths: BTreeSet<_> = (0..=2 * quota).map(|i| i.to_be_bytes().to_vec()).collect();
        let mut expected = paths.iter();
        for generation in [2, 3, 4] {
            let heads = [
                (b"a".as_slice(), Oid([1; 20])),
                (b"b".as_slice(), Oid([generation; 20])),
            ];
            cursor.bind(Some(("repo", "reader", 1)), heads.iter().copied());
            let mut cache = None;
            let mut order = cursor.order(heads.len(), &mut cache, |i| heads[i].1);
            let (number, i, prefix) = order.next().unwrap();
            let (branch, tip) = heads[i];
            assert_eq!(tip, heads[0].1);
            let mut pending = cursor.remaining(number, prefix, &paths);
            for path in pending.by_ref().take(quota) {
                assert_eq!(Some(path), expected.next());
            }
            if let Some(next) = pending.next() {
                cursor.resume_at(number, branch, tip, next, false);
            }
        }
        assert_eq!(expected.next(), None);
    }

    #[test]
    fn renewed_generation_replays_past_the_previous_census_turn_for_the_same_scope_only() {
        let mut cursor = Cursor::default();
        for generation in 1..=3 {
            let heads = [
                (b"a".as_slice(), Oid([1; 20])),
                (b"b".as_slice(), Oid([generation; 20])),
            ];
            let epoch = u64::from(generation == 3);
            cursor.bind(Some(("repo", "reader", epoch)), heads.into_iter());
            assert_eq!(cursor.visited, if generation == 2 { 4096 } else { 0 });
            cursor.visited = 4096;
        }
    }

    #[test]
    fn aborted_delivery_rotates_even_without_a_pending_peer() {
        let mut cursor = Cursor::default();
        let scope = Some(("repo", "user", 1));
        let stable = Oid([1; 20]);
        let heads = [(b"a".as_slice(), stable)];
        cursor.bind(scope, heads.into_iter());
        cursor.visited = usize::MAX;
        cursor.resume_at(0, b"a", stable, b"busy", true);
        let mut next = cursor.retry().unwrap();
        next.bind(scope, heads.into_iter());
        let paths = BTreeSet::from([b"busy".to_vec(), b"other".to_vec()]);
        let mut attempted = Vec::new();
        for (number, _, prefix) in next.order(1, &mut None, |_| stable) {
            attempted.extend(next.remaining(number, prefix, &paths).map(Vec::as_slice));
        }
        assert_eq!(attempted, [b"other".as_slice(), b"busy"]);
        assert_eq!(next.visited, 0);
    }

    #[test]
    fn resumed_order_skips_earlier_aliases_but_a_new_start_can_choose_them() {
        let tips = [1, 2, 1, 3, 2].map(|n| Oid([n; 20]));
        let mut cache = None;
        let mut cursor = Cursor::default();
        let order = |cursor: &mut Cursor, cache: &mut Option<TipOrder>| {
            cursor
                .order(tips.len(), cache, |i| tips[i])
                .map(|(_, i, _)| i)
                .collect::<Vec<_>>()
        };
        assert_eq!(order(&mut cursor, &mut cache), [0, 1, 3]);
        cursor.resume_at(1, b"b", tips[1], b"unfinished", true);
        assert_eq!(order(&mut cursor, &mut cache), [1, 3]);
        let mut rotated = Cursor {
            first: 2,
            ..Cursor::default()
        };
        assert_eq!(order(&mut rotated, &mut cache), [2, 3, 4]);
    }

    #[test]
    fn rotated_pass_covers_new_paths_and_branches_once_across_aliases() {
        let mut cursor = Cursor::default();
        let scope = Some(("repo", "reader", 1));
        let stable = Oid([1; 20]);
        let added = Oid([2; 20]);
        cursor.bind(scope, [(b"b".as_slice(), stable)].into_iter());
        cursor.resume_at(0, b"b", stable, b"m", false);
        // The old branch disappeared but the tip still has two live aliases.
        let heads = [
            (b"a".as_slice(), added),
            (b"c".as_slice(), stable),
            (b"d".as_slice(), stable),
        ];
        let paths = BTreeSet::from([b"a".to_vec(), b"b".to_vec(), b"m".to_vec(), b"z".to_vec()]);
        cursor.bind(scope, heads.iter().copied());
        let mut attempted = Vec::new();
        let mut cache = None;
        'turn: for (number, i, prefix) in cursor.order(heads.len(), &mut cache, |i| heads[i].1) {
            let (branch, tip) = heads[i];
            for path in cursor.remaining(number, prefix, &paths) {
                if prefix && path.as_slice() == b"b" {
                    cursor.resume_at(number, branch, tip, path, true);
                    break 'turn;
                }
                attempted.push((tip, path[0]));
            }
        }
        cursor.bind(scope, heads.iter().copied());
        for (number, i, prefix) in cursor.order(heads.len(), &mut cache, |i| heads[i].1) {
            for path in cursor.remaining(number, prefix, &paths) {
                attempted.push((heads[i].1, path[0]));
            }
        }
        assert_eq!(
            attempted,
            [
                (stable, b'm'),
                (stable, b'z'),
                (added, b'a'),
                (added, b'b'),
                (added, b'm'),
                (added, b'z'),
                (stable, b'a'),
                (stable, b'b'),
            ]
        );
    }

    #[test]
    fn discarded_calculation_gets_retried_after_other_targets() {
        let mut cursor = Cursor::default();
        let scope = Some(("repo", "reader", 1));
        let stable = Oid([1; 20]);
        cursor.bind(scope, [(b"a".as_slice(), stable)].into_iter());
        cursor.resume_at(0, b"a", stable, b"b", true);
        let heads = [(b"a".as_slice(), stable), (b"c".as_slice(), Oid([2; 20]))];
        let paths = BTreeSet::from([b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        cursor.bind(scope, heads.iter().copied());
        let mut attempted = Vec::new();
        for (number, i, prefix) in cursor.order(heads.len(), &mut None, |i| heads[i].1) {
            for path in cursor.remaining(number, prefix, &paths) {
                attempted.push((i, path[0]));
            }
        }
        assert_eq!(
            attempted,
            [
                (0, b'c'),
                (1, b'a'),
                (1, b'b'),
                (1, b'c'),
                (0, b'a'),
                (0, b'b')
            ]
        );
    }

    #[test]
    fn removed_tip_starts_at_successor_without_skipping_its_earlier_paths() {
        let mut cursor = Cursor::default();
        let scope = Some(("repo", "reader", 1));
        let deleted = Oid([1; 20]);
        cursor.bind(scope, [(b"b".as_slice(), deleted)].into_iter());
        cursor.resume_at(0, b"b", deleted, b"z", false);
        let heads = [
            (b"a".as_slice(), Oid([2; 20])),
            (b"c".as_slice(), Oid([3; 20])),
        ];
        let paths = BTreeSet::from([b"a".to_vec()]);
        cursor.bind(scope, heads.iter().copied());
        let mut attempted = Vec::new();
        for (number, i, prefix) in cursor.order(heads.len(), &mut None, |i| heads[i].1) {
            for path in cursor.remaining(number, prefix, &paths) {
                attempted.push((heads[i].1, path[0]));
            }
        }
        assert_eq!(attempted, [(heads[1].1, b'a'), (heads[0].1, b'a')]);
    }

    #[test]
    fn rotating_walks_keep_exact_parent_hints_without_revisiting_rows() {
        let id = |n: u32| {
            let mut raw = [0; 20];
            raw[..4].copy_from_slice(&n.wrapping_mul(2654435761).to_be_bytes());
            Id::from(raw)
        };
        let mut retained = Retained::default();
        let mut visits = 0;
        // Leave each repository 64 KiB for 1024 commits and its cursor.
        // The old per-row weight would evict a peer in the third round.
        for round in 1..=4 {
            for repo in ["left", "right"] {
                let (mut index, cursor, turn) = retained.take(repo);
                assert!(turn.enabled);
                let walk = index.partial.get_or_insert_with(|| {
                    Box::new(Census {
                        delta: Index {
                            counts: Counts {
                                bytes: RETAINED_BYTES / 2 - (64 << 10),
                                ..Counts::default()
                            },
                            ..Index::default()
                        },
                        need: BTreeSet::new(),
                        pending: Vec::new(),
                        head: 0,
                    })
                });
                let seen = &mut walk.delta.seen;
                for n in seen.len() as u32..round * 256 {
                    visits += 1;
                    seen.insert(id(n), Parent::One(id(n + 1)));
                }
                retained.put(repo.into(), index, Some(cursor));
                assert!(retained.cursor_bytes + retained.index_bytes <= RETAINED_BYTES);
            }
        }
        assert_eq!(visits, 2048);
        for repo in ["left", "right"] {
            let (index, _, _) = retained.take(repo);
            let mut seen = index.partial.unwrap().delta.seen;
            let mut delta = Parents::default();
            delta.insert(id(1024), Parent::Merge);
            delta.insert(id(1025), Parent::Root);
            seen.extend(delta);
            for n in 0..1024 {
                assert!(matches!(seen.get(&id(n)), Some(Parent::One(p)) if *p == id(n + 1)));
            }
            assert!(matches!(seen.get(&id(1024)), Some(Parent::Merge)));
            assert!(matches!(seen.get(&id(1025)), Some(Parent::Root)));
            assert!(!seen.contains_key(&id(1026)));
        }
        assert_eq!((retained.index_bytes, retained.cursor_bytes), (0, 0));
    }

    #[test]
    fn competing_wide_tips_discard_selections_before_either_census() {
        let mut retained = Retained::default();
        for repo in ["left", "right"] {
            let mut index = Index::default();
            // Model the retained weights without allocating hundreds of MiB.
            index.counts.bytes = 220 << 20;
            index.selection.active = Some((Oid([1; 20]), BTreeSet::new(), 60 << 20));
            index.partial = Some(Box::new(Census {
                delta: Index::default(),
                head: 0,
                pending: Vec::new(),
                need: BTreeSet::new(),
            }));
            let mut cursor = Cursor::default();
            cursor.resume_at(0, b"main", Oid([1; 20]), b"next", false);
            retained.put(repo.into(), index, Some(cursor));
        }
        assert!(retained.index_bytes + retained.cursor_bytes <= RETAINED_BYTES);
        let mut active = 0;
        for repo in ["left", "right"] {
            let (index, cursor, _) = retained.take(repo);
            assert_eq!(index.counts.bytes, 220 << 20);
            assert_eq!(cursor.next.unwrap().boundary.path, b"next");
            active += usize::from(index.selection.active.is_some());
        }
        assert_eq!(active, 1);
        assert_eq!((retained.index_bytes, retained.cursor_bytes), (0, 0));
    }

    #[test]
    fn target_cursor_survives_index_eviction_and_includes_unfinished_path() {
        let paths = BTreeSet::from([b"first".to_vec(), b"long".to_vec(), b"next".to_vec()]);
        let mut cursor = Cursor {
            failures: 1,
            visited: usize::MAX,
            ..Cursor::default()
        };
        cursor.resume_at(2, b"branch", Oid([1; 20]), b"long", true);
        let mut retained = Retained::default();
        // Exercise real accounting and eviction without allocating the graph.
        let large_walk = || Index {
            partial: Some(Box::new(Census {
                delta: Index {
                    counts: Counts {
                        bytes: RETAINED_BYTES / 2,
                        ..Counts::default()
                    },
                    ..Index::default()
                },
                need: BTreeSet::new(),
                head: 0,
                pending: Vec::new(),
            })),
            ..Index::default()
        };
        retained.put("long".into(), large_walk(), Some(cursor));
        retained.put("idle".into(), large_walk(), None);
        assert!(retained.indexes.contains_key("long"));
        assert!(!retained.indexes.contains_key("idle"));
        retained.put("peer".into(), large_walk(), Some(Cursor::default()));
        let (evicted, cursor, _) = retained.take("long");
        assert!(evicted.partial.is_none());
        assert_eq!(cursor.failures, 1);
        assert!(cursor.remaining(2, false, &paths).eq(paths.iter().skip(1)));
        assert!(cursor.remaining(3, false, &paths).eq(paths.iter()));
    }

    #[test]
    fn selection_reuses_complete_scans_only_and_never_truncates() -> Result<()> {
        let tip = Oid([1; 20]);
        let mut selection = Selection::default();
        let paths = BTreeSet::from([b"hot".to_vec(), b"nested/\xff".to_vec()]);
        assert!(
            selection
                .paths(tip, || Err(invalid("interrupted")))
                .is_err()
        );
        assert_eq!(*selection.paths(tip, || Ok(paths.clone()))?, paths);
        let rescan = || panic!("stable tip rescanned");
        assert_eq!(*selection.paths(tip, rescan)?, paths);
        let other = Oid([2; 20]);
        assert!(selection.paths(other, || Ok(BTreeSet::new()))?.is_empty());
        assert!(selection.paths(other, rescan)?.is_empty());
        let mut full = Selection {
            bytes: SELECTION_BYTES,
            ..Selection::default()
        };
        let mut cursor = Cursor::default();
        let mut visited = Vec::new();
        let mut scans = 0;
        for _ in 0..paths.len() {
            let selected = full.paths(tip, || {
                scans += 1;
                Ok(paths.clone())
            })?;
            let mut pending = cursor.remaining(0, false, selected);
            visited.push(pending.next().unwrap().clone());
            if let Some(next) = pending.next() {
                cursor.resume_at(0, b"main", tip, next, false);
            }
        }
        assert!(visited.iter().eq(paths.iter()));
        assert_eq!(scans, 1);
        assert!(full.tips.is_empty());
        Ok(())
    }
}
