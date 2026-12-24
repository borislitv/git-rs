//! Continuous branch-head reconciliation. Counts select work, never authorize
//! a cache read or publication. Every file reacquires its live SQL scope.
use super::{
    derive::{
        Environment,
        segments::{Parent, Parents},
    },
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
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    thread,
    time::{Duration, Instant},
};

#[path = "blame_path_census.rs"]
mod census;

const MAX_COMMITS: usize = 2_000_000;
const MAX_EDGES: usize = 8_000_000;
const SELECTION_BYTES: usize = 8 << 20;
const RETAINED_BYTES: usize = 512 << 20;
type Id = gix_hash::ObjectId;

#[derive(Default)]
struct Counts {
    changed: BTreeMap<Vec<u8>, u32>,
    hot: BTreeSet<Vec<u8>>,
    bytes: usize,
}
impl Counts {
    fn add(&mut self, path: Vec<u8>, n: u32, threshold: u32) -> Result<()> {
        use std::collections::btree_map::Entry;
        if self.hot.contains(&path) {
            return Ok(());
        }
        // Counts can only increase in a proven continuation. On crossing the
        // threshold move the key, keeping just one charged copy per path.
        match self.changed.entry(path) {
            Entry::Occupied(mut entry) => {
                *entry.get_mut() = entry.get().saturating_add(n);
                if *entry.get() > threshold {
                    self.hot.insert(entry.remove_entry().0);
                }
            }
            Entry::Vacant(entry) => {
                self.bytes += entry.key().len() + 96;
                if self.bytes > census::PATH_BYTES {
                    return Err(invalid("warm census path capacity exceeded"));
                }
                if n > threshold {
                    self.hot.insert(entry.into_key());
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
    seen: Parents,
    counts: Counts,
    selection: Selection,
    reused: usize,
    edges: usize,
}

// Counts are global across branches. Even an unchanged tip can gain a hot path
// when another branch moves. The threshold is fixed for the worker lifetime.
#[derive(Default)]
struct Selection {
    tips: BTreeMap<Oid, BTreeSet<Vec<u8>>>,
    bytes: usize,
}

impl Selection {
    fn retain(&mut self, heads: &[Head]) {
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
    ) -> Result<Cow<'_, BTreeSet<Vec<u8>>>> {
        use std::collections::btree_map::Entry;
        match self.tips.entry(tip) {
            Entry::Occupied(entry) => Ok(Cow::Borrowed(entry.into_mut())),
            Entry::Vacant(entry) => {
                let paths = scan()?;
                let bytes = Self::cost(&paths);
                if self.bytes + bytes > SELECTION_BYTES {
                    // This is an optimization, never a limit on eligible work.
                    return Ok(Cow::Owned(paths));
                }
                self.bytes += bytes;
                Ok(Cow::Borrowed(entry.insert(paths)))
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
        let held = Source::acquire_warm(Target::Head(head, &[]), operation.clone(), &budget)?
            .ok_or_else(|| invalid("warm census head busy or changed"))?;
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
        ids.push(parent);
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

// Stop at already-counted commits. Retaining old counts is sound only when
// *every* old branch tip was encountered: their ancestry is then still reachable.
fn advance(
    env: &Environment,
    heads: &[Head],
    base: &Index,
    seconds: u64,
    bytes: usize,
) -> Result<Option<Index>> {
    let mut need: BTreeSet<Id> = base.heads.iter().map(|h| Id::from(h.tip.0)).collect();
    let mut delta = Index::default();
    let mut diff = None;
    for head in heads {
        let mut pending = vec![Id::from(head.tip.0)];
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
                        MAX_COMMITS,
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
                            delta.counts.add(path.clone(), 1, u32::MAX)?;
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
                return Ok(None);
            }
        }
    }
    Ok(need.is_empty().then_some(delta))
}

fn pass(
    env: &Environment,
    repo: &str,
    claim: Option<&warm::Claim>,
    index: &mut Index,
    threshold: u32,
    limits: initial::Limits,
    seconds: u64,
) -> Result<()> {
    let list = || {
        Operation::new(5).enter(|| match claim {
            Some(c) => c.heads(),
            None => warm::heads(repo),
        })
    };
    let heads = list()?;
    let census_bytes = if limits.adaptive {
        limits.bytes
    } else {
        env.resources.job_bytes()
    };
    let mut scanned = 0;
    let mut restored = 0;
    if heads != index.heads {
        if !heads
            .first()
            .zip(index.heads.first())
            .is_some_and(|(a, b)| {
                (&a.repo, &a.principal, a.epoch) == (&b.repo, &b.principal, b.epoch)
            })
        {
            *index = Index::default();
        }
        let delta = if let Some(new) = advance(env, &heads, index, seconds, census_bytes)? {
            new
        } else {
            // Ref deletion, reset or a non-provable fast-forward: lose the cache
            // of counts, never retain contributions from unreachable history.
            *index = Index::default();
            advance(env, &heads, index, seconds, census_bytes)?
                .expect("empty index has no previous tips")
        };
        if list()? != heads {
            return Err(invalid("repository heads changed during census"));
        }
        // Fail before mutating the old index if the combined counts would not fit.
        let extra: usize = delta
            .counts
            .changed
            .keys()
            .filter(|k| !index.counts.changed.contains_key(*k) && !index.counts.hot.contains(*k))
            .map(|k| k.len() + 96)
            .sum();
        if index.counts.bytes + extra > census::PATH_BYTES {
            return Err(invalid("warm census path capacity exceeded"));
        }
        let previous = index.counts.hot.len();
        for (path, n) in delta.counts.changed {
            index.counts.add(path, n, threshold)?;
        }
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
    let mut attempted = 0usize;
    let mut failures = 0usize;
    let mut tips = BTreeSet::<Oid>::new();
    let mut tip_scans = 0;
    let mut tip_trees = 0;
    for head in &index.heads {
        if index.counts.hot.is_empty() || !tips.insert(head.tip) {
            continue;
        }
        let selected = index.selection.paths(head.tip, || {
            tip_scans += 1;
            with_snapshot(env, head, seconds, census_bytes, |s, control, _| {
                let (tree, _) = census::commit(s, Id::from(head.tip.0))?;
                census::select(s, tree, &index.counts.hot, control, &mut tip_trees)
            })
        });
        let Ok(selected) = selected else {
            failures += 1;
            continue;
        };
        // A selection is not evidence that a body is ready or still authorized.
        for path in selected.iter() {
            attempted += 1;
            if let Err(error) = initial::run(
                env,
                Target::Head(head, path),
                limits,
                Instant::now() + limits.total,
                Some(&index.seen),
            ) {
                if crate::metrics::timing_details_enabled() {
                    eprintln!("warm_target_failed: {error}");
                }
                failures += 1; // One unsuitable file must not starve the rest.
            }
        }
    }
    eprintln!(
        "repository_warm index_hits={restored} tip_scans={tip_scans} commits={} heads={} selected={} failures={} census_new={scanned} candidates={} tip_trees={tip_trees}",
        index.seen.len(),
        index.heads.len(),
        attempted,
        failures,
        index.counts.hot.len(),
    );
    if failures != 0 {
        return Err(invalid("repository warm targets will be retried"));
    }
    Ok(())
}

impl Index {
    fn cost(&self) -> usize {
        512 + self.seen.len() * 128
            + self.counts.bytes
            + self.selection.bytes
            + self
                .heads
                .iter()
                .map(|h| h.branch.len() + 384)
                .sum::<usize>()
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
            if let Err(error) = pass(env, &repo, None, &mut index, threshold, limits, seconds) {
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

fn dispatch(
    env: &Environment,
    indexes: &mut BTreeMap<String, Index>,
    threshold: u32,
    limits: initial::Limits,
    seconds: u64,
    interval: u64,
) -> Result<bool> {
    let Some(claim) = Operation::new(5).enter(warm::Claim::next)? else {
        return Ok(false);
    };
    let mut index = indexes.remove(&claim.repo).unwrap_or_default();
    let pass = pass(
        env,
        &claim.repo,
        Some(&claim),
        &mut index,
        threshold,
        limits,
        seconds,
    );
    let delay = if pass.is_ok() {
        interval
    } else {
        interval.min(5)
    };
    Operation::new(5).enter(|| claim.finish(delay))?;
    let cost = index.cost();
    if !index.heads.is_empty() && cost <= RETAINED_BYTES {
        let mut used = indexes.values().map(Index::cost).sum::<usize>();
        while used + cost > RETAINED_BYTES {
            let Some((_, evicted)) = indexes.pop_first() else {
                break;
            };
            used -= evicted.cost();
        }
        indexes.insert(claim.repo, index);
    }
    pass.map(|_| true)
}

pub(super) fn run(
    env: &Environment,
    limits: initial::Limits,
    seconds: u64,
    interval: u64,
) -> Result<()> {
    let threshold = setting("GIT_RS_WARM_MIN_COMMITS", 1000, MAX_COMMITS as u64)? as u32;
    let mut indexes = BTreeMap::new();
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
            match dispatch(env, &mut indexes, threshold, limits, seconds, interval) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => eprintln!("repository warm dispatch incomplete: {error}"),
            }
            thread::sleep(Duration::from_secs(1));
            continue;
        }
        if let Err(error) = sweep(env, &mut indexes, threshold, limits, seconds) {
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
        for _ in 0..2 {
            assert_eq!(*full.paths(tip, || Ok(paths.clone()))?, paths);
        }
        assert!(full.tips.is_empty());
        Ok(())
    }
}
