//! Physical pack compaction, including unreachable objects. Build on a committed
//! reader hold, release that hold, then drain readers with the existing barrier.

use super::{
    Outcome,
    queue::{self, Job},
};
use crate::{
    Result,
    blob::{Store, UploadPlan},
    cache::Cache,
    cpu_jobs::{CpuJob, CpuJobs},
    invalid,
    metadata::{self, Barrier, Pack, Snapshot, bytes, catalog_manifest, text},
    object_source::{RangeStore, Source},
    process,
};
use git_rs_core::{CapacityBudget, Control, ReadLimits, SnapshotSession};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub(super) struct Input {
    pub generation: u64,
    pub epoch: u64,
    pub manifest: String,
}

impl Input {
    fn snapshot(snapshot: &Snapshot) -> Result<Self> {
        Ok(Self {
            generation: snapshot.generation,
            epoch: snapshot.storage_epoch,
            manifest: catalog_manifest(&snapshot.packs)?,
        })
    }

    pub fn current(job: &Job) -> Result<Self> {
        job.check()?;
        let row = metadata::sql(&format!(
            "BEGIN; DO $job$ BEGIN PERFORM maintenance_assert_job({}); END $job$; SELECT generation,storage_epoch,encode(maintenance_catalog_manifest(id),'hex') FROM repositories WHERE id={}::uuid; COMMIT;",
            job.args(),
            text(&job.repo)
        ))?;
        let fields = row.trim_end_matches('\n').split('\t').collect::<Vec<_>>();
        let [generation, epoch, manifest] = fields.as_slice() else {
            return Err(invalid("invalid maintenance catalog framing"));
        };
        if manifest.len() != 64 || crate::protocol::unhex(manifest.as_bytes())?.len() != 32 {
            return Err(invalid("invalid maintenance catalog digest"));
        }
        job.check()?;
        Ok(Self {
            generation: generation.parse()?,
            epoch: epoch.parse()?,
            manifest: (*manifest).into(),
        })
    }

    pub fn args(&self) -> Result<String> {
        Ok(format!(
            "{},{},{}",
            self.generation,
            self.epoch,
            bytes(&crate::protocol::unhex(self.manifest.as_bytes())?)
        ))
    }

    /// Always WAL-producing and exact. It is safe after ownership expiry because
    /// it acknowledges a prior result without executing that operation again.
    pub fn confirm(&self, job: &Job, output: &str) -> Result<Option<(u64, u64)>> {
        process::Operation::new(5).enter(|| {
            let row = metadata::sql(&format!(
                "BEGIN; SET LOCAL synchronous_commit=on; SELECT * FROM maintenance_confirm({}::uuid,{}::uuid,{},{},{},{}); COMMIT;",
                text(&job.token), text(&job.id), job.generation, job.authority.fence,
                self.args()?, bytes(&crate::protocol::unhex(output.as_bytes())?)))?;
            result(&row)
        })
    }
}

fn result(row: &str) -> Result<Option<(u64, u64)>> {
    if row.trim().is_empty() {
        return Ok(None);
    }
    let fields = row.trim_end_matches('\n').split('\t').collect::<Vec<_>>();
    let [generation, epoch] = fields.as_slice() else {
        return Err(invalid("invalid maintenance result framing"));
    };
    Ok(Some((generation.parse()?, epoch.parse()?)))
}

struct Build {
    source: Arc<Source>,
    retained: BTreeSet<usize>,
    store: Store,
    cache: Arc<Cache>,
    plan: UploadPlan,
    input: Input,
}

struct Built {
    pack: Pack,
    output: String,
    plan: UploadPlan,
    input: Input,
    replaced: Vec<String>,
    full: bool,
    // Drop the provider and this LAST hold before waiting for exclusive access.
    source: Option<Arc<Source>>,
}

// Cold packs stop participating until enough peers accumulate. Never omit an
// unknown layout: an old REF delta may depend on any other catalog entry.
fn select(packs: &[Pack], pinned: &BTreeSet<usize>, full: &BTreeSet<&str>) -> Vec<usize> {
    let candidates: Vec<_> = (0..packs.len()).filter(|i| !pinned.contains(i)).collect();
    if candidates.len() < 2 {
        return Vec::new();
    }
    let mut total = 0u64;
    let mut index_total = 0u64;
    let mut largest = 0;
    let mut empty = None;
    let mut tiers: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
    for &i in &candidates {
        let pack = &packs[i];
        if !full.contains(pack.hash.as_str()) {
            // Legacy catalogs still require the original all-catalog builder
            // and its hard output and object limits. A full rewrite upgrades
            // layout evidence only if the resulting pack has no deltas.
            return candidates;
        }
        total = total.saturating_add(pack.pack_size);
        index_total = index_total.saturating_add(pack.idx_size);
        // The header and SHA-1 trailer alone occupy 32 bytes. Two disjoint
        // groups can both be entirely covered by the same retained pack. In
        // that case the writer emits the same empty pack twice. Include the
        // old one in the next swap so its native hash can be reused.
        if pack.pack_size == 32 {
            empty = Some(i);
            continue;
        }
        // Keep sub-4 KiB pushes together, then increase by the fan-in.
        // A wide first tier would rewrite its growing output on every batch.
        largest = largest.max(pack.pack_size);
        let tier = pack.pack_size.max(1).ilog2().saturating_sub(9) / 3;
        tiers.entry(tier).or_default().push(i);
    }
    if total <= 4 << 20 && largest <= total / 2 && index_total <= 24 << 20 && candidates.len() <= 32
    {
        return candidates;
    }
    for mut tier in tiers.into_values() {
        if tier.len() + usize::from(empty.is_some()) < 8 {
            continue;
        }
        tier.sort_unstable_by_key(|&i| (packs[i].pack_size, packs[i].idx_size, i));
        let mut bytes = (8 << 30) - empty.map_or(0, |i| packs[i].pack_size);
        let mut indexes = (24_u64 << 20).saturating_sub(empty.map_or(0, |i| packs[i].idx_size));
        let Some((first, start)) = first_pair(packs, &tier, bytes, indexes) else {
            continue;
        };
        let mut group: Vec<_> = empty.into_iter().collect();
        group.push(first);
        bytes -= packs[first].pack_size;
        indexes -= packs[first].idx_size;
        // Each normalized v2 index entry costs at least 28 bytes. Stay below
        // the million-object builder limit even with no duplicates.
        for &i in &tier[start..] {
            if packs[i].pack_size > bytes {
                break;
            }
            if packs[i].idx_size > indexes {
                continue;
            }
            bytes -= packs[i].pack_size;
            indexes -= packs[i].idx_size;
            group.push(i);
            if group.len() == 8 {
                break;
            }
        }
        return group;
    }
    Vec::new()
}

// Return the first pack's ordinal and the start of the remaining tier.
// In increasing pack size order keep only strictly cheaper indexes. A pack
// too large for this second input can never fit a later one, but an earlier,
// smaller pack may still fit. Each candidate is pushed and popped at most once.
fn first_pair(packs: &[Pack], tier: &[usize], bytes: u64, indexes: u64) -> Option<(usize, usize)> {
    let mut choices: Vec<usize> = Vec::new();
    for (pos, &i) in tier.iter().enumerate() {
        let next = &packs[i];
        while let Some(&j) = choices.last() {
            let first = &packs[j];
            if first.pack_size.saturating_add(next.pack_size) <= bytes {
                if first.idx_size.saturating_add(next.idx_size) <= indexes {
                    return Some((j, pos));
                }
                break;
            }
            choices.pop();
        }
        if choices
            .last()
            .is_none_or(|&j| next.idx_size < packs[j].idx_size)
        {
            choices.push(i);
        }
    }
    None
}

impl CpuJob for Build {
    type Output = Built;
    fn run(self, control: &Control, budget: &CapacityBudget) -> Result<Built> {
        let identity = self.source.identity();
        let limits = ReadLimits {
            max_graph_objects: 1_000_000,
            max_graph_edges: 10_000_000,
            ..ReadLimits::default()
        };
        let provider = RangeStore::open(
            self.source.clone(),
            self.store,
            self.cache,
            budget.clone(),
            limits,
            control,
        )?;
        let snapshot =
            SnapshotSession::open(provider, &identity, control.clone(), budget.clone(), limits)?;
        // Keep only verified independent physical representations in place.
        let objects = snapshot.catalog_objects_except(&self.retained)?;
        let (pack, full) = self.plan.write(&snapshot, &objects, control, budget)?;
        let replaced = self
            .source
            .snapshot
            .packs
            .iter()
            .enumerate()
            .filter(|(i, _)| !self.retained.contains(i))
            .map(|(_, p)| p.hash.clone())
            .collect();
        let output = catalog_manifest(
            self.retained
                .iter()
                .map(|&p| &self.source.snapshot.packs[p])
                .chain(std::iter::once(&pack)),
        )?;
        control.check()?;
        Ok(Built {
            pack,
            output,
            plan: self.plan,
            input: self.input,
            replaced,
            full,
            source: Some(self.source),
        })
    }
}

pub(super) fn run(
    job: Arc<Job>,
    cpu: &CpuJobs,
    store: &Store,
    cache: &Arc<Cache>,
    operation: Arc<process::Operation>,
) -> Result<Outcome> {
    job.check()?;
    store.require_unversioned()?;
    job.check()?;
    let expected: u64 = match std::str::from_utf8(&job.payload)
        .ok()
        .and_then(|value| value.parse().ok())
    {
        Some(value) => value,
        None => return Ok(Outcome::Dead("invalid_compaction_generation")),
    };
    let admitted = cpu
        .try_admit(operation.clone())?
        .ok_or_else(|| invalid("maintenance CPU admission busy"))?;
    let source = Source::maintenance(job.clone(), operation, admitted.budget())?;
    if source.snapshot.generation != expected {
        queue::refresh(&job, source.snapshot.generation)?;
        return Ok(Outcome::Complete);
    }
    let mut pinned = metadata::receive_closed_packs(&source.snapshot)?;
    let repo = text(&source.snapshot.id);
    let rows = metadata::sql(&format!(
        "SELECT 'full',native_hash FROM full_object_catalog WHERE repo_id={repo}::uuid \
         UNION ALL SELECT 'delta',pack_key FROM self_contained_delta_catalog WHERE repo_id={repo}::uuid;"
    ))?;
    let mut full = BTreeSet::new();
    let packs = &source.snapshot.packs;
    for row in rows.lines() {
        match row.split_once('\t') {
            Some(("full", hash)) => {
                full.insert(hash);
            }
            // Only truncate can publish this layout, replacing the whole
            // catalog. Keep its one REF pack intact like an OFS bootstrap.
            Some(("delta", key)) => {
                if let Some(i) = packs.iter().position(|p| p.pack_key == key) {
                    pinned.insert(i);
                }
            }
            _ => return Err(invalid("invalid compaction layout framing")),
        }
    }
    let selected = select(packs, &pinned, &full);
    if selected.is_empty() {
        return Ok(Outcome::Complete);
    }
    let input = Input::snapshot(&source.snapshot)?;
    let mut retained: BTreeSet<usize> = (0..source.snapshot.packs.len()).collect();
    for i in selected {
        retained.remove(&i);
    }
    let plan = UploadPlan::begin_for_job(store.clone(), &job)?;
    let mut built = admitted
        .run(Build {
            source,
            retained,
            store: store.clone(),
            cache: cache.clone(),
            plan,
            input,
        })?
        .ok_or_else(|| invalid("compaction stopped before completion"))?;
    built
        .source
        .as_ref()
        .ok_or_else(|| invalid("compaction source hold missing"))?
        .check()?;
    built.plan.uploaded()?;
    job.check()?;
    drop(built.value.source.take());
    // Actual CPU/output admission remains held by `built` through publication
    // and any ambiguous-COMMIT confirmation; only the reader hold is released.
    let barrier = Barrier::acquire(&job.repo, true)?;
    job.check()?;
    let current = Input::current(&job)?;
    if current.generation != built.input.generation
        || current.epoch != built.input.epoch
        || current.manifest != built.input.manifest
    {
        queue::refresh(&job, current.generation)?;
        return Ok(Outcome::Complete);
    }
    let pack = &built.pack;
    let output = &built.output;
    let query = format!(
        "BEGIN; SET LOCAL synchronous_commit=on; SELECT * FROM maintenance_swap_group({},{}::uuid,{},{},{},{},{},{},{},{},{},ARRAY[{}]::text[],{}); COMMIT;",
        job.args(),
        text(&barrier.id),
        built.input.args()?,
        bytes(&crate::protocol::unhex(output.as_bytes())?),
        text(&pack.hash),
        text(&pack.pack_key),
        text(&pack.idx_key),
        text(&pack.pack_digest),
        text(&pack.idx_digest),
        pack.pack_size,
        pack.idx_size,
        built
            .replaced
            .iter()
            .map(|hash| text(hash))
            .collect::<Vec<_>>()
            .join(","),
        built.full
    );
    let published = match metadata::sql(&query) {
        Ok(row) => result(&row)?,
        Err(_) => built.input.confirm(&job, output)?,
    };
    if published != Some((built.input.generation + 1, built.input.epoch + 1)) {
        return Err(invalid(
            "compaction publication rejected or outcome unknown",
        ));
    }
    Ok(Outcome::Committed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack(n: usize, pack_size: u64, idx_size: u64) -> Pack {
        Pack {
            hash: format!("{n:040x}"),
            pack_key: format!("{n}.pack"),
            idx_key: format!("{n}.idx"),
            pack_digest: "a".repeat(64),
            idx_digest: "b".repeat(64),
            pack_size,
            idx_size,
        }
    }

    fn plan(packs: &[Pack]) -> Vec<usize> {
        let full = packs.iter().map(|p| p.hash.as_str()).collect();
        select(packs, &BTreeSet::new(), &full)
    }

    #[test]
    fn manifest_order_is_independent_of_physical_lookup_order() {
        let mut full = pack(1, 2000, 1100);
        let mut delta = pack(2, 3000, 1200);
        full.hash = format!("2{}", "a".repeat(39));
        delta.hash = format!("10{}", "b".repeat(38));
        let physical = [full, delta];
        let digest = catalog_manifest(&physical).unwrap();
        assert_eq!(digest, catalog_manifest(physical.iter().rev()).unwrap());
        assert_eq!(physical[0].pack_key, "1.pack");
        assert!(catalog_manifest([&physical[0], &physical[0]]).is_err());
    }

    #[test]
    fn selection_bounds_bytes_and_entries_and_leaves_bootstrap_alone() {
        let mut packs: Vec<_> = (0..8).map(|i| pack(i, 2 << 30, 2 << 20)).collect();
        assert_eq!(plan(&packs), [0, 1, 2, 3]);
        for p in &mut packs {
            p.idx_size = 8 << 20;
        }
        assert_eq!(plan(&packs), [0, 1, 2]);
        packs.pop();
        assert!(plan(&packs).is_empty());
        // An unknown physical layout requires the complete legacy rewrite.
        let full = packs[..6].iter().map(|p| p.hash.as_str()).collect();
        assert_eq!(
            select(&packs, &BTreeSet::from([0]), &full),
            [1, 2, 3, 4, 5, 6]
        );
        assert!(select(&packs, &BTreeSet::from([6]), &full).is_empty());
    }

    #[test]
    fn a_large_rewrite_requires_evidence_to_leave_it_out_of_a_small_group() {
        let mut packs = vec![pack(0, 20 << 20, 28_001_100)];
        packs.extend((1..=8).map(|i| pack(i, 512, 1156)));
        let small = packs[1..].iter().map(|p| p.hash.as_str()).collect();
        let hot = [1, 2, 3, 4, 5, 6, 7, 8];
        assert_eq!(plan(&packs), hot);
        assert_eq!(select(&packs, &BTreeSet::from([0]), &small), hot);
        assert_eq!(
            select(&packs, &BTreeSet::new(), &small),
            [0, 1, 2, 3, 4, 5, 6, 7, 8]
        );
    }

    #[test]
    fn a_dense_index_cannot_starve_smaller_peers_in_the_same_tier() {
        let mut packs = vec![pack(0, 20 << 20, 23 << 20)];
        packs.extend((1..8).map(|i| pack(i, 21 << 20, 2 << 20)));
        assert_eq!(plan(&packs), [1, 2, 3, 4, 5, 6, 7]);
        packs.push(pack(8, 32, 1072));
        assert_eq!(plan(&packs), [8, 1, 2, 3, 4, 5, 6, 7]);
    }

    #[test]
    fn competing_budgets_keep_a_smaller_pack_with_a_larger_index() {
        // A+B exceeds the index limit; B+C and C+C exceed the data limit.
        let mut packs = vec![
            pack(0, 2560 << 20, 1072 + 28 * 560_000),
            pack(1, 3840 << 20, 1072 + 28 * 371_200),
        ];
        packs.extend((2..8).map(|i| pack(i, 4608 << 20, 1072 + 28 * 102_400)));
        assert_eq!(plan(&packs), [0, 2]);
        packs.push(pack(8, 32, 1072));
        assert_eq!(plan(&packs), [8, 0, 2]);
    }

    #[test]
    fn duplicate_only_groups_replace_the_previous_empty_pack() {
        let mut packs = vec![pack(0, 5 << 20, 2000), pack(1, 32, 1072)];
        packs.extend((2..10).map(|i| pack(i, 600 << 10, 1100)));
        let selected = plan(&packs);
        assert_eq!(selected.len(), 8);
        assert!(selected.contains(&1));
        assert!(!selected.contains(&0));
        // Only one real input fits the budget: do not rewrite it just
        // because there is an empty pack.
        for p in &mut packs[2..] {
            p.idx_size = 14 << 20;
        }
        assert!(plan(&packs).is_empty());
    }

    #[test]
    fn repeated_small_publications_bound_catalog_and_avoid_rewriting_cold_data() {
        let mut packs = vec![pack(0, 1 << 30, 1 << 20)];
        let mut rewritten = 0;
        let mut next = 1;
        for _ in 0..10_000 {
            packs.push(pack(next, 8192, 2048));
            next += 1;
            while packs.len() >= 8 {
                let selected = plan(&packs);
                if selected.is_empty() {
                    break;
                }
                assert!((2..=8).contains(&selected.len()) && !selected.contains(&0));
                let size = selected.iter().map(|&i| packs[i].pack_size).sum();
                let index = selected.iter().map(|&i| packs[i].idx_size).sum();
                rewritten += size;
                let mut selected = selected;
                selected.sort_unstable();
                for i in selected.into_iter().rev() {
                    packs.remove(i);
                }
                packs.push(pack(next, size, index));
                next += 1;
            }
            assert!(packs.len() < 40);
        }
        assert_eq!(packs[0].pack_key, "0.pack");
        assert_eq!(
            packs[1..].iter().map(|p| p.pack_size).sum::<u64>(),
            10_000 * 8192
        );
        assert!(rewritten <= 5 * 10_000 * 8192);
    }
}
