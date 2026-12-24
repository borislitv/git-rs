//! Rebuildable parent lists and first-parent file changes. Each block starts
//! at an immutable commit and is independently authenticated. Side parents
//! start their own chains; blocks never describe which refs a reader may see.
use super::{SourceAccess, batch::WriterProof, optional_cache};
use crate::{
    Result,
    derived_cache::{ArtifactKey, CacheConfig, DerivedCache, KeyParts, Lookup},
    invalid,
    object_source::Source,
};
use git_rs_core::{CapacityBudget, CapacityReservation, Control};
use gix_hash::ObjectId;
use serde::{Deserialize, Serialize};
use std::{cell::Cell, collections::BTreeSet, path::Path, sync::Arc, time::Duration};

pub(super) const ROWS: usize = 256;
const BLOCK_BYTES: usize = 1 << 20;
const TAG: usize = 32;
type Id = [u8; 20];

#[derive(Serialize, Deserialize)]
pub(super) struct Row {
    pub id: Id,
    pub parents: Vec<Id>,
    pub files: BTreeSet<Vec<u8>>,
    pub other: Option<BTreeSet<Vec<u8>>>,
}

impl Row {
    fn may_change(&self, path: &[u8]) -> bool {
        self.files.contains(path) || self.other.as_ref().is_none_or(|paths| paths.contains(path))
    }

    fn cost(&self) -> usize {
        256 + self.parents.len() * 32
            + self
                .files
                .iter()
                .chain(self.other.iter().flatten())
                .map(|p| p.len() + 96)
                .sum::<usize>()
    }
}

// Account the retained rows conservatively before collecting them. Wide
// commits still contribute to the census even when they cannot be indexed.
#[derive(Default)]
pub(super) struct Block {
    rows: Vec<Row>,
    bytes: usize,
}

impl Block {
    // On overflow flush the previous chain and start a new one with this
    // row. Only a row that cannot fit on its own becomes a physical gap.
    pub fn push(&mut self, row: Row) -> Option<Block> {
        let cost = row.cost();
        let full = (self.rows.len() == ROWS || self.bytes + cost > BLOCK_BYTES)
            .then(|| std::mem::take(self));
        if cost <= BLOCK_BYTES {
            self.bytes += cost;
            self.rows.push(row);
        }
        full
    }

    fn encode(&self, key: &ArtifactKey, proof: &WriterProof, control: &Control) -> Result<Vec<u8>> {
        let mut bytes = vec![0; self.bytes + TAG];
        let len = postcard::to_slice(&self.rows, &mut bytes[..self.bytes])
            .map_err(|_| invalid("history index encoding failed"))?
            .len();
        let tag = proof.history_tag(key, &bytes[..len], control)?;
        bytes.truncate(len);
        bytes.extend_from_slice(&tag);
        Ok(bytes)
    }

    fn decode(
        bytes: &[u8],
        tip: &Id,
        key: &ArtifactKey,
        proof: &WriterProof,
        control: &Control,
    ) -> Result<Vec<Row>> {
        if !(TAG..=BLOCK_BYTES + TAG).contains(&bytes.len()) {
            return Err(invalid("invalid history index length"));
        }
        let (data, tag) = bytes.split_at(bytes.len() - TAG);
        // Authenticate before interpreting even the first collection length.
        if !openssl::memcmp::eq(&proof.history_tag(key, data, control)?, tag) {
            return Err(invalid("unauthorized history index"));
        }
        let (rows, rest) = postcard::take_from_bytes::<Vec<Row>>(data)
            .map_err(|_| invalid("invalid history index encoding"))?;
        if !rest.is_empty()
            || rows.len() > ROWS
            || rows.first().map(|r| &r.id) != Some(tip)
            || rows.iter().map(Row::cost).sum::<usize>() > BLOCK_BYTES
            || rows
                .windows(2)
                .any(|pair| pair[0].parents.first() != Some(&pair[1].id))
        {
            return Err(invalid("invalid history index chain"));
        }
        Ok(rows)
    }
}

pub(super) struct Store<'a> {
    cache: &'a DerivedCache,
    proof: &'a WriterProof,
    source: &'a Arc<Source>,
    principal: &'a str,
    unavailable: Cell<bool>,
}

fn index_key(repo: &str, principal: &str, epoch: u64, tip: &Id) -> Result<ArtifactKey> {
    ArtifactKey::new(KeyParts {
        repository: repo.as_bytes(),
        security: principal.as_bytes(),
        object_format: "sha1",
        kind: "history-index-v1",
        inputs: &[&epoch.to_be_bytes(), tip],
        options: b"first-parent-file-diff",
        representation: "postcard-v1",
        producer: "git-rs-census-v1",
    })
}

impl<'a> Store<'a> {
    pub fn new(
        cache: &'a DerivedCache,
        proof: &'a WriterProof,
        source: &'a Arc<Source>,
        principal: &'a str,
    ) -> Self {
        Self {
            cache,
            proof,
            source,
            principal,
            unavailable: Cell::new(false),
        }
    }

    // At most one failed cache operation per source hold. In particular a
    // series of wide commits must not each spend a timeout on a dead cache.
    fn attempt<T>(&self, control: &Control, work: impl FnOnce() -> Result<T>) -> Result<Option<T>> {
        if self.unavailable.get() || control.remaining() < Duration::from_secs(4) {
            control.check()?;
            return Ok(None);
        }
        let value = optional_cache(control, work)?;
        self.unavailable.set(value.is_none());
        Ok(value)
    }

    fn key(&self, tip: &Id) -> Result<ArtifactKey> {
        let snapshot = &self.source.snapshot;
        index_key(&snapshot.id, self.principal, snapshot.storage_epoch, tip)
    }

    fn access(&self, tip: &Id) -> Result<Arc<SourceAccess>> {
        let key = self.key(tip)?;
        Ok(Arc::new(SourceAccess {
            source: self.source.clone(),
            key,
        }))
    }

    // A single directory query finds the previous block boundary even when
    // a push shifted the tip by an arbitrary number of commits. Never trust
    // the directory for content: a hit only tells us where to end a block.
    pub fn boundary(&self, ids: &[ObjectId], control: &Control) -> Result<Option<usize>> {
        Ok(self
            .attempt(control, || {
                let keys = ids
                    .iter()
                    .map(|id| self.key(id.as_slice().try_into()?))
                    .collect::<Result<Vec<_>>>()?;
                self.cache
                    .first_ready_hint(&keys.iter().collect::<Vec<_>>())
            })?
            .flatten())
    }

    pub fn load(&self, tip: &Id, control: &Control) -> Result<Option<Vec<Row>>> {
        Ok(self.attempt(control, || self.read(tip, control))?.flatten())
    }

    fn read(&self, tip: &Id, control: &Control) -> Result<Option<Vec<Row>>> {
        let access = self.access(tip)?;
        let Some(payload) = self.cache.get_verified(&access.key, access.clone())? else {
            return Ok(None);
        };
        let decoded = payload
            .with_bytes(|bytes| Ok(Block::decode(bytes, tip, &access.key, self.proof, control)))?;
        control.check()?;
        if decoded.is_err()
            && let Some(id) = payload.identity()
        {
            // Repaired plain digests or a rotated key: retire only the exact
            // bad payload, never a concurrent writer's replacement.
            self.cache.invalidate(&access.key, id)?;
        }
        Ok(decoded.ok())
    }

    // Called only for a newly walked block, never for a cache-loaded row.
    pub fn save(&self, block: Block, control: &Control) -> Result<()> {
        let Some(first) = block.rows.first() else {
            return Ok(());
        };
        self.attempt(control, || {
            let access = self.access(&first.id)?;
            let bytes = block.encode(&access.key, self.proof, control)?;
            if let Lookup::Claimed(claim) = self.cache.get_or_claim(&access.key, access.clone())? {
                self.cache.publish(&claim, access.as_ref(), &bytes)?;
            }
            Ok(())
        })?;
        Ok(())
    }
}

/// A bounded set of authenticated *negative* answers. Missing blocks and
/// positive hints always use the physical tree comparison. Never
/// replace commit verification, topology, or the branch source hold.
pub(crate) struct Hints {
    unchanged: BTreeSet<ObjectId>,
    _charge: CapacityReservation,
}

impl Hints {
    pub(crate) fn load(
        source: &Arc<Source>,
        principal: &str,
        tip: ObjectId,
        path: &[u8],
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<Option<Self>> {
        let Some(file) = std::env::var_os("GIT_RS_BLAME_CHECKPOINT_KEY_FILE") else {
            return Ok(None);
        };
        if control.remaining() < Duration::from_secs(4) {
            return Ok(None);
        }
        Ok(optional_cache(control, || {
            let _scratch = budget.reservation(3 << 20)?;
            let config = CacheConfig::from_env()?;
            let proof = WriterProof::load(&config, Path::new(&file))?;
            let cache = DerivedCache::open(config)?;
            let store = Store::new(&cache, &proof, source, principal);
            let mut result = Self {
                unchanged: BTreeSet::new(),
                _charge: budget.reservation(0)?,
            };
            let mut pending = vec![<Id>::try_from(tip.as_slice())?];
            let mut visited = BTreeSet::new();
            for _ in 0..1024 {
                let Some(id) = pending.pop() else { break };
                if !visited.insert(id) {
                    continue;
                }
                // One operation deadline covers setup and the entire DAG.
                let rows = match store.read(&id, control) {
                    Ok(Some(rows)) => rows,
                    Ok(None) => continue,
                    Err(error) if super::codec_runtime_failure(error.as_ref()) => {
                        return Err(error);
                    }
                    Err(_) => break,
                };
                let count = result.unchanged.len() + rows.len();
                if count > 160_000 || result._charge.resize(count * 96).is_err() {
                    break;
                }
                let mut next = None;
                for row in rows {
                    control.check()?;
                    if !row.may_change(path) {
                        result.unchanged.insert(ObjectId::from(row.id));
                    }
                    pending.extend(
                        row.parents
                            .iter()
                            .skip(1)
                            .copied()
                            .take(4096 - pending.len()),
                    );
                    next = row.parents.first().copied();
                }
                pending.extend(next);
            }
            Ok((!result.unchanged.is_empty()).then_some(result))
        })?
        .flatten())
    }

    pub(crate) fn unchanged(&self, id: &ObjectId) -> bool {
        self.unchanged.contains(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn row(id: u8, parents: &[u8]) -> Row {
        Row {
            id: [id; 20],
            parents: parents.iter().map(|p| [*p; 20]).collect(),
            files: BTreeSet::from([b"dir/\xff".to_vec()]),
            other: Some(BTreeSet::from([b"dir".to_vec(), b"module".to_vec()])),
        }
    }

    #[test]
    fn authenticated_chain_binds_scope_parents_and_literal_byte_paths() -> Result<()> {
        let config = CacheConfig::new(
            "11111111-1111-1111-1111-111111111111".into(),
            "22222222-2222-2222-2222-222222222222".into(),
        );
        let proof = WriterProof::from_key(&config, &[9; 32])?;
        let control = Control::new(Instant::now() + Duration::from_secs(5));
        let tip = [3; 20];
        let key = index_key("repo", "reader", 5, &tip)?;
        let mut block = Block::default();
        block.push(row(3, &[2, 1]));
        block.push(row(2, &[]));
        let mut bytes = block.encode(&key, &proof, &control)?;
        let decode =
            |bytes: &[u8], key: &ArtifactKey| Block::decode(bytes, &tip, key, &proof, &control);
        let rows = decode(&bytes, &key)?;
        assert_eq!(rows[0].parents, [[2; 20], [1; 20]]);
        for path in [b"dir/\xff".as_slice(), b"dir", b"module"] {
            assert!(rows[0].may_change(path));
        }
        assert!(!rows[0].may_change(b"dir/other"));
        for wrong in [
            index_key("elsewhere", "reader", 5, &tip)?,
            index_key("repo", "other", 5, &tip)?,
            index_key("repo", "reader", 6, &tip)?,
            index_key("repo", "reader", 5, &[4; 20])?,
        ] {
            assert!(decode(&bytes, &wrong).is_err());
        }
        bytes[1] ^= 1;
        assert!(decode(&bytes, &key).is_err());
        bytes[1] ^= 1;
        let len = bytes.len() - TAG;
        let tag = proof.body_tag(&key, &bytes[..len], &control)?;
        bytes[len..].copy_from_slice(&tag);
        assert!(decode(&bytes, &key).is_err());
        block.rows[1].id = [1; 20];
        assert!(decode(&block.encode(&key, &proof, &control)?, &key).is_err());
        Ok(())
    }

    #[test]
    fn block_split_retains_boundary_and_isolates_oversized_rows() {
        let mut block = Block::default();
        let wide = |id, n| {
            let mut r = row(id, &[id - 1]);
            r.files = (0..n).map(|i| format!("{i:04000}").into_bytes()).collect();
            r
        };
        assert!(block.push(wide(4, 150)).is_none());
        assert_eq!(block.push(wide(3, 150)).unwrap().rows[0].id, [4; 20]);
        assert_eq!(block.push(wide(2, 300)).unwrap().rows[0].id, [3; 20]);
        assert!(block.rows.is_empty());
        let mut incomplete = row(1, &[]);
        incomplete.other = None;
        assert!(incomplete.may_change(b"unknown"));
        assert!(block.push(incomplete).is_none());
        assert_eq!(block.rows[0].id, [1; 20]);
    }
}
