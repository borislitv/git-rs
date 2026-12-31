//! Reusable signed linear history. A bundle is an untrusted concatenation of
//! independent local certificates, never a new signature over imported work.
//! Membership, the expected path and permission come from the leased source.
use super::{SourceAccess, batch::WriterProof, derive::Environment, memo::Profile};
use crate::{
    Result,
    derived_cache::{
        ArtifactKey, ArtifactKind, BlameArtifacts, BlameBuilds, BuildLimits, BuildLookup,
        DerivedCache, KeyParts, Lookup, MAX_BODY_BYTES, MAX_CHUNK_BYTES,
    },
    invalid,
    object_source::Source,
};
use git_rs_core::{
    CapacityBudget, CapacityBuffer, CapacityError, Control, ReadLimits, SnapshotSession,
    VerifiedObjectProvider,
    blame::{
        BlameRequest,
        lineage::{BLOCK_LIMIT, INDEX_LIMIT, LocalBlock, LocalSpan, Replay},
    },
    porcelain::CompletePorcelain,
};
use std::sync::Arc;

type Id = [u8; 20];
const HEADER: usize = 28;
const TAG: usize = 32;
const TERMINAL: Id = [0; 20];
const BUNDLE: ArtifactKind = ArtifactKind::CompleteMappingBatch;
const BAD: &str = "invalid lineage certificate";
const MAX_LAYERS: usize = 8;
const EDGE: &str = "blame-transition-v1";
const INDEX: &str = "blame-lineage-v1";
const SPAN: &str = "blame-span-v1";

// A valid sequence of certificates need not fit one replay buffer, even
// when its complete porcelain is small. Distinguish this from failures of
// the source, cache claims, graph checks or producer.
#[derive(Debug)]
pub(super) struct IndexFull;

impl std::fmt::Display for IndexFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("lineage replay buffer full")
    }
}
impl std::error::Error for IndexFull {}

pub(super) fn extend_index(
    wire: &mut CapacityBuffer,
    bytes: &[u8],
    control: &Control,
) -> Result<()> {
    match wire.extend_controlled(bytes, MAX_BODY_BYTES, control) {
        Ok(()) => Ok(()),
        Err(CapacityError::Exhausted) => Err(IndexFull.into()),
        Err(error) => Err(error.into()),
    }
}

/// A directory hint, never a proof of ancestry or of the stored bytes.
pub(super) struct Candidate {
    pub id: Id,
    pub depth: usize,
}

pub(super) struct Bundle {
    pub bytes: CapacityBuffer,
    pub steps: usize,
    pub linkable: bool,
}

pub(super) enum BundleRead {
    Complete(Bundle),
    // Authenticated prefix, never a renderable answer. A warmer can rebuild
    // the missing continuation without replacing any immutable prefix.
    Gap {
        prefix: CapacityBuffer,
        steps: usize,
        next: Id,
    },
    Miss,
}

pub(super) struct Store<'a> {
    cache: &'a DerivedCache,
    proof: &'a WriterProof,
    source: &'a Arc<Source>,
    principal: &'a str,
    path: &'a [u8],
    env: &'a Environment,
    profile: Profile,
    limits: ReadLimits,
}

impl<'a> Store<'a> {
    pub fn new(
        env: &'a Environment,
        source: &'a Arc<Source>,
        principal: &'a str,
        path: &'a [u8],
    ) -> Result<Self> {
        Ok(Self {
            cache: env
                .derived
                .as_ref()
                .ok_or_else(|| invalid("missing lineage cache"))?,
            proof: env
                .writer
                .as_ref()
                .ok_or_else(|| invalid("missing lineage writer"))?,
            source,
            principal,
            path,
            env,
            profile: Profile::verified(&env.options, env.resources)?,
            limits: env.resources.read_limits(&env.options),
        })
    }
    fn key(&self, commit: &Id, kind: &str) -> Result<ArtifactKey> {
        let snapshot = &self.source.snapshot;
        ArtifactKey::new(KeyParts {
            repository: snapshot.id.as_bytes(),
            security: self.principal.as_bytes(),
            object_format: "sha1",
            kind,
            inputs: &[&snapshot.storage_epoch.to_be_bytes(), commit, self.path],
            options: self.env.options.canonical_bytes(),
            representation: "linear-myers-v1",
            producer: &self.profile.id,
        })
    }
    pub fn index_key(&self, commit: &Id) -> Result<ArtifactKey> {
        self.key(commit, INDEX)
    }
    fn access(&self, commit: &Id, kind: &str) -> Result<Arc<SourceAccess>> {
        Ok(Arc::new(SourceAccess {
            source: self.source.clone(),
            key: self.key(commit, kind)?,
        }))
    }
    pub fn boundary(&self, ids: &[Id]) -> Result<Option<usize>> {
        if ids.is_empty() {
            return Ok(None);
        }
        let keys = ids
            .iter()
            .map(|id| self.key(id, EDGE))
            .collect::<Result<Vec<_>>>()?;
        self.cache
            .first_ready_hint(&keys.iter().collect::<Vec<_>>())
    }
    /// Only physically produced projections can enter this signing path.
    pub fn append_projection(
        &self,
        wire: &mut CapacityBuffer,
        span: LocalSpan,
        control: &Control,
    ) -> Result<()> {
        let raw_len = span.len_bytes();
        let projection = span.compact(control)?;
        let bytes = projection.bytes();
        let id = bytes[4..24].try_into()?;
        let key = self.key(&id, INDEX)?;
        let start = wire.as_slice().len();
        let next = projection.next().map_or(TERMINAL, |v| v.commit);
        for field in [
            &(bytes.len() as u32).to_be_bytes()[..],
            &(projection.steps() as u32).to_be_bytes(),
            &next,
            bytes,
        ] {
            extend_index(wire, field, control)?;
        }
        let tag = self
            .proof
            .lineage_tag(&key, &wire.as_slice()[start..], control)?;
        extend_index(wire, &tag, control)?;
        // Short windows can discard most of their commit metadata. Keep
        // those savings across restarts too, even for a single edge record.
        // A shortcut does not establish that its endpoint is warm.
        let frame = &wire.as_slice()[start..];
        if next != TERMINAL
            && bytes.len() <= BLOCK_LIMIT
            && (projection.steps() >= 256 || frame.len() <= raw_len / 2)
        {
            let access = self.access(&id, SPAN)?;
            self.source.check()?;
            if let Lookup::Claimed(claim) = self.cache.get_or_claim(&access.key, access.clone())? {
                self.cache.publish(&claim, access.as_ref(), frame)?;
            }
        }
        Ok(())
    }

    pub fn save(
        &self,
        id: &Id,
        block: &LocalBlock,
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<()> {
        let access = self.access(id, EDGE)?;
        let bytes = block.bytes();
        if bytes.get(4..24) != Some(id.as_slice()) || bytes.len() > BLOCK_LIMIT {
            return Err(invalid(BAD));
        }
        let mut out = budget.buffer(bytes.len() + HEADER + TAG)?;
        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes())?;
        out.extend_from_slice(&(block.steps() as u32).to_be_bytes())?;
        out.extend_from_slice(&block.next().map_or(TERMINAL, |l| l.commit))?;
        out.extend_controlled(bytes, BLOCK_LIMIT + HEADER, control)?;
        let tag = self
            .proof
            .lineage_tag(&access.key, out.as_slice(), control)?;
        out.extend_from_slice(&tag)?;
        self.source.check()?;
        match self.cache.get_or_claim(&access.key, access.clone())? {
            Lookup::Claimed(claim) => {
                if !self
                    .cache
                    .publish(&claim, access.as_ref(), out.as_slice())?
                {
                    return Err(invalid("lineage block not confirmed"));
                }
            }
            Lookup::Pending => return Err(invalid("lineage block publication pending")),
            Lookup::Hit(payload) => {
                payload.with_bytes(|frame| self.verify(id, frame, 0, control).map(|_| ()))?;
            }
        }
        self.source.check()
    }
    fn verify<'b>(
        &self,
        id: &Id,
        frame: &'b [u8],
        prior_steps: usize,
        control: &Control,
    ) -> Result<(&'b [u8], Id, usize)> {
        if !(HEADER + TAG..=MAX_BODY_BYTES).contains(&frame.len()) {
            return Err(invalid(BAD));
        }
        let (data, tag) = frame.split_at(frame.len() - TAG);
        let projection = data.get(HEADER..HEADER + 4) == Some(b"GLP1");
        if !openssl::memcmp::eq(
            &self.proof.lineage_tag(
                &self.key(id, if projection { INDEX } else { EDGE })?,
                data,
                control,
            )?,
            tag,
        ) {
            return Err(invalid(BAD));
        }
        let steps = u32::from_be_bytes(data[4..8].try_into()?) as usize;
        let next = data[8..28].try_into()?;
        // A chain of independently signed frames still needs a total bound,
        // including the physical parent at an open continuation.
        let remaining = self.limits.max_graph_objects.saturating_sub(prior_steps);
        if steps == 0
            || steps > remaining
            || (steps == remaining && next != TERMINAL)
            || frame_len(data)? != frame.len()
            || data.get(HEADER + 4..HEADER + 24) != Some(id.as_slice())
        {
            return Err(invalid(BAD));
        }
        Ok((&data[HEADER..], next, steps))
    }
    pub fn load(
        &self,
        id: &Id,
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<Option<(CapacityBuffer, Id, usize)>> {
        if let Some(span) = self.record(id, SPAN, budget, control)? {
            return Ok(Some(span));
        }
        self.record(id, EDGE, budget, control)
    }
    fn record(
        &self,
        id: &Id,
        kind: &str,
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<Option<(CapacityBuffer, Id, usize)>> {
        let access = self.access(id, kind)?;
        let Some(payload) = self.cache.get_verified(&access.key, access.clone())? else {
            return Ok(None);
        };
        let loaded = payload.with_bytes(|frame| {
            let Ok((block, next, steps)) = self.verify(id, frame, 0, control) else {
                control.check()?;
                return Ok(None);
            };
            let magic = if kind == SPAN { b"GLP1" } else { b"GLN1" };
            if !block.starts_with(magic) || block.len() > BLOCK_LIMIT {
                return Ok(None);
            }
            let mut out = budget.buffer(frame.len())?;
            out.extend_controlled(frame, BLOCK_LIMIT + HEADER + TAG, control)?;
            Ok(Some((out, next, steps)))
        })?;
        if loaded.is_none()
            && let Some(bad) = payload.identity()
        {
            self.cache.invalidate(&access.key, bad)?;
        }
        self.source.check()?;
        Ok(loaded)
    }
    pub fn bundle(
        &self,
        id: &Id,
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<BundleRead> {
        let artifacts = BlameArtifacts::new(self.cache);
        let mut wire = budget.buffer(0)?;
        let mut cursor = *id;
        let mut steps = 0usize;
        let mut roots = Vec::new();
        // Only a signed continuation can select a base. Bound the depth and
        // cumulative bytes even if an old root disappeared during recovery.
        for depth in 1..=MAX_LAYERS {
            let access = self.access(&cursor, INDEX)?;
            let Some(blob) = artifacts.get_verified(&access.key, BUNDLE, access.clone())? else {
                // A miss can be local to this reader. It is not evidence
                // against any of the preceding, successfully verified roots.
                control.check()?;
                self.source.check()?;
                return Ok(if depth == 1 {
                    BundleRead::Miss
                } else {
                    BundleRead::Gap {
                        prefix: wire,
                        steps,
                        next: cursor,
                    }
                });
            };
            let (start, incoming, prior) = (wire.as_slice().len(), cursor, steps);
            blob.with_chunks(|parts| {
                for part in parts {
                    extend_index(&mut wire, part, control)?;
                }
                Ok(())
            })?;
            let mut part = &wire.as_slice()[start..];
            let valid = (|| -> Result<()> {
                if part.is_empty() {
                    return Err(invalid(BAD));
                }
                while !part.is_empty() {
                    control.check()?;
                    let (frame, rest) = part
                        .split_at_checked(frame_len(part)?)
                        .ok_or_else(|| invalid(BAD))?;
                    let (_, next, n) = self.verify(&cursor, frame, steps, control)?;
                    steps += n;
                    cursor = next;
                    part = rest;
                    if cursor == TERMINAL && !part.is_empty() {
                        return Err(invalid(BAD));
                    }
                }
                Ok(())
            })();
            if valid.is_err() {
                control.check()?;
                self.source.check()?;
                // This layer can have an invalid final frame after a valid
                // prefix. Repair from its incoming link, not a partial cursor
                // within the corrupt payload or an unrelated earlier root.
                if let Some(bad) = blob.payload_id() {
                    self.cache.invalidate(&access.key, bad)?;
                }
                if depth == 1 {
                    return Ok(BundleRead::Miss);
                }
                wire.resize(start, 0)?;
                return Ok(BundleRead::Gap {
                    prefix: wire,
                    steps: prior,
                    next: incoming,
                });
            }
            if let Some(payload) = blob.payload_id() {
                roots.push((access, payload.to_owned()));
            }
            if cursor == TERMINAL {
                self.source.check()?;
                return Ok(BundleRead::Complete(Bundle {
                    bytes: wire,
                    steps,
                    linkable: self.cache.persistent() && depth < MAX_LAYERS,
                }));
            }
        }
        control.check()?;
        self.source.check()?;
        for (access, payload) in roots {
            self.cache.invalidate(&access.key, &payload)?;
        }
        Ok(BundleRead::Miss)
    }
    fn replay<'b>(
        &self,
        id: Id,
        suffix: Option<&'b LocalBlock>,
        wire: &'b [u8],
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<Replay<'b>> {
        let mut replay = Replay::with_limits(id, control, budget, self.limits);
        // Only the typed physical producer or a verified frame may feed replay.
        // Replay checks the joining commit, blob and line count, not just depth.
        let mut expected = id;
        if let Some(block) = suffix {
            let link = replay
                .authenticated(block.bytes())?
                .ok_or_else(|| invalid(BAD))?;
            if replay.steps() != block.steps() || Some(link) != block.next() {
                return Err(invalid(BAD));
            }
            expected = link.commit;
        }
        let mut bytes = wire;
        while !bytes.is_empty() {
            let (frame, rest) = bytes
                .split_at_checked(frame_len(bytes)?)
                .ok_or_else(|| invalid(BAD))?;
            let before = replay.steps();
            let (block, next, steps) = self.verify(&expected, frame, before, control)?;
            if replay.authenticated(block)?.map_or(TERMINAL, |l| l.commit) != next
                || replay.steps() - before != steps
                || (next == TERMINAL) != rest.is_empty()
            {
                return Err(invalid(BAD));
            }
            expected = next;
            bytes = rest;
        }
        self.source.check()?;
        Ok(replay)
    }
    pub fn render<P: VerifiedObjectProvider>(
        &self,
        session: &SnapshotSession<P>,
        id: Id,
        wire: &[u8],
        budget: &CapacityBudget,
        control: &Control,
    ) -> Result<CompletePorcelain> {
        let result = self.replay(id, None, wire, budget, control)?.render(
            session,
            BlameRequest {
                commit: &gix_hash::ObjectId::from(id),
                path: self.path,
            },
            self.env.options.output_limit(),
        )?;
        self.source.check()?;
        Ok(result)
    }
    pub fn publish(&self, id: &Id, bytes: &[u8], control: &Control) -> Result<()> {
        let access = self.access(id, INDEX)?;
        let seconds = control.remaining().as_secs().min(300) as i32;
        if seconds < 2 {
            return Err(invalid("insufficient lineage publication time"));
        }
        let BuildLookup::Claimed(build) = BlameBuilds::new(self.cache).claim(
            &access.key,
            access.clone(),
            BuildLimits {
                hard_seconds: seconds,
                lease_seconds: seconds.min(15),
            },
        )?
        else {
            return Err(invalid("lineage publication busy"));
        };
        let artifacts = BlameArtifacts::new(self.cache);
        build.run_with_renewal(|_| {
            let mut chunks = Vec::new();
            for part in bytes.chunks(MAX_CHUNK_BYTES) {
                control.check()?;
                chunks.push(
                    artifacts
                        .stage_chunk(&build, part)?
                        .ok_or_else(|| invalid("lineage chunk unavailable"))?,
                );
            }
            if !artifacts.publish(&build, BUNDLE, &chunks)? {
                return Err(invalid("lineage publication not confirmed"));
            }
            Ok(())
        })?;
        self.source.check()
    }
}

fn frame_len(bytes: &[u8]) -> Result<usize> {
    let len = u32::from_be_bytes(bytes.get(..4).ok_or_else(|| invalid(BAD))?.try_into()?) as usize;
    if len > INDEX_LIMIT {
        return Err(invalid(BAD));
    }
    Ok(HEADER + len + TAG)
}

// Both representations name the same complete version, independent of
// the selected interval. The local table also requires the same signer and
// live generation. Never open a potentially large artifact on a resident hit.
pub(super) fn resident_or_body(
    proof: Option<&WriterProof>,
    body_key: &ArtifactKey,
    generation: u64,
    lines: Option<(u32, u32)>,
    control: &Control,
    read_body: impl FnOnce() -> Result<Option<crate::derived_cache::CompleteArtifact>>,
) -> Result<Option<super::Bytes>> {
    if let (Some(proof), Some(lines)) = (proof, lines)
        && let Some(selection) = proof.groups.get(body_key, generation, lines)
    {
        control.check()?;
        crate::metrics::blame_group_reuse();
        return Ok(Some(super::Bytes::Resident(selection)));
    }
    Ok(read_body()?.map(super::Bytes::Cached))
}

pub(super) fn lookup<P: VerifiedObjectProvider>(
    store: &Store<'_>,
    query: &super::Request,
    body_key: &ArtifactKey,
    ancestor: Option<Candidate>,
    session: &SnapshotSession<P>,
    budget: &CapacityBudget,
    control: &Control,
) -> Result<Option<(super::Bytes, usize)>> {
    let source = store.source;
    let id = query.commit.0;
    let generation = source.snapshot.generation;
    let base = ancestor.as_ref().map_or(id, |a| a.id);
    let Some(BundleRead::Complete(wire)) =
        super::optional_cache_for(control, super::LARGE_BODY_READ_TIME, || {
            store.bundle(&base, budget, control)
        })?
    else {
        source.check()?;
        return Ok(None);
    };
    let render = || -> Result<super::Bytes> {
        let request = BlameRequest {
            commit: &gix_hash::ObjectId::from(id),
            path: query.path(),
        };
        // Only perform physical attribution after authenticating the base. The
        // result is private to this read; publication belongs to the warmer.
        let suffix = if let Some(candidate) = ancestor {
            let block = session
                .lineage_block(request, candidate.depth)?
                .ok_or_else(|| invalid("unsupported lineage suffix"))?;
            if block.steps() != candidate.depth
                || block.next().map(|link| link.commit) != Some(base)
            {
                return Err(invalid(BAD));
            }
            Some(block)
        } else {
            None
        };
        let replay = store.replay(id, suffix.as_ref(), wire.bytes.as_slice(), budget, control)?;
        Ok(match query.groups {
            Some(selection) => {
                let admission = store.cache.group_workspace();
                let capacity = admission
                    .as_ref()
                    .map(|(limit, _)| CapacityBudget::new(*limit));
                let (groups, table) = replay.groups_with_table(
                    session,
                    request,
                    selection,
                    store.env.options.output_limit(),
                    capacity.as_ref(),
                )?;
                if let (Some(table), Some(capacity), Some(workspace)) = (table, capacity, admission)
                {
                    let mut digest = openssl::sha::Sha256::new();
                    digest.update(query.commit().hex().as_bytes());
                    digest.update(query.path());
                    digest.update(&[0]);
                    for part in groups.blob().chunks(32768) {
                        control.check()?;
                        digest.update(part);
                    }
                    if !groups.blob().is_empty() && !groups.blob().ends_with(b"\n") {
                        digest.update(b"\n");
                    }
                    source.check()?;
                    store.proof.groups.insert(
                        body_key.clone(),
                        generation,
                        table,
                        digest.finish(),
                        capacity.used(),
                        workspace,
                    );
                }
                super::Bytes::Groups(groups)
            }
            None => super::Bytes::Local(replay.render(
                session,
                request,
                store.env.options.output_limit(),
            )?),
        })
    };
    match render() {
        Ok(body) => Ok(Some((body, wire.steps))),
        Err(e) if super::codec_runtime_failure(e.as_ref()) => Err(e),
        Err(_) => {
            control.check()?;
            source.check()?;
            Ok(None)
        }
    }
}
