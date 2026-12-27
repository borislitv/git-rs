//! Complete, bounded artifacts. A checkpoint is reusable completed work, not a
//! serialized suspended blame traversal or a claim that the core can resume it.
use super::{
    Access, ArtifactKey, BuildLease, Claim, Coordinator, Corrupt, DerivedCache, Payload, Read,
    codec, config, corrupt, hash,
};
use crate::{Result, invalid, process};
use std::{sync::Arc, time::Instant};

pub const MAX_CHUNK_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BODY_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_COMPLETE_BODY_BYTES: usize = 2 * 1024 * 1024 * 1024;
const HEADER: &[u8] = b"git-rs-complete-artifact\0\x01";
const BODY_AUTH: &[u8] = b"git-rs-body-auth\0\x01";

type BodyVerifier<'a> = &'a dyn Fn(&[u8], &[u8; 32]) -> Result<()>;
type BodySigner<'a> = &'a mut dyn FnMut(&ArtifactKey, &[u8]) -> Result<[u8; 32]>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArtifactKind {
    CompleteBody,
    CompleteMappingBatch,
    CompleteCheckpoint,
}
impl ArtifactKind {
    fn limits(self, body_limit: usize) -> (usize, usize) {
        let bytes = match self {
            Self::CompleteBody => body_limit,
            Self::CompleteMappingBatch | Self::CompleteCheckpoint => MAX_BODY_BYTES,
        };
        let envelope = if bytes > MAX_BODY_BYTES {
            MAX_COMPLETE_BODY_BYTES
        } else {
            MAX_BODY_BYTES
        };
        (bytes, envelope / MAX_CHUNK_BYTES)
    }

    fn code(self) -> i32 {
        match self {
            Self::CompleteBody => 1,
            Self::CompleteMappingBatch => 2,
            Self::CompleteCheckpoint => 3,
        }
    }
}

struct ScopedAccess {
    key: ArtifactKey,
    source: Arc<dyn Access>,
}
impl Access for ScopedAccess {
    fn check(&self, _: &ArtifactKey) -> Result<()> {
        self.source.check(&self.key)
    }
}

/// Constructed only after complete content verification and read admission.
/// Retaining it retains its charged RAM and cache/source read ownership.
pub struct StagedChunk {
    payload: Payload,
    id: String,
    root: ArtifactKey,
    digest: [u8; 32],
}
impl StagedChunk {
    pub fn len(&self) -> usize {
        self.payload.len()
    }
    pub fn is_empty(&self) -> bool {
        self.payload.is_empty()
    }
}

pub struct BlameArtifacts {
    cache: DerivedCache,
    body_limit: usize,
}

/// Exact immutable root identity, not a progress counter or source authority.
/// Constructed only from a verified checkpoint or its confirmed publication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointVersion {
    namespace: String,
    key: ArtifactKey,
    payload: String,
    digest: [u8; 32],
    generation: i64,
}
impl CheckpointVersion {
    pub fn payload_id(&self) -> &str {
        &self.payload
    }
    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }
    /// Short payload-job generation; not the parent build's attempt generation.
    pub fn generation(&self) -> i64 {
        self.generation
    }
}

/// A complete reusable-unit batch plus its CAS version. This is NOT a serialized
/// pending DAG. Root decodes/copies this batch into its admitted in-memory
/// BatchSnapshot once, outside vendor CPU callbacks. with_chunks fences that
/// import before/after the whole batch; it must not be called per line/unit.
pub struct CompleteCheckpoint {
    artifact: CompleteArtifact,
    version: CheckpointVersion,
}
impl CompleteCheckpoint {
    pub fn version(&self) -> &CheckpointVersion {
        &self.version
    }
    pub fn len(&self) -> usize {
        self.artifact.len()
    }
    pub fn is_empty(&self) -> bool {
        self.artifact.is_empty()
    }
    pub fn with_chunks<T>(&self, consume: impl FnOnce(&[&[u8]]) -> Result<T>) -> Result<T> {
        self.artifact.with_chunks(consume)
    }
}

/// All children are verified before this owner exists. This does not allocate a
/// second concatenated Vec; backing capacity remains charged until the last owner.
/// The cache's RAM limit may reject a large body: callers use their bounded local
/// result instead. Increasing the body limit does not increase the RAM budget.
pub struct CompleteArtifact {
    root: Payload,
    chunks: Vec<Payload>,
    size: usize,
    kind: ArtifactKind,
}
impl CompleteArtifact {
    /// Compare-and-invalidate just this manifest when an application-level
    /// certificate is no longer valid. Never retire a replacement by key alone.
    pub(crate) fn payload_id(&self) -> Option<&str> {
        self.root.identity()
    }

    pub fn len(&self) -> usize {
        self.size
    }
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }
    pub fn kind(&self) -> ArtifactKind {
        self.kind
    }
    /// Batch-level fencing, never SQL per output line. As for opaque Payload,
    /// the consumer must not expose partial success if its final fence fails.
    pub fn with_chunks<T>(&self, consume: impl FnOnce(&[&[u8]]) -> Result<T>) -> Result<T> {
        self.root.with_bytes(|_| {
            let slices: Vec<_> = self
                .chunks
                .iter()
                .map(|chunk| chunk.data.bytes.as_slice())
                .collect();
            consume(&slices)
        })
    }
}

impl BlameArtifacts {
    pub fn new(cache: &DerivedCache) -> Self {
        Self {
            cache: cache.clone(),
            body_limit: MAX_BODY_BYTES,
        }
    }

    /// Opt in to a different complete-body envelope for staging, publication and
    /// reads. Mapping batches and checkpoints always retain their original bounds.
    pub fn with_body_limit(mut self, bytes: usize) -> Self {
        self.body_limit = bytes.min(MAX_COMPLETE_BODY_BYTES);
        self
    }

    /// Cache errors/pending claims are optional; callers retain their own complete
    /// locally admitted output and may skip publication instead of waiting forever.
    /// Requires an entered bounded Operation (normally run_with_renewal). Rejects
    /// its absence before any cache I/O; never widens a caller's narrower deadline.
    pub fn stage_chunk(&self, build: &BuildLease, bytes: &[u8]) -> Result<Option<StagedChunk>> {
        process::remaining()?;
        build.check_cache(&self.cache)?;
        build.check_authority()?;
        if bytes.is_empty() || bytes.len() > MAX_CHUNK_BYTES {
            return Err(invalid("invalid complete-artifact chunk size"));
        }
        let digest = hash(bytes)?;
        let key = build.key.body_chunk(&digest);
        let access: Arc<dyn Access> = Arc::new(ScopedAccess {
            key: build.key.clone(),
            source: build.access.clone(),
        });
        let mut payload = if let Some(payload) = self.cache.get_verified(&key, access.clone())? {
            payload
        } else {
            let Some(claim) = build.claim_payload(&self.cache, &key)? else {
                return Ok(None);
            };
            let published = Coordinator::with_renewal(&self.cache, &claim, || {
                build.check_authority()?;
                self.cache.publish(&claim, access.as_ref(), bytes)
            })?;
            if !published {
                return Ok(None);
            }
            let Some(payload) = self.cache.get_verified(&key, access)? else {
                return Ok(None);
            };
            payload
        };
        payload.with_bytes(|found| {
            if found.len() != bytes.len() || hash(found)? != digest {
                return Err(invalid("content-addressed chunk mismatch"));
            }
            Ok(())
        })?;
        let id = payload.identity().expect("verified chunk hold").to_owned();
        let c = &self.cache.inner.config;
        let sql = if self.body_limit > MAX_BODY_BYTES {
            "SELECT git_rs_cache.pin_build_chunk($1::text::uuid,$2::text::uuid,$3,$4::text::uuid,$5,$6::text::uuid,$7,$8,true)"
        } else {
            "SELECT git_rs_cache.pin_build_chunk($1::text::uuid,$2::text::uuid,$3,$4::text::uuid,$5,$6::text::uuid,$7,$8)"
        };
        let rows = self.cache.inner.pg.query(
            sql,
            &[
                &c.namespace,
                &c.owner,
                &&build.key.hash[..],
                &build.token,
                &build.generation,
                &id,
                &&digest[..],
                &(bytes.len() as i64),
            ],
            1,
            64,
        )?;
        if !rows[0].try_get::<_, bool>(0)? {
            return Ok(None);
        }
        // The durable build pin replaces this transient per-chunk read hold.
        // Batched owners must not accumulate synchronous cleanup round trips
        // when their final consumer is cancelled or the cache is unavailable.
        drop(payload.hold.take());
        Ok(Some(StagedChunk {
            payload,
            id,
            root: build.key.clone(),
            digest,
        }))
    }

    /// One atomic ready descriptor, after every complete child is verified. Flat
    /// manifests allow 64 children by default or 512 for opted-in complete bodies.
    /// Requires the caller's bounded Operation, as stage_chunk does.
    pub fn publish(
        &self,
        build: &BuildLease,
        kind: ArtifactKind,
        chunks: &[StagedChunk],
    ) -> Result<bool> {
        self.publish_complete(build, kind, chunks, None)
    }

    /// Root-only signing boundary: sign a descriptor made from the caller's
    /// locally derived complete chunks. No cache-loaded descriptor is re-signed.
    /// The signer must bind the complete ArtifactKey and independent writer key.
    pub(crate) fn publish_body_authenticated(
        &self,
        build: &BuildLease,
        chunks: &[StagedChunk],
        mut sign: impl FnMut(&ArtifactKey, &[u8]) -> Result<[u8; 32]>,
    ) -> Result<bool> {
        self.publish_complete(build, ArtifactKind::CompleteBody, chunks, Some(&mut sign))
    }

    fn publish_complete(
        &self,
        build: &BuildLease,
        kind: ArtifactKind,
        chunks: &[StagedChunk],
        sign: Option<BodySigner<'_>>,
    ) -> Result<bool> {
        process::remaining()?;
        build.check_cache(&self.cache)?;
        build.check_authority()?;
        let mut bytes = encode(build, kind, chunks, self.body_limit)?;
        if let Some(sign) = sign {
            let tag = sign(&build.key, &bytes)?;
            bytes.extend_from_slice(BODY_AUTH);
            bytes.extend_from_slice(&tag);
        }
        let Some(claim) = build.claim_payload(&self.cache, &build.key)? else {
            return Ok(false);
        };
        let manifest = ManifestCommit {
            build,
            kind,
            chunks,
            checkpoint_payload: None,
        };
        Coordinator::with_renewal(&self.cache, &claim, || {
            self.cache
                .publish_inner(&claim, build.access.as_ref(), &bytes, Some(&manifest))
        })
    }

    /// Explicit copy-on-write checkpoint publication. expected=None means no
    /// live checkpoint; a replacement requires the exact verified version.
    /// CompleteBody and normal publish remain immutable. Only complete serialized
    /// units belong in chunks; root owns their typed codec/producer/full-input key.
    /// Success consumes the committed children's pins AFTER new root/edges protect
    /// them; omitted pending units stay pinned. Re-stage committed units before
    /// using them in a subsequent snapshot. Retain the
    /// same finite BuildLease across all rolls; never claim fresh CPU time.
    pub fn replace_checkpoint(
        &self,
        build: &BuildLease,
        expected: Option<&CheckpointVersion>,
        chunks: &[StagedChunk],
    ) -> Result<Option<CheckpointVersion>> {
        process::remaining()?;
        build.check_cache(&self.cache)?;
        build.check_authority()?;
        if expected.is_some_and(|version| {
            version.namespace != self.cache.inner.config.namespace || version.key != build.key
        }) {
            return Err(invalid("checkpoint version belongs to another scope"));
        }
        let bytes = encode(
            build,
            ArtifactKind::CompleteCheckpoint,
            chunks,
            self.body_limit,
        )?;
        let Some(claim) = build.claim_checkpoint(
            &self.cache,
            expected.map(|version| (version.payload.as_str(), version.digest.as_slice())),
        )?
        else {
            return Ok(None);
        };
        let payload = config::identifier()?;
        let manifest = ManifestCommit {
            build,
            kind: ArtifactKind::CompleteCheckpoint,
            chunks,
            checkpoint_payload: Some(&payload),
        };
        let published = Coordinator::with_renewal(&self.cache, &claim, || {
            self.cache
                .publish_inner(&claim, build.access.as_ref(), &bytes, Some(&manifest))
        })?;
        if !published {
            return Ok(None);
        }
        // Never look up "the latest" here: another roll may already exist.
        // Unknown COMMIT confirmation in publish_inner binds this exact fresh
        // payload and digest, not merely the directory key or expected old root.
        build.access.check(&build.key)?;
        process::check_operation()?;
        Ok(Some(CheckpointVersion {
            namespace: self.cache.inner.config.namespace.clone(),
            key: build.key.clone(),
            payload,
            digest: hash(&bytes)?,
            generation: claim.generation,
        }))
    }

    pub fn get_checkpoint_verified(
        &self,
        key: &ArtifactKey,
        access: Arc<dyn Access>,
    ) -> Result<Option<CompleteCheckpoint>> {
        let Some(artifact) = self.get_verified(key, ArtifactKind::CompleteCheckpoint, access)?
        else {
            return Ok(None);
        };
        let payload = artifact
            .root
            .identity()
            .ok_or_else(|| invalid("checkpoint has no root hold"))?
            .to_owned();
        let digest = artifact.root.with_bytes(hash)?;
        let c = &self.cache.inner.config;
        let rows = self.cache.inner.pg.query(
            "SELECT generation FROM git_rs_cache.payloads WHERE namespace=$1::text::uuid AND id=$2::text::uuid AND key_hash=$3 AND digest=$4",
            &[&c.namespace, &payload, &&key.hash[..], &&digest[..]], 1, 64)?;
        let generation = rows
            .first()
            .ok_or_else(|| invalid("checkpoint identity absent"))?
            .try_get(0)?;
        artifact.root.with_bytes(|_| Ok(()))?;
        Ok(Some(CompleteCheckpoint {
            version: CheckpointVersion {
                namespace: c.namespace.clone(),
                key: key.clone(),
                payload,
                digest,
                generation,
            },
            artifact,
        }))
    }

    pub fn get_verified(
        &self,
        key: &ArtifactKey,
        kind: ArtifactKind,
        access: Arc<dyn Access>,
    ) -> Result<Option<CompleteArtifact>> {
        self.get_complete(key, kind, access, None)
    }

    /// An authenticated reader never falls back to accepting an unsigned body.
    /// Verification finishes inside root read/source fences, before any child
    /// bytes or a ready-body owner can escape. Failure is an exact-root miss.
    pub(crate) fn get_body_authenticated(
        &self,
        key: &ArtifactKey,
        access: Arc<dyn Access>,
        verify: impl Fn(&[u8], &[u8; 32]) -> Result<()>,
    ) -> Result<Option<CompleteArtifact>> {
        self.get_complete(key, ArtifactKind::CompleteBody, access, Some(&verify))
    }

    fn get_complete(
        &self,
        key: &ArtifactKey,
        kind: ArtifactKind,
        access: Arc<dyn Access>,
        verify: Option<BodyVerifier<'_>>,
    ) -> Result<Option<CompleteArtifact>> {
        let Some(root) = self.cache.get_verified(key, access.clone())? else {
            return Ok(None);
        };
        let other_kind = root.with_bytes(|bytes| {
            Ok(bytes.starts_with(HEADER)
                && bytes
                    .get(HEADER.len())
                    .is_some_and(|code| (1..=3).contains(code) && *code != kind.code() as u8))
        })?;
        if other_kind {
            return Ok(None);
        }
        let load = || -> Result<CompleteArtifact> {
            let descriptor = root.with_bytes(|bytes| {
                let (manifest, tag) = manifest_bytes(bytes, kind)
                    .map_err(|_| corrupt("invalid complete-artifact manifest"))?;
                if let Some(verify) = verify {
                    verify(
                        manifest,
                        tag.ok_or_else(|| corrupt("unsigned complete body"))?,
                    )
                    .map_err(|error| {
                        // WriterProof rejects a bad tag with InvalidData. A
                        // stopped control or unavailable verifier is local.
                        if error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|e| e.kind() == std::io::ErrorKind::InvalidData)
                        {
                            corrupt("complete body authentication failed")
                        } else {
                            error
                        }
                    })?;
                }
                decode(manifest).map_err(|_| corrupt("invalid complete-artifact descriptor"))
            })?;
            let (limit, count) = kind.limits(self.body_limit);
            // A smaller reader must not invalidate another reader's valid root.
            // Every logical child remains resident until the last consumer drops.
            if descriptor.total > limit.min(self.cache.inner.config.memory_bytes)
                || descriptor.specs.len() > count
            {
                return Err(invalid("complete artifact exceeds local limits"));
            }
            let Descriptor { specs, total } = descriptor;
            let mut chunks = Vec::with_capacity(specs.len());
            let root_hold = root
                .hold
                .as_ref()
                .ok_or_else(|| invalid("manifest has no read hold"))?;
            let c = &self.cache.inner.config;
            let expected_total = total as i64;
            let rows = self.cache.inner.pg.query(
                "SELECT git_rs_cache.check_manifest($1::text::uuid,$2::text::uuid,$3::text::uuid,$4::text::uuid,$5,$6,$7)",
                &[&c.namespace, &c.owner, &root_hold.payload, &root_hold.reader, &kind.code(), &(specs.len() as i32), &expected_total], 1, 64)?;
            if !rows[0].try_get::<_, bool>(0)? {
                root_hold.check()?;
                return Err(corrupt("complete manifest descriptor absent"));
            }
            for (ordinal, (size, digest)) in specs.iter().enumerate() {
                process::check_operation()?;
                let reader = config::identifier()?;
                let started = Instant::now();
                let rows = self.cache.inner.pg.query(
                    "SELECT * FROM git_rs_cache.acquire_manifest_child_v4($1::text::uuid,$2::text::uuid,$3::text::uuid,$4::text::uuid,$5,$6::text::uuid,$7,$8,$9,$10)",
                    &[&c.namespace, &c.owner, &root_hold.payload, &root_hold.reader, &(ordinal as i32), &reader,
                        &c.read_seconds, &(c.max_payload_bytes as i64), &(*size as i64), &&digest[..]], 1, 1024)?;
                let child_key = key.body_chunk(digest);
                if rows.is_empty() {
                    root_hold.check()?;
                    // The query filters both logical and stored sizes. A
                    // smaller reader cannot prove the descriptor is wrong.
                    if c.max_payload_bytes < codec::MAX_BYTES {
                        return Err(invalid("manifest child unavailable at local limit"));
                    }
                }
                let child_access: Arc<dyn Access> = Arc::new(ScopedAccess {
                    key: key.clone(),
                    source: access.clone(),
                });
                let mut chunk =
                    match self
                        .cache
                        .load_read(&child_key, child_access, reader, started, rows)?
                    {
                        Read::Hit(chunk) => chunk,
                        Read::Miss => return Err(corrupt("manifest child missing or corrupt")),
                        Read::Unavailable => return Err(invalid("manifest child unavailable")),
                    };
                chunk.with_bytes(|bytes| {
                    if bytes.len() != *size || hash(bytes)? != *digest {
                        return Err(corrupt("manifest child integrity mismatch"));
                    }
                    Ok(())
                })?;
                // The admitted root hold retains every referenced child, even
                // if the root retires mid-read. Keep one hold for the complete
                // result, not a destructor performing SQL for every chunk.
                drop(chunk.hold.take());
                chunks.push(chunk);
            }
            root.with_bytes(|_| Ok(()))?;
            // Move root only after the borrowing load closure has finished.
            Ok(CompleteArtifact {
                root: Payload {
                    data: root.data.clone(),
                    hold: root.hold.clone(),
                    access: access.clone(),
                    key: key.clone(),
                },
                chunks,
                size: total,
                kind,
            })
        };
        match load() {
            Ok(artifact) => Ok(Some(artifact)),
            Err(error) => {
                process::check_operation()?;
                access.check(key)?;
                if error.is::<Corrupt>()
                    && let Some(id) = root.identity()
                {
                    let _ = self.cache.invalidate(key, id);
                }
                Ok(None)
            }
        }
    }
}

fn encode(
    build: &BuildLease,
    kind: ArtifactKind,
    chunks: &[StagedChunk],
    body_limit: usize,
) -> Result<Vec<u8>> {
    let (limit, count) = kind.limits(body_limit);
    if chunks.len() > count {
        return Err(invalid("complete-artifact chunk count exceeded"));
    }
    let capacity = HEADER.len() + 5 + chunks.len() * 36 + BODY_AUTH.len() + 32;
    let mut bytes = Vec::with_capacity(capacity);
    bytes.extend_from_slice(HEADER);
    bytes.push(kind.code() as u8);
    bytes.extend_from_slice(&(chunks.len() as u32).to_be_bytes());
    let mut size = 0usize;
    for chunk in chunks {
        if chunk.root != build.key {
            return Err(invalid("chunk belongs to another artifact scope"));
        }
        size = size
            .checked_add(chunk.len())
            .filter(|total| *total <= limit)
            .ok_or_else(|| invalid("complete-artifact body limit exceeded"))?;
        if hash(&chunk.payload.data.bytes)? != chunk.digest {
            return Err(invalid("complete-artifact chunk mismatch"));
        }
        bytes.extend_from_slice(&(chunk.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&chunk.digest);
    }
    Ok(bytes)
}

fn manifest_bytes(bytes: &[u8], kind: ArtifactKind) -> Result<(&[u8], Option<&[u8; 32]>)> {
    let header = HEADER.len() + 5;
    if bytes.len() < header
        || !bytes.starts_with(HEADER)
        || bytes[HEADER.len()] != kind.code() as u8
    {
        return Err(invalid("unsupported complete-artifact manifest"));
    }
    let count = u32::from_be_bytes(bytes[HEADER.len() + 1..header].try_into()?) as usize;
    if count > kind.limits(MAX_COMPLETE_BODY_BYTES).1 {
        return Err(invalid("invalid complete-artifact manifest length"));
    }
    let length = header + count * 36;
    if bytes.len() == length {
        return Ok((bytes, None));
    }
    if kind == ArtifactKind::CompleteBody
        && bytes.len() == length + BODY_AUTH.len() + 32
        && &bytes[length..length + BODY_AUTH.len()] == BODY_AUTH
    {
        return Ok((
            &bytes[..length],
            Some(bytes[length + BODY_AUTH.len()..].try_into()?),
        ));
    }
    Err(invalid("invalid complete-artifact authentication envelope"))
}

struct Descriptor {
    specs: Vec<(usize, [u8; 32])>,
    total: usize,
}

// manifest_bytes has checked the exact length and kind-specific count. With
// at most 512 entries of at most 4 MiB each the sum also fits a 32-bit usize.
fn decode(manifest: &[u8]) -> Result<Descriptor> {
    let (entries, _) = manifest[HEADER.len() + 5..].as_chunks::<36>();
    let mut specs = Vec::with_capacity(entries.len());
    let mut total = 0usize;
    for entry in entries {
        let size = u32::from_be_bytes(entry[..4].try_into()?) as usize;
        if size == 0 || size > MAX_CHUNK_BYTES {
            return Err(invalid("invalid manifest chunk size"));
        }
        total += size;
        specs.push((size, entry[4..].try_into()?));
    }
    Ok(Descriptor { specs, total })
}

pub(super) struct ManifestCommit<'a> {
    build: &'a BuildLease,
    kind: ArtifactKind,
    chunks: &'a [StagedChunk],
    pub(super) checkpoint_payload: Option<&'a str>,
}
impl ManifestCommit<'_> {
    pub(super) fn commit(
        &self,
        cache: &DerivedCache,
        claim: &Claim,
        id: &str,
        inline: Option<&[u8]>,
    ) -> Result<Vec<tokio_postgres::Row>> {
        let c = &cache.inner.config;
        let ids: Vec<_> = self.chunks.iter().map(|chunk| chunk.id.as_str()).collect();
        let digests: Vec<_> = self
            .chunks
            .iter()
            .map(|chunk| chunk.digest.as_slice())
            .collect();
        let sizes: Vec<_> = self.chunks.iter().map(|chunk| chunk.len() as i64).collect();
        let sql = if self.checkpoint_payload.is_some() {
            "SELECT git_rs_cache.publish_checkpoint_v4($1::text::uuid,$2::text::uuid,$3,$4::text::uuid,$5,$6::text::uuid,$7,$8,$9,$10::text::uuid,$11,$12::text[],$13::bytea[],$14::bigint[],$15)"
        } else {
            "SELECT git_rs_cache.publish_manifest_v4($1::text::uuid,$2::text::uuid,$3,$4::text::uuid,$5,$6::text::uuid,$7,$8,$9,$10::text::uuid,$11,$12::text[],$13::bytea[],$14::bigint[],$15)"
        };
        cache.inner.pg.query(
            sql,
            &[
                &c.namespace,
                &c.owner,
                &&claim.key.hash[..],
                &claim.token,
                &claim.generation,
                &id,
                &inline,
                &c.ttl_seconds,
                &&self.build.key.hash[..],
                &self.build.token,
                &self.build.generation,
                &ids,
                &digests,
                &sizes,
                &self.kind.code(),
            ],
            1,
            64,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v1_descriptor_limits_are_specific_to_the_artifact_kind() {
        let digest = hash(&vec![0; MAX_CHUNK_BYTES]).unwrap();
        let descriptor = |kind: ArtifactKind, count: u32, size: u32| {
            let mut bytes = HEADER.to_vec();
            bytes.push(kind.code() as u8);
            bytes.extend_from_slice(&count.to_be_bytes());
            for _ in 0..count {
                bytes.extend_from_slice(&size.to_be_bytes());
                bytes.extend_from_slice(&digest);
            }
            manifest_bytes(&bytes, kind).and_then(|(manifest, _)| decode(manifest))
        };
        let chunk = MAX_CHUNK_BYTES as u32;
        let body = ArtifactKind::CompleteBody;
        let maximum = descriptor(body, 512, chunk).unwrap();
        assert_eq!(maximum.total, 2_147_483_648);
        assert_eq!(maximum.specs.last(), Some(&(MAX_CHUNK_BYTES, digest)));
        assert!(descriptor(body, 513, 1).is_err());
        assert!(descriptor(body, 512, chunk + 1).is_err());
        assert!(descriptor(body, 1, 0).is_err());
        for kind in [
            ArtifactKind::CompleteMappingBatch,
            ArtifactKind::CompleteCheckpoint,
        ] {
            assert_eq!(descriptor(kind, 64, chunk).unwrap().total, 268_435_456);
            assert!(descriptor(kind, 65, 1).is_err());
        }
    }
}
