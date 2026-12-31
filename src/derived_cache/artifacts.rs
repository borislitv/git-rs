//! Complete, bounded artifacts. A checkpoint is reusable completed work, not a
//! serialized suspended blame traversal or a claim that the core can resume it.
use super::{
    Access, ArtifactKey, BuildLease, CacheConfig, Claim, Coordinator, Corrupt, DerivedCache,
    OwnedBytes, Payload, Publication, Read, codec, config, corrupt,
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

struct ScopedAccess<'a> {
    key: &'a ArtifactKey,
    source: &'a dyn Access,
}
impl Access for ScopedAccess<'_> {
    fn check(&self, _: &ArtifactKey) -> Result<()> {
        self.source.check(self.key)
    }
}

/// Immutable identity of a fully verified child. The build pin, not a local
/// copy or read hold, protects it until the fenced manifest transaction.
pub struct StagedChunk {
    size: usize,
    read_cost: codec::ReadCost,
    id: String,
    root: Arc<ArtifactKey>,
    digest: [u8; 32],
}
impl StagedChunk {
    pub fn len(&self) -> usize {
        self.size
    }
    pub fn is_empty(&self) -> bool {
        self.size == 0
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
    root_digest: [u8; 32],
    chunks: Vec<OwnedBytes>,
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
                .map(|chunk| chunk.bytes.as_slice())
                .collect();
            consume(&slices)
        })
    }
}

// Use the actual fixed-width staging layout, not a reader's maximum envelope.
// The root and all decoded children coexist; even the final fetch needs wire
// headroom. Transient reservations and the compression ratio are not predictable.
fn body_fits(config: &CacheConfig, size: usize) -> bool {
    if size > MAX_COMPLETE_BODY_BYTES || size.min(MAX_CHUNK_BYTES) > config.max_payload_bytes {
        return false;
    }
    let root = HEADER.len() + 5 + size.div_ceil(MAX_CHUNK_BYTES) * 36;
    if root > config.max_payload_bytes || size + root > config.memory_bytes {
        return false;
    }
    // Equal-width reads have the same minimum peak and decreasing headroom.
    // The short tail can fit even when the last full chunk cannot.
    let tail = size % MAX_CHUNK_BYTES;
    let full = size - tail;
    let fits = |offset, bytes| {
        codec::minimum_read_peak(bytes)
            .is_ok_and(|peak| peak <= config.memory_bytes - root - offset)
    };
    (full == 0 || fits(full - MAX_CHUNK_BYTES, MAX_CHUNK_BYTES)) && (tail == 0 || fits(full, tail))
}

fn check_readback(
    memory: usize,
    root: codec::ReadCost,
    children: impl Iterator<Item = codec::ReadCost>,
) -> Result<()> {
    let mut remaining = memory;
    for cost in std::iter::once(root).chain(children) {
        if cost.peak > remaining {
            return Err(invalid("complete artifact exceeds cache readback RAM"));
        }
        remaining -= cost.retained;
    }
    Ok(())
}

impl BlameArtifacts {
    pub fn new(cache: &DerivedCache) -> Self {
        Self {
            cache: cache.clone(),
            body_limit: MAX_BODY_BYTES,
        }
    }

    pub(crate) fn for_staging(cache: &DerivedCache, size: usize) -> Option<Self> {
        body_fits(&cache.inner.config, size).then(|| Self::new(cache).with_body_limit(size))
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
        let c = &self.cache.inner.config;
        if bytes.is_empty() || bytes.len() > MAX_CHUNK_BYTES.min(c.max_payload_bytes) {
            return Err(invalid("invalid complete-artifact chunk size"));
        }
        build.check_authority()?;
        let input = codec::LogicalPayload::new(bytes, c.max_payload_bytes)?;
        let digest = input.digest();
        let key = build.key.body_chunk(&digest);
        let access = ScopedAccess {
            key: build.key(),
            source: build.access.as_ref(),
        };
        let read = || self.cache.read(&key, &access, codec::verify);
        let verified = match read()? {
            Read::Hit(verified) => verified,
            Read::Unavailable => return Ok(None),
            Read::Miss => {
                let Some(claim) = build.claim_payload(&self.cache, &key)? else {
                    return Ok(None);
                };
                let published = Coordinator::with_renewal(&self.cache, &claim, || {
                    build.check_authority()?;
                    self.cache
                        .publish_inner(&claim, &access, Publication::Chunk(input))
                })?;
                if !published {
                    return Ok(None);
                }
                let Read::Hit(verified) = read()? else {
                    return Ok(None);
                };
                verified
            }
        };
        if verified.size != bytes.len() || verified.digest != digest {
            return Err(invalid("content-addressed chunk mismatch"));
        }
        build.check_local()?;
        // The source check may have blocked. Reconfirm this child's hold
        // before transferring its identity to the durable pin.
        verified.hold.check()?;
        let id = verified.hold.payload.clone();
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
        drop(verified.hold);
        build.check_local()?;
        Ok(Some(StagedChunk {
            size: bytes.len(),
            read_cost: verified.data,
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

    // Do this before claiming the root job, including checkpoint replacement.
    // The verified children may be shared or repeated, but every ordinal owns
    // its own decoded allocation when the complete result is read.
    fn prepare_root<'a>(
        &self,
        bytes: &'a [u8],
        chunks: &[StagedChunk],
    ) -> Result<codec::EncodedPayload<'a>> {
        let c = &self.cache.inner.config;
        let root = codec::encode(bytes, &self.cache.inner.budget, c.max_payload_bytes)?;
        let external = root.metadata.stored_size > c.inline_bytes;
        check_readback(
            c.memory_bytes,
            root.metadata.read_cost(external)?,
            chunks.iter().map(|chunk| chunk.read_cost),
        )?;
        Ok(root)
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
        let root = self.prepare_root(&bytes, chunks)?;
        let Some(claim) = build.claim_payload(&self.cache, &build.key)? else {
            return Ok(false);
        };
        let manifest = ManifestCommit {
            root,
            build,
            kind,
            chunks,
            checkpoint_payload: None,
        };
        Coordinator::with_renewal(&self.cache, &claim, || {
            self.cache.publish_inner(
                &claim,
                build.access.as_ref(),
                Publication::Manifest(&manifest),
            )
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
            version.namespace != self.cache.inner.config.namespace || &version.key != build.key()
        }) {
            return Err(invalid("checkpoint version belongs to another scope"));
        }
        let bytes = encode(
            build,
            ArtifactKind::CompleteCheckpoint,
            chunks,
            self.body_limit,
        )?;
        let root = self.prepare_root(&bytes, chunks)?;
        let Some(claim) = build.claim_checkpoint(
            &self.cache,
            expected.map(|version| (version.payload.as_str(), version.digest.as_slice())),
        )?
        else {
            return Ok(None);
        };
        let payload = config::identifier()?;
        let digest = root.metadata.logical_digest;
        let manifest = ManifestCommit {
            root,
            build,
            kind: ArtifactKind::CompleteCheckpoint,
            chunks,
            checkpoint_payload: Some(&payload),
        };
        let published = Coordinator::with_renewal(&self.cache, &claim, || {
            self.cache.publish_inner(
                &claim,
                build.access.as_ref(),
                Publication::Manifest(&manifest),
            )
        })?;
        drop(manifest);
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
            key: build.key().clone(),
            payload,
            digest,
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
        let digest = artifact.root_digest;
        let c = &self.cache.inner.config;
        let rows = self.cache.inner.pg.query(
            "SELECT generation FROM git_rs_cache.payloads WHERE namespace=$1::text::uuid AND id=$2::text::uuid AND key_hash=$3 AND digest=$4",
            &[&c.namespace, &payload, &&key.hash[..], &&digest[..]], 1, 64)?;
        let generation = rows
            .first()
            .ok_or_else(|| invalid("checkpoint identity absent"))?
            .try_get(0)?;
        artifact.root.check()?;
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
        let Read::Hit(verified) = self.cache.read(key, access.as_ref(), codec::retain)? else {
            return Ok(None);
        };
        let root_digest = verified.digest;
        let root = verified.into_payload(key, access.clone());
        let load = || -> Result<Option<(Vec<OwnedBytes>, usize)>> {
            let Some(descriptor) = root.with_bytes(|bytes| {
                if bytes.starts_with(HEADER)
                    && bytes
                        .get(HEADER.len())
                        .is_some_and(|code| (1..=3).contains(code) && *code != kind.code() as u8)
                {
                    return Ok(None);
                }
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
                decode(manifest)
                    .map(Some)
                    .map_err(|_| corrupt("invalid complete-artifact descriptor"))
            })?
            else {
                return Ok(None);
            };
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
            let child_access = ScopedAccess {
                key,
                source: access.as_ref(),
            };
            for (ordinal, (size, digest)) in specs.iter().enumerate() {
                root_hold.check_local()?;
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
                let chunk = match self.cache.load_read(
                    &child_key,
                    &child_access,
                    reader,
                    started,
                    rows,
                    codec::retain,
                )? {
                    Read::Hit(chunk) => chunk,
                    Read::Miss => return Err(corrupt("manifest child missing or corrupt")),
                    Read::Unavailable => return Err(invalid("manifest child unavailable")),
                };
                // load_read has verified the logical bytes inside source/hold
                // fences. Bind that exact identity to the ordered manifest.
                if chunk.size != *size || chunk.digest != *digest {
                    return Err(corrupt("manifest child integrity mismatch"));
                }
                // Recheck after the source fence before handing the verified
                // bytes to the root, whose hold also covers retired roots.
                chunk.hold.check()?;
                drop(chunk.hold);
                chunks.push(chunk.data);
            }
            root.check()?;
            Ok(Some((chunks, total)))
        };
        match load() {
            Ok(Some((chunks, size))) => Ok(Some(CompleteArtifact {
                root,
                root_digest,
                chunks,
                size,
                kind,
            })),
            Ok(None) => Ok(None),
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
        build.check_local()?;
        if chunk.root != build.key {
            return Err(invalid("chunk belongs to another artifact scope"));
        }
        size = size
            .checked_add(chunk.len())
            .filter(|total| *total <= limit)
            .ok_or_else(|| invalid("complete-artifact body limit exceeded"))?;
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
    pub(super) root: codec::EncodedPayload<'a>,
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
    fn pin_verification_needs_no_raw_copy_and_rejects_repaired_storage_only() {
        use super::super::payload::Budget;

        let bytes = b"raw pin";
        let budget = Budget::new(0);
        let mut metadata = codec::encode(bytes, &budget, codec::MAX_BYTES)
            .unwrap()
            .metadata;
        let verify = |metadata: &codec::Metadata| {
            codec::verify(codec::Stored::Inline(bytes), metadata, &budget)
        };
        verify(&metadata).unwrap();
        metadata.logical_digest = [0; 32];
        assert!(verify(&metadata).unwrap_err().is::<Corrupt>());

        let budget = Budget::new(8 << 20);
        let input = [0x33; 8192];
        let mut encoded = codec::encode(&input, &budget, codec::MAX_BYTES).unwrap();
        assert_eq!(encoded.metadata.encoding, codec::Encoding::Zstd);
        encoded.metadata.logical_digest = [0; 32];
        let result = codec::verify(
            codec::Stored::Inline(encoded.bytes()),
            &encoded.metadata,
            &budget,
        );
        assert!(result.unwrap_err().is::<Corrupt>());
        drop(encoded);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn compressed_pin_checks_the_entire_frame_with_bounded_scratch() {
        use super::super::payload::Budget;

        let mut input = vec![0x33; MAX_CHUNK_BYTES - 1];
        let other_digest = openssl::sha::sha256(&input);
        *input.last_mut().unwrap() ^= 1;
        let writer = Budget::new(16 << 20);
        let mut encoded = codec::encode(&input, &writer, MAX_CHUNK_BYTES).unwrap();
        assert_eq!(encoded.metadata.encoding, codec::Encoding::Zstd);
        // Enough to verify, but not to retain the decoded chunk.
        let budget = Budget::new(3 << 20);
        let verify = |encoded: &codec::EncodedPayload<'_>| {
            codec::verify(
                codec::Stored::Inline(encoded.bytes()),
                &encoded.metadata,
                &budget,
            )
        };
        let cost = verify(&encoded).unwrap();
        assert_eq!(cost.retained, input.len());
        assert!(cost.peak > input.len());
        assert_eq!(budget.used(), 0);

        // The other payload differs only in the final partial window.
        encoded.metadata.logical_digest = other_digest;
        assert!(verify(&encoded).unwrap_err().is::<Corrupt>());
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn raw_readback_only_transfers_the_wire_allocation_for_objects() {
        use super::super::payload::Budget;

        let memory = 72 << 10;
        let budget = Budget::new(memory);
        let raw = codec::encode(&[7; 1024], &budget, 1024).unwrap().metadata;
        let external = raw.read_cost(true).unwrap();
        let inline = raw.read_cost(false).unwrap();
        assert!(check_readback(memory, external, std::iter::repeat_n(external, 3)).is_ok());
        assert!(check_readback(memory, inline, std::iter::repeat_n(inline, 3)).is_err());
    }

    #[test]
    fn readback_requires_the_root_and_all_prior_ordinals_during_decode() {
        use super::super::payload::Budget;

        let memory = 25 << 20;
        let budget = Budget::new(memory);
        let input = vec![0; MAX_CHUNK_BYTES];
        let encoded = codec::encode(&input, &budget, MAX_CHUNK_BYTES).unwrap();
        assert_eq!(encoded.metadata.encoding, codec::Encoding::Zstd);
        let cost = codec::verify(
            codec::Stored::Inline(encoded.bytes()),
            &encoded.metadata,
            &budget,
        )
        .unwrap();
        drop(encoded);
        assert_eq!(budget.used(), 0);

        let descriptor = [0; 256];
        let root = codec::encode(&descriptor, &budget, MAX_CHUNK_BYTES)
            .unwrap()
            .metadata
            .read_cost(false)
            .unwrap();
        let children = |count| std::iter::repeat_n(cost, count);
        assert!(check_readback(memory, root, children(5)).is_ok());
        assert!(check_readback(memory, root, children(6)).is_err());

        let threshold = descriptor.len() + 5 * input.len() + cost.peak;
        assert!(check_readback(threshold - 1, root, children(6)).is_err());
        assert!(check_readback(threshold, root, children(6)).is_ok());
    }

    #[test]
    fn staging_rejects_unreadable_bodies_not_large_reader_envelopes() {
        let mut config = CacheConfig::new(
            "00000000-0000-0000-0000-000000000001".into(),
            "00000000-0000-0000-0000-000000000002".into(),
        );
        config.memory_bytes = 64 << 20;
        assert!(body_fits(&config, 0));
        assert!(body_fits(&config, MAX_CHUNK_BYTES + 1));
        assert!(!body_fits(&config, config.memory_bytes));
        assert!(!body_fits(&config, 80 << 20));
        config.max_payload_bytes = MAX_CHUNK_BYTES;
        config.memory_bytes = 25 << 20;
        assert!(body_fits(&config, 5 * MAX_CHUNK_BYTES));
        assert!(!body_fits(&config, 6 * MAX_CHUNK_BYTES));
        assert!(!body_fits(&config, 6 * MAX_CHUNK_BYTES + 1));
        config.max_payload_bytes = 1024;
        config.inline_bytes = 1024;
        assert!(body_fits(&config, 1024));
        assert!(!body_fits(&config, 1025));
    }

    #[test]
    fn v1_descriptor_limits_are_specific_to_the_artifact_kind() {
        let digest = super::super::hash(&vec![0; MAX_CHUNK_BYTES]).unwrap();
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
