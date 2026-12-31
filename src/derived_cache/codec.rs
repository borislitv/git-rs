//! Physical cache encoding only. Keys, descriptors and returned bytes stay logical.
//! Native work uses the owned dependency's safe estimator/header/streaming APIs.
//! Estimates are admission budgets, not allocator-enforced or process RSS limits.
use super::{
    hash,
    payload::{Budget, OwnedBytes, Reservation},
};
use crate::{Result, invalid, process};
use std::{error::Error, fmt, sync::Arc};

pub(super) const MAX_BYTES: usize = 8 * 1024 * 1024;
const MIN_COMPRESS_BYTES: usize = 4096;
const MIN_SAVED_BYTES: usize = 128;
pub(super) const STEP_BYTES: usize = 65536;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Encoding {
    Raw,
    Zstd,
}
impl Encoding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw-v1",
            Self::Zstd => "zstd-v1",
        }
    }
}

#[derive(Debug)]
pub(super) struct Corrupt(String);
impl fmt::Display for Corrupt {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&self.0)
    }
}
impl Error for Corrupt {}
// Only evidence about the stored representation permits shared invalidation.
// Allocation, cancellation and unclassified native errors stay local.
pub(super) fn corrupt(message: &str) -> Box<dyn Error + Send + Sync> {
    Box::new(Corrupt(message.into()))
}
fn metadata_error(message: &'static str) -> Box<dyn Error + Send + Sync> {
    corrupt(&format!("invalid cache encoding metadata: {message}"))
}

/// Per-ordinal read costs. Peak includes simultaneous wire, native and output
/// admission; only the retained capacity survives into the next ordinal.
#[derive(Clone, Copy, Debug)]
pub(super) struct ReadCost {
    pub retained: usize,
    pub peak: usize,
}

pub(super) fn wire_bytes(stored: usize) -> Result<usize> {
    stored
        .checked_mul(4)
        .and_then(|size| size.checked_add(65536))
        .ok_or_else(|| invalid("cache wire allocation overflow"))
}

fn read_peak(logical: usize, stored: usize, encoding: Encoding, external: bool) -> Result<usize> {
    let wire = wire_bytes(stored)?;
    if encoding == Encoding::Raw && external {
        // The object Vec transfers out of the wire reservation.
        return Ok(wire);
    }
    let output = OwnedBytes::allocation_bytes(logical)?;
    let native = match encoding {
        Encoding::Raw => 0,
        Encoding::Zstd => native::decoder_bytes()?,
    };
    wire.checked_add(output)
        .and_then(|size| size.checked_add(native))
        .ok_or_else(|| invalid("cache readback size overflow"))
}

/// Before staging the representation is unknown. Reject only if neither the
/// cheapest raw path nor even a one-byte compressed frame could fit.
pub(super) fn minimum_read_peak(logical: usize) -> Result<usize> {
    Ok(
        read_peak(logical, logical, Encoding::Raw, true)?.min(read_peak(
            logical,
            1,
            Encoding::Zstd,
            false,
        )?),
    )
}

pub(super) struct Metadata {
    pub encoding: Encoding,
    pub logical_size: usize,
    pub logical_digest: [u8; 32],
    pub stored_size: usize,
    pub stored_digest: [u8; 32],
}
impl Metadata {
    /// v4 SQL resolves nullable legacy raw physical fields before returning them.
    /// Validate again before allocating: database metadata is not source authority.
    pub fn parse(
        encoding: &str,
        logical_size: i64,
        logical_digest: &[u8],
        stored_size: i64,
        stored_digest: &[u8],
        limit: usize,
    ) -> Result<Self> {
        let encoding = match encoding {
            "raw-v1" => Encoding::Raw,
            "zstd-v1" => Encoding::Zstd,
            _ => return Err(metadata_error("unsupported encoding")),
        };
        let size = |value: i64| -> Result<usize> {
            let size = usize::try_from(value).map_err(|_| metadata_error("negative size"))?;
            if size > MAX_BYTES {
                return Err(metadata_error("size limit exceeded"));
            }
            if size > limit {
                return Err(invalid("local cache payload limit exceeded"));
            }
            Ok(size)
        };
        let metadata = Self {
            encoding,
            logical_size: size(logical_size)?,
            logical_digest: logical_digest
                .try_into()
                .map_err(|_| metadata_error("logical digest length"))?,
            stored_size: size(stored_size)?,
            stored_digest: stored_digest
                .try_into()
                .map_err(|_| metadata_error("stored digest length"))?,
        };
        if encoding == Encoding::Raw
            && (metadata.logical_size != metadata.stored_size
                || metadata.logical_digest != metadata.stored_digest)
        {
            return Err(metadata_error("raw physical identity differs"));
        }
        if encoding == Encoding::Zstd && metadata.stored_size == 0 {
            return Err(metadata_error("empty compressed frame"));
        }
        Ok(metadata)
    }

    pub fn read_cost(&self, external: bool) -> Result<ReadCost> {
        Ok(ReadCost {
            retained: self.logical_size,
            peak: read_peak(self.logical_size, self.stored_size, self.encoding, external)?,
        })
    }

    pub fn verify_stored(&self, bytes: &[u8]) -> Result<()> {
        if self.logical_size > MAX_BYTES || self.stored_size > MAX_BYTES {
            return Err(metadata_error("size limit exceeded"));
        }
        if bytes.len() != self.stored_size {
            return Err(corrupt("cache stored payload integrity mismatch"));
        }
        let digest = hash(bytes)?;
        if digest != self.stored_digest {
            return Err(corrupt("cache stored payload integrity mismatch"));
        }
        if self.encoding == Encoding::Raw
            && (bytes.len() != self.logical_size || digest != self.logical_digest)
        {
            return Err(corrupt("cache logical payload integrity mismatch"));
        }
        Ok(())
    }
}

enum PhysicalBytes<'a> {
    Raw(&'a [u8]),
    Compressed(OwnedBytes),
}
pub(super) struct EncodedPayload<'a> {
    pub metadata: Metadata,
    bytes: PhysicalBytes<'a>,
}
impl EncodedPayload<'_> {
    pub fn bytes(&self) -> &[u8] {
        match &self.bytes {
            PhysicalBytes::Raw(bytes) => bytes,
            PhysicalBytes::Compressed(owner) => &owner.bytes,
        }
    }
}

pub(super) fn encode<'a>(
    bytes: &'a [u8],
    budget: &Arc<Budget>,
    limit: usize,
) -> Result<EncodedPayload<'a>> {
    LogicalPayload::new(bytes, limit)?.encode(budget)
}

// Keep the digest tied to the immutable input that produced it. A chunk miss
// can publish the very bytes hashed for its key without another logical pass.
pub(super) struct LogicalPayload<'a> {
    bytes: &'a [u8],
    digest: [u8; 32],
}
impl<'a> LogicalPayload<'a> {
    pub fn new(bytes: &'a [u8], limit: usize) -> Result<Self> {
        process::check_operation()?;
        if bytes.len() > limit || bytes.len() > MAX_BYTES {
            return Err(invalid("artifact payload limit exceeded"));
        }
        Ok(Self {
            bytes,
            digest: hash(bytes)?,
        })
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn encode(self, budget: &Arc<Budget>) -> Result<EncodedPayload<'a>> {
        process::check_operation()?;
        let Self { bytes, digest } = self;
        let mut encoded = EncodedPayload {
            metadata: Metadata {
                encoding: Encoding::Raw,
                logical_size: bytes.len(),
                logical_digest: digest,
                stored_size: bytes.len(),
                stored_digest: digest,
            },
            bytes: PhysicalBytes::Raw(bytes),
        };
        if bytes.len() >= MIN_COMPRESS_BYTES {
            let saved = MIN_SAVED_BYTES.max(bytes.len().div_ceil(16));
            if let Some(owner) = native::encode(bytes, bytes.len() - saved, budget)? {
                encoded.metadata.encoding = Encoding::Zstd;
                encoded.metadata.stored_size = owner.bytes.len();
                encoded.metadata.stored_digest = hash(&owner.bytes)?;
                encoded.bytes = PhysicalBytes::Compressed(owner);
            }
        }
        process::check_operation()?;
        Ok(encoded)
    }
}

pub(super) enum Stored<'a> {
    Inline(&'a [u8]),
    Object(Vec<u8>, &'a mut Reservation),
}
impl Stored<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Inline(bytes) => bytes,
            Self::Object(bytes, _) => bytes,
        }
    }
}

/// A build pin needs verified identity, not another owner of the input.
/// Raw physical and logical identities are equal by Metadata::parse.
pub(super) fn verify(
    stored: Stored<'_>,
    metadata: &Metadata,
    budget: &Arc<Budget>,
) -> Result<ReadCost> {
    let mut cost = metadata.read_cost(matches!(&stored, Stored::Object(..)))?;
    match stored {
        raw @ Stored::Object(..) if metadata.encoding == Encoding::Raw => {
            cost.retained = retain(raw, metadata, budget)?.bytes.capacity();
        }
        other => {
            let bytes = other.bytes();
            metadata.verify_stored(bytes)?;
            if metadata.encoding == Encoding::Zstd {
                // Readback still budgets a distinct decoded owner per ordinal.
                native::decode(bytes, metadata, budget, native::Output::Scratch)?;
            }
        }
    }
    Ok(cost)
}

pub(super) fn retain(
    stored: Stored<'_>,
    metadata: &Metadata,
    budget: &Arc<Budget>,
) -> Result<OwnedBytes> {
    match stored {
        Stored::Object(bytes, wire) if metadata.encoding == Encoding::Raw => {
            metadata.verify_stored(&bytes)?;
            OwnedBytes::from_reserved(bytes, wire)
        }
        other => decode(other.bytes(), metadata, budget),
    }
}

/// PG passes a borrowed binary Row slice; no temporary compressed Vec is needed.
pub(super) fn decode(
    bytes: &[u8],
    metadata: &Metadata,
    budget: &Arc<Budget>,
) -> Result<OwnedBytes> {
    metadata.verify_stored(bytes)?;
    let owner = match metadata.encoding {
        Encoding::Raw => OwnedBytes::copy_from_slice(bytes, budget)?,
        Encoding::Zstd => native::decode(bytes, metadata, budget, native::Output::Retain)?,
    };
    process::check_operation()?;
    Ok(owner)
}

mod native {
    use super::*;
    use zstd_safe::{
        self, CCtx, CParameter, DCtx, DParameter, FrameHeaderStatus, FrameType, InBuffer, OutBuffer,
    };

    const LEVEL: i32 = 2;
    const WINDOW_LOG: u32 = 20;
    const WINDOW_BYTES: usize = 1 << WINDOW_LOG;
    // Coarse reservations for the fixed, single-threaded level-2 profile.
    // Requalify these envelopes at every preset or native version change.
    const ENCODER_BYTES: usize = 4 << 20;
    const DECODER_BYTES: usize = 2 << 20;
    // A fresh single-threaded context has a small number of native allocations
    // (context, workspace and streaming buffers), not one per input block. Admit
    // 16 conventional 4 KiB pages for allocator rounding/metadata, Rust context
    // state, counters and the overflow byte. This is accounting headroom, not a
    // bound on allocator arenas, retained pages or RSS. No contexts are pooled.
    const ACCOUNTING_HEADROOM: usize = 64 * 1024;

    fn native_result(value: zstd_safe::SafeResult) -> Result<usize> {
        value.map_err(|code| invalid(&format!("cache zstd: {}", zstd_safe::get_error_name(code))))
    }

    fn charge(estimate: usize) -> Result<usize> {
        estimate
            .checked_add(ACCOUNTING_HEADROOM)
            .ok_or_else(|| invalid("cache zstd native admission overflow"))
    }

    pub(super) fn decoder_bytes() -> Result<usize> {
        charge(DECODER_BYTES)
    }

    fn check_context(actual: usize, estimate: usize) -> Result<()> {
        if actual > estimate {
            return Err(invalid(
                "cache zstd context exceeded admitted native estimate",
            ));
        }
        process::check_operation()
    }

    // Strict framing applies only after explicit zstd-v1 metadata dispatch.
    // Header parsing allocates no native context and examines at most 18 bytes.
    fn check_header(bytes: &[u8], logical_size: usize) -> Result<()> {
        process::check_operation()?;
        const MAX_HEADER: usize = 18; // RFC 8878: magic + at most 14 header bytes
        let header = match zstd_safe::get_frame_header(&bytes[..bytes.len().min(MAX_HEADER)]) {
            Ok(FrameHeaderStatus::Complete(header)) => header,
            Ok(FrameHeaderStatus::Incomplete { .. }) => {
                return Err(corrupt("cache zstd truncated frame header"));
            }
            Err(code) => {
                return Err(corrupt(&format!(
                    "cache zstd frame header: {}",
                    zstd_safe::get_error_name(code),
                )));
            }
        };
        if header.frameType != FrameType::ZSTD_frame
            || header.frameContentSize != u64::try_from(logical_size)?
            || header.windowSize > u64::try_from(WINDOW_BYTES)?
            || header.dictID != 0
            || header.checksumFlag != 1
        {
            return Err(corrupt("cache zstd unsupported frame profile"));
        }
        Ok(())
    }

    // Capacity is fully admitted up front. Initialize only the next bounded
    // output window, not the entire worst-case compression candidate.
    fn window(owner: &mut OwnedBytes, start: usize, end: usize) -> &mut [u8] {
        debug_assert!(end <= owner.bytes.capacity());
        owner.bytes.resize(end, 0);
        &mut owner.bytes[start..end]
    }

    pub(super) fn encode(
        bytes: &[u8],
        stored_limit: usize,
        budget: &Arc<Budget>,
    ) -> Result<Option<OwnedBytes>> {
        process::check_operation()?;
        let estimate = ENCODER_BYTES;
        let _native = budget.reserve(charge(estimate)?)?;
        let mut candidate = OwnedBytes::with_capacity(stored_limit, budget)?;
        // Declaration/drop order matters: context and candidate die before the
        // native admission is refunded, including on errors/cancellation.
        let mut context = CCtx::try_create()
            .ok_or_else(|| invalid("cache zstd compression context allocation failed"))?;
        check_context(context.sizeof(), estimate)?;
        for parameter in [
            CParameter::CompressionLevel(LEVEL),
            CParameter::WindowLog(WINDOW_LOG),
            CParameter::NbWorkers(0),
            CParameter::EnableLongDistanceMatching(false),
            CParameter::ChecksumFlag(true),
            CParameter::ContentSizeFlag(true),
        ] {
            let result = context.set_parameter(parameter);
            check_context(context.sizeof(), estimate)?;
            native_result(result)?;
        }
        let result = context.set_pledged_src_size(Some(u64::try_from(bytes.len())?));
        check_context(context.sizeof(), estimate)?;
        native_result(result)?;

        let mut consumed = 0usize;
        let mut written = 0usize;
        while consumed < bytes.len() {
            process::check_operation()?;
            if written == stored_limit {
                return Ok(None);
            }
            let input_end = (consumed + STEP_BYTES).min(bytes.len());
            let output_end = (written + STEP_BYTES).min(stored_limit);
            let (read, produced) = {
                let mut input = InBuffer {
                    src: &bytes[consumed..input_end],
                    pos: 0,
                };
                let mut output = OutBuffer::around(window(&mut candidate, written, output_end));
                let result = context.compress_stream(&mut output, &mut input);
                check_context(context.sizeof(), estimate)?;
                native_result(result)?;
                (input.pos, output.pos())
            };
            if read == 0 && produced == 0 {
                return Err(invalid("cache zstd compressor made no progress"));
            }
            consumed = consumed
                .checked_add(read)
                .filter(|size| *size <= bytes.len())
                .ok_or_else(|| invalid("cache zstd consumed input overflow"))?;
            written = written
                .checked_add(produced)
                .filter(|size| *size <= stored_limit)
                .ok_or_else(|| invalid("cache zstd stored output overflow"))?;
        }
        loop {
            process::check_operation()?;
            if written == stored_limit {
                return Ok(None);
            }
            let output_end = (written + STEP_BYTES).min(stored_limit);
            let (remaining, produced) = {
                let mut output = OutBuffer::around(window(&mut candidate, written, output_end));
                let result = context.end_stream(&mut output);
                check_context(context.sizeof(), estimate)?;
                (native_result(result)?, output.pos())
            };
            written = written
                .checked_add(produced)
                .filter(|size| *size <= stored_limit)
                .ok_or_else(|| invalid("cache zstd stored output overflow"))?;
            if remaining == 0 {
                candidate.bytes.truncate(written);
                check_header(&candidate.bytes, bytes.len())?;
                return Ok(Some(candidate));
            }
            if produced == 0 {
                return Err(invalid("cache zstd frame finish made no progress"));
            }
        }
    }

    pub(super) enum Output {
        Retain,
        Scratch,
    }

    pub(super) fn decode(
        bytes: &[u8],
        metadata: &Metadata,
        budget: &Arc<Budget>,
        output: Output,
    ) -> Result<OwnedBytes> {
        let logical_size = metadata.logical_size;
        // In particular, WindowLogMax alone does not reject an oversized declared
        // window when native zstd takes its complete-frame shortcut.
        check_header(bytes, logical_size)?;
        let estimate = DECODER_BYTES;
        let _native = budget.reserve(decoder_bytes()?)?;
        let capacity = match output {
            Output::Retain => logical_size,
            Output::Scratch => logical_size.min(STEP_BYTES),
        };
        let mut owner = OwnedBytes::with_capacity(capacity, budget)?;
        let mut digest = openssl::sha::Sha256::new();
        let mut context = DCtx::try_create()
            .ok_or_else(|| invalid("cache zstd decompression context allocation failed"))?;
        check_context(context.sizeof(), estimate)?;
        let result = context.set_parameter(DParameter::WindowLogMax(WINDOW_LOG));
        check_context(context.sizeof(), estimate)?;
        native_result(result)?;
        let mut consumed = 0usize;
        let mut written = 0usize;
        let mut overflow = [0u8; 1];
        loop {
            process::check_operation()?;
            let input_end = (consumed + STEP_BYTES).min(bytes.len());
            let at_limit = written == logical_size;
            let (remaining, read, produced) = {
                let mut input = InBuffer {
                    src: &bytes[consumed..input_end],
                    pos: 0,
                };
                // At the exact output cap, still let the decoder consume a
                // footer/checksum. A single extra byte proves output overflow.
                let target = if at_limit {
                    &mut overflow[..]
                } else {
                    let start = match output {
                        Output::Retain => written,
                        Output::Scratch => 0,
                    };
                    window(
                        &mut owner,
                        start,
                        start + STEP_BYTES.min(logical_size - written),
                    )
                };
                let (remaining, produced) = {
                    let mut out = OutBuffer::around(&mut *target);
                    let result = context.decompress_stream(&mut out, &mut input);
                    check_context(context.sizeof(), estimate)?;
                    (native_result(result)?, out.pos())
                };
                digest.update(&target[..produced]);
                (remaining, input.pos, produced)
            };
            if at_limit && produced != 0 {
                return Err(corrupt("cache zstd decoded output limit exceeded"));
            }
            consumed = consumed
                .checked_add(read)
                .filter(|size| *size <= bytes.len())
                .ok_or_else(|| invalid("cache zstd consumed input overflow"))?;
            written = written
                .checked_add(produced)
                .filter(|size| *size <= logical_size)
                .ok_or_else(|| corrupt("cache zstd decoded output limit exceeded"))?;
            if remaining == 0 {
                if consumed != bytes.len() || written != logical_size {
                    return Err(corrupt(
                        "cache zstd trailing bytes or decoded size mismatch",
                    ));
                }
                process::check_operation()?;
                if digest.finish() != metadata.logical_digest {
                    return Err(corrupt("cache logical payload integrity mismatch"));
                }
                return Ok(owner);
            }
            if read == 0 && produced == 0 {
                return Err(corrupt(if consumed == bytes.len() {
                    "cache zstd truncated frame"
                } else {
                    "cache zstd decoder made no progress"
                }));
            }
        }
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
