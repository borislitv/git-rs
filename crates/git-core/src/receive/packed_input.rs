//! Bounded physical reads for the receive forest, including entries crossing
//! range boundaries. The application authenticates every block before use.
use super::{Control, QUANTUM, Result, invalid};
use std::ops::Range;

/// A fixed pack identity. Implementations must reject short or changed ranges,
/// including on repeated and concurrent reads, and charge their own buffers.
pub trait PackRanges: Sync {
    fn size(&self) -> u64;
    fn read_exact(&self, offset: u64, out: &mut [u8], control: &Control) -> Result<()>;
}

#[derive(Clone, Copy)]
pub(super) enum Input<'a> {
    Memory(&'a [u8]),
    Staged(&'a dyn PackRanges),
}

/// Each admitted decoder or lane owns one reusable codec workspace.
pub(super) enum Inflater {
    Memory(gix_zlib::Inflate),
    Ranges(gix_zlib::Decompress),
}

impl Inflater {
    pub(super) fn new(input: Input<'_>) -> Self {
        match input {
            Input::Memory(_) => Self::Memory(Default::default()),
            Input::Staged(_) => Self::Ranges(Default::default()),
        }
    }

    pub(super) fn memory(&mut self) -> Result<&mut gix_zlib::Inflate> {
        match self {
            Self::Memory(codec) => Ok(codec),
            Self::Ranges(_) => Err(invalid("contiguous decoder required")),
        }
    }
}

impl Input<'_> {
    pub(super) fn read_exact(self, offset: usize, out: &mut [u8], control: &Control) -> Result<()> {
        control.check()?;
        match self {
            Self::Memory(bytes) => {
                let data = bytes
                    .get(offset..)
                    .and_then(|b| b.get(..out.len()))
                    .ok_or_else(|| invalid("truncated pack range"))?;
                out.copy_from_slice(data);
                Ok(())
            }
            Self::Staged(source) => source.read_exact(offset as u64, out, control),
        }
    }

    pub(super) fn visit(
        self,
        range: Range<usize>,
        control: &Control,
        mut update: impl FnMut(&[u8]),
    ) -> Result<()> {
        if let Self::Memory(bytes) = self {
            for chunk in bytes[range].chunks(QUANTUM) {
                control.check()?;
                update(chunk);
            }
        } else {
            let mut chunk = [0; QUANTUM];
            for offset in range.clone().step_by(QUANTUM) {
                let n = QUANTUM.min(range.end - offset);
                self.read_exact(offset, &mut chunk[..n], control)?;
                update(&chunk[..n]);
            }
        }
        Ok(())
    }

    /// Read exactly one zlib stream, never more than one quantum of either
    /// compressed or expanded data between cancellation checks. Once the
    /// declared size is reached, still require the zlib end marker and checksum.
    pub(super) fn inflate(
        self,
        codec: &mut gix_zlib::Decompress,
        range: Range<usize>,
        out: &mut [u8],
        control: &Control,
        mut crc: Option<&mut crc32fast::Hasher>,
        mut poll: impl FnMut() -> Result<()>,
    ) -> Result<usize> {
        codec.reset();
        let mut chunk = [0; QUANTUM];
        let (mut cursor, mut have) = (0, 0);
        loop {
            poll()?;
            let consumed = usize::try_from(codec.total_in())?;
            let written = usize::try_from(codec.total_out())?;
            if cursor == have && consumed < range.len() {
                // Avoid reading 32 KiB ahead for every small tree and commit.
                have = (range.len() - consumed).min(if consumed == 0 { 512 } else { QUANTUM });
                self.read_exact(range.start + consumed, &mut chunk[..have], control)?;
                cursor = 0;
            }
            let mut overflow = [0];
            let dst = if written == out.len() {
                &mut overflow[..]
            } else {
                let n = (out.len() - written).min(QUANTUM);
                &mut out[written..written + n]
            };
            let status =
                codec.decompress(&chunk[cursor..have], dst, gix_zlib::FlushDecompress::None)?;
            control.check()?;
            let next = usize::try_from(codec.total_in())?;
            let produced = usize::try_from(codec.total_out())?;
            if produced > out.len() {
                return Err(invalid("pack stream exceeds declared entry size"));
            }
            // Count the final zlib bytes, but not lookahead into the next
            // entry. A second pass here would reload evicted range pages.
            let used = next - consumed;
            if let Some(crc) = crc.as_mut() {
                crc.update(&chunk[cursor..cursor + used]);
            }
            cursor += used;
            if status == gix_zlib::Status::StreamEnd {
                if produced != out.len() {
                    return Err(invalid("short pack entry"));
                }
                return Ok(next);
            }
            if next == consumed && produced == written {
                return Err(invalid("truncated pack stream"));
            }
        }
    }
}
