//! A projection of the sealed NativeRootV1 answer or verified linear index.
use crate::{Result, blame, invalid};
use flate2::{Compression, write::GzEncoder};
use openssl::sha::Sha256;
use std::{
    collections::BTreeMap,
    io::{self, Write},
};

const MEDIA: &str = "application/vnd.git-rs.blame-groups-v1+gzip";

#[derive(Clone, Copy)]
pub(super) struct Selection {
    first: u32,
    last: u32,
}

impl Selection {
    pub(super) fn query(self, query: &blame::Request) -> blame::Request {
        query.for_groups(self.first, self.last)
    }
    pub fn parse(headers: &BTreeMap<String, String>) -> Result<Option<Self>> {
        if !headers.get("accept").is_some_and(|v| v == MEDIA) {
            return Ok(None);
        }
        let (first, last) = match headers.get("x-git-rs-lines") {
            None => (1, u32::MAX),
            Some(value) => {
                let (a, b) = value
                    .split_once('-')
                    .ok_or_else(|| invalid("invalid blame range"))?;
                (a.parse::<u32>()?, b.parse::<u32>()?)
            }
        };
        if first == 0 || first > last {
            return Err(invalid("invalid blame range"));
        }
        Ok(Some(Self { first, last }))
    }
}

pub(super) fn send(
    stream: &mut impl Write,
    body: &blame::CompleteResponse,
    selection: Selection,
    query: &blame::Request,
) -> Result<()> {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {MEDIA}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n"
    )?;
    let mut groups = Groups::new(stream, selection, &query.commit().hex(), query.path());
    if let Some((headers, digest)) = body.resident_groups() {
        for part in headers.chunks(32 * 1024) {
            crate::process::check_operation()?;
            groups.out.write_all(part)?;
        }
        body.check()?;
        groups.complete(digest)?;
        return body.check();
    }
    if let Some(index) = body.groups() {
        for chunk in index.headers() {
            crate::process::check_operation()?;
            groups.out.write_all(chunk)?;
        }
        for bytes in index.blob().chunks(32 * 1024) {
            crate::process::check_operation()?;
            groups.digest.update(bytes);
        }
        if !index.blob().is_empty() && !index.blob().ends_with(b"\n") {
            groups.digest.update(b"\n");
        }
    } else {
        body.write_to(&mut groups)?;
    }
    // Never emit the completion record if the source, cache or producer
    // failed the final consumption check (even if gzip finalizes on drop).
    body.check()?;
    groups.finish()?;
    body.check()
}

enum Part {
    Header,
    Metadata,
    Content,
}

struct Groups<W: Write> {
    out: GzEncoder<W>,
    selection: Selection,
    digest: Sha256,
    header: Vec<u8>,
    part: Part,
    line_start: bool,
    emit: bool,
}

impl<W: Write> Groups<W> {
    fn new(out: W, selection: Selection, commit: &str, path: &[u8]) -> Self {
        let mut digest = Sha256::new();
        digest.update(commit.as_bytes());
        digest.update(path);
        digest.update(&[0]);
        Self {
            out: GzEncoder::new(out, Compression::fast()),
            selection,
            digest,
            header: Vec::with_capacity(96),
            part: Part::Header,
            line_start: true,
            emit: false,
        }
    }

    fn header(&mut self) -> io::Result<()> {
        let err = || io::Error::other("invalid sealed blame header");
        let mut fields = std::str::from_utf8(&self.header)
            .map_err(|_| err())?
            .split_ascii_whitespace();
        let start = fields
            .nth(2)
            .and_then(|f| f.parse::<u32>().ok())
            .ok_or_else(err)?;
        // Only the first line in each native group has a count. Its metadata
        // (including previous and filename) applies to that entire run.
        self.emit = if let Some(count) = fields.next() {
            let count = count.parse::<u32>().map_err(|_| err())?;
            start <= self.selection.last && start.saturating_add(count) > self.selection.first
        } else {
            false
        };
        if self.emit {
            self.out.write_all(&self.header)?;
        }
        self.header.clear();
        self.part = Part::Metadata;
        Ok(())
    }

    fn finish(self) -> io::Result<()> {
        if !matches!(self.part, Part::Header) || !self.header.is_empty() {
            return Err(io::Error::other("incomplete sealed blame"));
        }
        let digest = self.digest.clone().finish();
        self.complete(digest)
    }

    fn complete(mut self, digest: [u8; 32]) -> io::Result<()> {
        self.out.write_all(b"end\n")?;
        self.out.write_all(&digest)?;
        self.out.finish()?.flush()
    }
}

impl<W: Write> Write for Groups<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        for mut bytes in buf.split_inclusive(|b| *b == b'\n') {
            let end = bytes.ends_with(b"\n");
            if matches!(self.part, Part::Metadata) && self.line_start && bytes.starts_with(b"\t") {
                self.part = Part::Content;
                bytes = &bytes[1..];
            }
            match self.part {
                Part::Header => {
                    if self.header.len() + bytes.len() > 96 {
                        return Err(io::Error::other("oversized blame header"));
                    }
                    self.header.extend_from_slice(bytes);
                    if end {
                        self.header()?;
                    }
                }
                Part::Metadata => {
                    if self.emit {
                        self.out.write_all(bytes)?;
                    }
                }
                Part::Content => {
                    self.digest.update(bytes);
                    if end {
                        self.part = Part::Header;
                    }
                }
            }
            self.line_start = end;
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn groups_cross_chunks_and_ranges_keep_original_line_numbers() -> io::Result<()> {
        let header = "abcdefabcdefabcdefabcdefabcdefabcdefabcd";
        let meta = "author Test\nfilename f\n";
        let data = format!(
            "{header} 1 1 1\n{meta}\told\n{header} 9 2 2\n{meta}\t\tline\n{header} 10 3\n{meta}\t\n"
        );
        for size in [1, 2, 41, data.len()] {
            let mut out = Vec::new();
            let mut groups = Groups::new(&mut out, Selection { first: 3, last: 3 }, header, b"f");
            for chunk in data.as_bytes().chunks(size) {
                groups.write_all(chunk)?;
            }
            groups.finish()?;
            let mut plain = Vec::new();
            flate2::read::GzDecoder::new(&out[..]).read_to_end(&mut plain)?;
            let expected = format!("{header} 9 2 2\n{meta}end\n");
            let digest = openssl::sha::sha256(format!("{header}f\0old\n\tline\n\n").as_bytes());
            assert_eq!(plain, [expected.as_bytes(), &digest].concat());
        }
        Ok(())
    }
}
