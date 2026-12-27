use super::{DEFAULT_OUTPUT, Options, Result};
use flate2::bufread::GzDecoder;
use openssl::sha::Sha256;
use std::io::{self, Read, Write};

const BAD: &str = "invalid compact blame response";

fn line<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let pos = input.iter().position(|b| *b == b'\n').ok_or(BAD)?;
    let (value, rest) = input.split_at(pos + 1);
    *input = rest;
    Ok(&value[..pos])
}

fn positive(s: Option<&str>) -> Result<usize> {
    s.and_then(|s| s.parse::<u32>().ok())
        .filter(|n| *n > 0)
        .map(|n| n as usize)
        .ok_or(BAD)
}

// NativeRootV1 emits the full signature pair for every group. Keep values
// opaque (including empty names and non-UTF-8 subjects), but require framing.
fn metadata_author<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let author = line(input)?.strip_prefix(b"author ").ok_or(BAD)?;
    for prefix in [
        b"author-mail ".as_slice(),
        b"author-time ",
        b"author-tz ",
        b"committer ",
        b"committer-mail ",
        b"committer-time ",
        b"committer-tz ",
        b"summary ",
    ] {
        let value = line(input)?.strip_prefix(prefix).ok_or(BAD)?;
        if value.is_empty() && prefix != b"committer " {
            return Err(BAD);
        }
    }
    let mut filename = line(input)?;
    if let Some(previous) = filename.strip_prefix(b"previous ") {
        let (id, path) = previous.split_at_checked(40).ok_or(BAD)?;
        if !id.iter().all(u8::is_ascii_hexdigit) || !path.starts_with(b" ") || path.len() == 1 {
            return Err(BAD);
        }
        filename = line(input)?;
    }
    if filename.strip_prefix(b"filename ").ok_or(BAD)?.is_empty() {
        return Err(BAD);
    }
    Ok(author)
}

struct Group<'a> {
    commit: &'a str,
    source: usize,
    target: usize,
    end: usize,
    metadata: &'a [u8],
    author: &'a [u8],
}

fn parse_group<'a>(input: &mut &'a [u8]) -> Result<Group<'a>> {
    let mut header = std::str::from_utf8(line(input)?)
        .map_err(|_| BAD)?
        .split(' ');
    let commit = header.next().ok_or(BAD)?;
    if commit.len() != 40 || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(BAD);
    }
    let source = positive(header.next())?;
    let target = positive(header.next())?;
    let count = positive(header.next())?;
    let end = target.checked_add(count - 1).ok_or(BAD)?;
    if header.next().is_some() || source.checked_add(count - 1).is_none() {
        return Err(BAD);
    }
    let start = *input;
    let author = metadata_author(input)?;
    Ok(Group {
        commit,
        source,
        target,
        end,
        metadata: &start[..start.len() - input.len()],
        author,
    })
}

pub(super) struct Answer {
    headers: Vec<u8>,
    blob: Vec<u8>,
    total: usize,
    first: usize,
    last: usize,
    porcelain: bool,
}

// Count exactly the bytes the renderer will write, including decimal widths,
// range clipping, author filtering and the final newline.
struct Budget(usize);

impl Write for Budget {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(io::ErrorKind::FileTooLarge)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Verify completion, binding, coverage and output size before exposing the
/// answer. Replay immutable compact data rather than buffering expanded output.
pub(super) fn prepare(
    wire: &[u8],
    blob: Vec<u8>,
    id: &str,
    path: &[u8],
    options: &Options,
    limit: usize,
) -> Result<Answer> {
    let mut decoder = GzDecoder::new(wire);
    // Keep the 36-byte terminator outside the logical header budget. A single
    // short group can also be requested with a tighter local display limit.
    let max = limit.max(DEFAULT_OUTPUT) + 36;
    let mut bytes = Vec::new();
    let mut block = [0u8; 65536];
    loop {
        let n = decoder.read(&mut block).map_err(|_| BAD)?;
        if n == 0 {
            break;
        }
        if n > max - bytes.len() {
            return Err(BAD);
        }
        if n > bytes.capacity() - bytes.len() {
            let capacity = (bytes.capacity() * 2).max(bytes.len() + n).min(max);
            bytes
                .try_reserve_exact(capacity - bytes.len())
                .map_err(|_| BAD)?;
        }
        bytes.extend_from_slice(&block[..n]);
    }
    if !decoder.into_inner().is_empty() {
        return Err(BAD);
    }
    let mut digest = Sha256::new();
    digest.update(id.as_bytes());
    digest.update(path);
    digest.update(&[0]);
    digest.update(&blob);
    if !blob.is_empty() && !blob.ends_with(b"\n") {
        digest.update(b"\n");
    }
    let headers = bytes
        .strip_suffix(&digest.finish())
        .and_then(|b| b.strip_suffix(b"end\n"))
        .ok_or(BAD)?;
    bytes.truncate(headers.len());
    let total = blob.split_inclusive(|b| *b == b'\n').count();
    let (first, last) = options.range.unwrap_or((1, total));
    let last = last.min(total);
    if options.range.is_some() && first > last {
        return Err("range outside blob");
    }
    let answer = Answer {
        headers: bytes,
        blob,
        total,
        first,
        last,
        porcelain: options.porcelain,
    };
    answer.write_to(&mut Budget(limit)).map_err(|error| {
        if error.kind() == io::ErrorKind::FileTooLarge {
            "oversized blame output"
        } else {
            BAD
        }
    })?;
    Ok(answer)
}

impl Answer {
    pub(super) fn write_to(&self, output: &mut impl Write) -> io::Result<()> {
        let mut input = self.headers.as_slice();
        let mut lines = self
            .blob
            .split_inclusive(|b| *b == b'\n')
            .skip(self.first - 1);
        let mut next = self.first;
        let mut cleaned = Vec::new();
        while !input.is_empty() {
            let group = parse_group(&mut input).map_err(io::Error::other)?;
            if group.end > self.total
                || group.target.max(self.first) != next
                || group.end < next
                || next > self.last
            {
                return Err(io::Error::other(BAD));
            }
            let commit = group.commit;
            let stop = group.end.min(self.last);
            // Filter once per group, not once per expanded line.
            let mut author = group.author;
            if !self.porcelain && author.iter().any(u8::is_ascii_control) {
                cleaned.clear();
                cleaned.reserve(author.len());
                cleaned.extend(author.iter().copied().filter(|b| !b.is_ascii_control()));
                author = &cleaned;
            }
            for n in next..=stop {
                let content = lines.next().ok_or_else(|| io::Error::other(BAD))?;
                if self.porcelain {
                    write!(output, "{commit} {} {n}", group.source + (n - group.target))?;
                    if n == next {
                        write!(output, " {}", stop - next + 1)?;
                    }
                    output.write_all(b"\n")?;
                    output.write_all(group.metadata)?;
                    output.write_all(b"\t")?;
                } else {
                    write!(output, "{} (", &commit[..12])?;
                    output.write_all(author)?;
                    write!(output, " {n:>6}) ")?;
                }
                output.write_all(content)?;
                if !content.ends_with(b"\n") {
                    output.write_all(b"\n")?;
                }
            }
            next = stop + 1;
        }
        if next != self.last + 1 {
            return Err(io::Error::other(BAD));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIELDS: &str = "author Test\nauthor-mail <a@example.invalid>\nauthor-time 1\n\
                          author-tz -0000\ncommitter C\ncommitter-mail <c@example.invalid>\n\
                          committer-time 2\ncommitter-tz +0530\nsummary Sample\n";

    fn response(id: &str, metadata: &str) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        writeln!(encoder, "{id} 1 1 2\n{metadata}end").unwrap();
        encoder
            .write_all(&openssl::sha::sha256(format!("{id}f\0x\ny\n").as_bytes()))
            .unwrap();
        encoder.finish().unwrap()
    }

    fn render(
        wire: &[u8],
        blob: &[u8],
        id: &str,
        path: &[u8],
        options: &Options,
    ) -> Result<Vec<u8>> {
        let answer = prepare(wire, blob.to_vec(), id, path, options, DEFAULT_OUTPUT)?;
        let mut out = Vec::new();
        answer.write_to(&mut out).unwrap();
        Ok(out)
    }

    #[test]
    fn expanded_limit_counts_only_selected_rendered_bytes() {
        let id = "a".repeat(40);
        let fields = format!("{}filename f\n", FIELDS.replace("Test", "T\test"));
        let wire = response(&id, &fields);
        for (porcelain, range, expected) in [
            (
                true,
                None,
                format!("{id} 1 1 2\n{fields}\tx\n{id} 2 2\n{fields}\ty\n"),
            ),
            (true, Some((2, 2)), format!("{id} 2 2 1\n{fields}\ty\n")),
            (
                false,
                None,
                "aaaaaaaaaaaa (Test      1) x\naaaaaaaaaaaa (Test      2) y\n".into(),
            ),
        ] {
            let options = Options {
                porcelain,
                range,
                ..Options::default()
            };
            let check = |limit| prepare(&wire, b"x\ny".to_vec(), &id, b"f", &options, limit);
            assert_eq!(
                check(expected.len() - 1).err(),
                Some("oversized blame output")
            );
            let answer = check(expected.len()).unwrap();
            let mut out = Vec::new();
            answer.write_to(&mut out).unwrap();
            assert_eq!(out, expected.as_bytes());
        }
    }

    #[test]
    fn require_complete_ordered_metadata_before_rendering() {
        let id = "a".repeat(40);
        let options = Options {
            porcelain: true,
            ..Options::default()
        };
        let check = |fields: &str| render(&response(&id, fields), b"x\ny", &id, b"f", &options);
        let valid = format!("{FIELDS}previous {id} old name\nfilename f\n");
        let expected = format!("{id} 1 1 2\n{valid}\tx\n{id} 2 2\n{valid}\ty\n");
        assert_eq!(check(&valid).unwrap(), expected.as_bytes());
        assert_eq!(check("author Test\nfilename f\n"), Err(BAD));
        for field in FIELDS.split_inclusive('\n') {
            assert_eq!(check(&valid.replacen(field, "", 1)), Err(BAD));
        }
        let swapped = valid.replace(
            "author-time 1\nauthor-tz -0000",
            "author-tz -0000\nauthor-time 1",
        );
        assert_eq!(check(&swapped), Err(BAD));
        assert_eq!(
            check(&valid.replace("summary Sample", "summary ")),
            Err(BAD)
        );
        let mut opaque: &[u8] = b"author \nauthor-mail <>\nauthor-time 0\nauthor-tz -0000\n\
                                  committer \ncommitter-mail <>\ncommitter-time 0\n\
                                  committer-tz +0000\nsummary \xff\nfilename f\n";
        assert_eq!(metadata_author(&mut opaque).unwrap(), b"");
        assert!(opaque.is_empty());
        assert_eq!(
            check(&format!("{FIELDS}previous short\nfilename f\n")),
            Err(BAD)
        );
        assert_eq!(check(&format!("{FIELDS}filename \n")), Err(BAD));
    }

    #[test]
    fn reject_incomplete_or_unbound_response() {
        let id = "a".repeat(40);
        let wire = response(&id, &format!("{FIELDS}filename f\n"));
        let check = |data: &[u8], blob: &[u8], path: &[u8]| {
            render(data, blob, &id, path, &Options::default())
        };
        assert!(check(&wire, b"x\ny", b"f").is_ok());
        assert!(check(&wire, b"x\ny", b"g").is_err());
        assert!(check(&wire, b"x\nz", b"f").is_err());
        assert!(check(&wire[..wire.len() - 1], b"x\ny", b"f").is_err());
        assert!(check(&[&wire[..], b"extra"].concat(), b"x\ny", b"f").is_err());
    }
}
