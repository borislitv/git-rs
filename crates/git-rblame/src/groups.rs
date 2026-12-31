use super::{DEFAULT_OUTPUT, Options, Result};
use flate2::write::GzDecoder;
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

fn append(bytes: &mut Vec<u8>, data: &[u8], max: usize) -> io::Result<()> {
    if data.len() > max - bytes.len() {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    if data.len() > bytes.capacity() - bytes.len() {
        let needed = bytes.len() + data.len();
        let capacity = bytes.capacity().saturating_mul(2).max(needed).min(max);
        bytes
            .try_reserve_exact(capacity - bytes.len())
            .map_err(io::Error::other)?;
    }
    bytes.extend_from_slice(data);
    Ok(())
}

pub(super) struct Blob {
    selected: Vec<u8>,
    total: usize,
    digest: [u8; 32],
}

// Bind the entire local object, including both sides of a range, but retain
// only its selected bytes. A line crossing a read boundary keeps its number.
pub(super) fn read_blob(
    mut source: impl Read,
    size: usize,
    id: &str,
    path: &[u8],
    options: &Options,
) -> Result<Blob> {
    let mut digest = Sha256::new();
    digest.update(id.as_bytes());
    digest.update(path);
    digest.update(&[0]);
    let mut selected = Vec::new();
    if options.range.is_none() {
        selected
            .try_reserve_exact(size)
            .map_err(|_| "unsupported blob size")?;
    }
    let mut remaining = size;
    let mut total = 0;
    let mut needs_lf = false;
    let mut block = [0u8; 65536];
    loop {
        let n = match source.read(&mut block) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err("Git unavailable"),
        };
        remaining = remaining.checked_sub(n).ok_or("unsupported blob size")?;
        let chunk = &block[..n];
        digest.update(chunk);
        needs_lf = !chunk.ends_with(b"\n");
        let keep = if let Some((first, last)) = options.range {
            let mut start = if total < first - 1 { n } else { 0 };
            let mut end = if total < last { n } else { 0 };
            for (i, &byte) in chunk.iter().enumerate() {
                if byte == b'\n' {
                    total += 1;
                    if total == first - 1 {
                        start = i + 1;
                    }
                    if total == last {
                        end = i + 1;
                    }
                }
            }
            &chunk[start..end]
        } else {
            total += chunk.iter().filter(|&&b| b == b'\n').count();
            chunk
        };
        append(&mut selected, keep, size).map_err(|_| "unsupported blob size")?;
    }
    if remaining != 0 {
        return Err("local Git lookup failed");
    }
    if needs_lf {
        total += 1;
        digest.update(b"\n");
    }
    Ok(Blob {
        selected,
        total,
        digest: digest.finish(),
    })
}

struct Headers {
    bytes: Vec<u8>,
    max: usize,
}

impl Write for Headers {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        append(&mut self.bytes, buf, self.max)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) struct Body {
    remaining: usize,
    decoder: Result<GzDecoder<Headers>>,
}

impl Body {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            remaining: limit,
            decoder: Ok(GzDecoder::new(Headers {
                bytes: Vec::new(),
                // The completion record is outside the logical header budget.
                max: limit.max(DEFAULT_OUTPUT) + 36,
            })),
        }
    }

    pub(super) fn push(&mut self, chunk: &[u8]) -> Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(chunk.len())
            .ok_or("oversized response")?;
        // A single-member decoder stops consuming at its trailer. write_all
        // rejects any tail, even in a later chunk. Keep HTTP errors dominant.
        if let Ok(decoder) = &mut self.decoder
            && decoder.write_all(chunk).is_err()
        {
            self.decoder = Err(BAD);
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Vec<u8>> {
        Ok(self.decoder?.finish().map_err(|_| BAD)?.bytes)
    }
}

// Every increase in decimal width adds one byte to the remaining lines.
fn decimal_bytes(first: usize, count: usize, min_width: u32) -> u64 {
    let last = first + (count - 1);
    let width = (first.ilog10() + 1).max(min_width);
    let mut bytes = u64::from(width) * count as u64;
    for power in width..=last.ilog10() {
        bytes += (last - 10usize.pow(power) + 1) as u64;
    }
    bytes
}

impl Group<'_> {
    // Count prefixes once per clipped group; the selected content is counted
    // separately. At most 128 Mi lines each expand by at most 2 GiB + framing.
    fn prefix_bytes(&self, porcelain: bool) -> u64 {
        let count = self.end - self.target + 1;
        if porcelain {
            let fixed = self.commit.len() + b"  \n\t".len() + self.metadata.len();
            fixed as u64 * count as u64
                + decimal_bytes(self.source, count, 1)
                + decimal_bytes(self.target, count, 1)
                + u64::from(2 + count.ilog10()) // space and count on the first line
        } else {
            let author = self.author.iter().filter(|b| !b.is_ascii_control()).count();
            let fixed = 12 + b" (".len() + author + b" ) ".len();
            fixed as u64 * count as u64 + decimal_bytes(self.target, count, 6)
        }
    }
}

pub(super) struct Answer {
    headers: Vec<u8>,
    blob: Vec<u8>,
    total: usize,
    first: usize,
    last: usize,
    porcelain: bool,
}

/// Verify completion, binding, coverage and output size before exposing the
/// answer. Replay immutable compact data rather than buffering expanded output.
pub(super) fn prepare(
    mut bytes: Vec<u8>,
    blob: Blob,
    options: &Options,
    limit: usize,
) -> Result<Answer> {
    let headers = bytes
        .strip_suffix(&blob.digest)
        .and_then(|b| b.strip_suffix(b"end\n"))
        .ok_or(BAD)?;
    bytes.truncate(headers.len());
    let (first, last) = options.range.unwrap_or((1, blob.total));
    let last = last.min(blob.total);
    if options.range.is_some() && first > last {
        return Err("range outside blob");
    }
    let answer = Answer {
        headers: bytes,
        blob: blob.selected,
        total: blob.total,
        first,
        last,
        porcelain: options.porcelain,
    };
    let mut prefixes = 0;
    let mut covered = 0;
    let coverage = answer.visit(|group| {
        prefixes += group.prefix_bytes(answer.porcelain);
        covered = group.end - first + 1;
        if prefixes > limit as u64 {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        Ok(())
    });
    let remaining = (limit as u64)
        .checked_sub(prefixes)
        .ok_or("oversized blame output")? as usize;
    let missing_lf = !answer.blob.is_empty() && !answer.blob.ends_with(b"\n");
    let mut content = answer.blob.len() + usize::from(missing_lf);
    if content > remaining && covered < last - (first - 1) {
        // If a later group is malformed, only charge content up to the last
        // valid group, as the renderer would. Valid answers never rescan here.
        content = answer
            .blob
            .split_inclusive(|b| *b == b'\n')
            .take(covered)
            .map(<[u8]>::len)
            .sum();
    }
    if content > remaining {
        return Err("oversized blame output");
    }
    coverage.map_err(|_| BAD)?;
    Ok(answer)
}

impl Answer {
    fn visit(&self, mut emit: impl FnMut(Group<'_>) -> io::Result<()>) -> io::Result<()> {
        let mut input = self.headers.as_slice();
        let mut next = self.first;
        while !input.is_empty() {
            let mut group = parse_group(&mut input).map_err(io::Error::other)?;
            if group.end > self.total
                || group.target.max(self.first) != next
                || group.end < next
                || next > self.last
            {
                return Err(io::Error::other(BAD));
            }
            group.source += next - group.target;
            group.target = next;
            group.end = group.end.min(self.last);
            next = group.end + 1;
            emit(group)?;
        }
        if next != self.last + 1 {
            return Err(io::Error::other(BAD));
        }
        Ok(())
    }

    pub(super) fn write_to(&self, output: &mut impl Write) -> io::Result<()> {
        let mut lines = self.blob.split_inclusive(|b| *b == b'\n');
        let mut cleaned = Vec::new();
        self.visit(|group| {
            let commit = group.commit;
            let next = group.target;
            let stop = group.end;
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
                    output.write_all(&commit.as_bytes()[..12])?;
                    output.write_all(b" (")?;
                    output.write_all(author)?;
                    write!(output, " {n:>6}) ")?;
                }
                output.write_all(content)?;
                if !content.ends_with(b"\n") {
                    output.write_all(b"\n")?;
                }
            }
            Ok(())
        })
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

    fn checked(
        wire: &[u8],
        blob: &[u8],
        id: &str,
        path: &[u8],
        options: &Options,
        limit: usize,
    ) -> Result<Answer> {
        let blob = read_blob(blob, blob.len(), id, path, options)?;
        let mut body = Body::new(DEFAULT_OUTPUT);
        for chunk in wire.chunks(7) {
            body.push(chunk)?;
        }
        prepare(body.finish()?, blob, options, limit)
    }

    fn render(
        wire: &[u8],
        blob: &[u8],
        id: &str,
        path: &[u8],
        options: &Options,
    ) -> Result<Vec<u8>> {
        let answer = checked(wire, blob, id, path, options, DEFAULT_OUTPUT)?;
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
            let check = |limit| checked(&wire, b"x\ny", &id, b"f", &options, limit);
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
    fn narrow_eof_range_keeps_raw_tail_and_binds_skipped_bytes() {
        let id = "a".repeat(40);
        let fields = format!("{FIELDS}filename f\n");
        let mut data = vec![b'\n'; 1_000_000];
        data[0] = b'a';
        let tail = b"\xff\t\0\r";
        data.extend_from_slice(tail);
        let mut digest = Sha256::new();
        digest.update(format!("{id}f\0").as_bytes());
        digest.update(&data);
        digest.update(b"\n");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        writeln!(encoder, "{id} 98 999999 2\n{fields}end").unwrap();
        encoder.write_all(&digest.finish()).unwrap();
        let wire = encoder.finish().unwrap();
        for porcelain in [false, true] {
            let options = Options {
                range: Some((999_999, 1_000_001)),
                porcelain,
                ..Options::default()
            };
            let prefix = if porcelain {
                format!("{id} 98 999999 2\n{fields}\t\n{id} 99 1000000\n{fields}\t")
            } else {
                "aaaaaaaaaaaa (Test 999999) \naaaaaaaaaaaa (Test 1000000) ".into()
            };
            let expected = [prefix.as_bytes(), tail, b"\n"].concat();
            let check = |limit| checked(&wire, &data, &id, b"f", &options, limit);
            assert_eq!(
                check(expected.len() - 1).err(),
                Some("oversized blame output")
            );
            let answer = check(expected.len()).unwrap();
            assert_eq!(answer.blob, [b"\n".as_slice(), tail].concat());
            let mut out = Vec::new();
            answer.write_to(&mut out).unwrap();
            assert_eq!(out, expected);
        }
        let options = Options {
            range: Some((1_000_000, 1_000_000)),
            porcelain: true,
            ..Options::default()
        };
        let prefix = format!("{id} 99 1000000 1\n{fields}\t");
        let expected = [prefix.as_bytes(), tail, b"\n"].concat();
        assert_eq!(render(&wire, &data, &id, b"f", &options).unwrap(), expected);
        data[0] = b'x';
        assert_eq!(render(&wire, &data, &id, b"f", &options), Err(BAD));
    }

    #[test]
    fn malformed_tail_charges_only_previous_valid_groups() {
        let id = "a".repeat(40);
        let options = Options::default();
        let data = b"x\nuncovered";
        let check = |limit| {
            let blob = read_blob(&data[..], data.len(), &id, b"f", &options).unwrap();
            let mut headers = format!("{id} 1 1 1\n{FIELDS}filename f\nbad\nend\n").into_bytes();
            headers.extend_from_slice(&blob.digest);
            prepare(headers, blob, &options, limit).err()
        };
        let first = b"aaaaaaaaaaaa (Test      1) x\n";
        assert_eq!(check(first.len()), Some(BAD));
        assert_eq!(check(first.len() - 1), Some("oversized blame output"));
    }

    #[test]
    fn selection_spans_reads_and_skips_a_partial_final_line() {
        let mut data = vec![b'x'; 65_535];
        data.extend_from_slice(b"\nfirst\r\n");
        data.extend(std::iter::repeat_n(b'y', 65_536));
        data.extend_from_slice(b"\nignored");
        let options = Options {
            range: Some((2, 3)),
            ..Options::default()
        };
        let blob = read_blob(&data[..], data.len(), "id", b"f", &options).unwrap();
        assert_eq!(blob.total, 4);
        assert_eq!(blob.selected, &data[65_536..data.len() - 7]);
    }

    #[test]
    fn one_complete_member_with_independent_wire_and_inflate_limits() {
        let id = "a".repeat(40);
        let wire = response(&id, &format!("{FIELDS}filename f\n"));
        let decode = |wire: &[u8], limit, chunk_size| {
            let mut body = Body::new(limit);
            for chunk in wire.chunks(chunk_size) {
                body.push(chunk)?;
            }
            body.finish()
        };
        let exact = decode(&wire, wire.len(), 1).unwrap();
        assert_eq!(decode(&wire, wire.len() - 1, 1), Err("oversized response"));
        let doubled = wire.repeat(2);
        for size in [1, wire.len(), doubled.len()] {
            assert_eq!(decode(&doubled, doubled.len(), size), Err(BAD));
        }
        let mut corrupt = wire.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        assert_eq!(decode(&corrupt, wire.len(), 1), Err(BAD));
        let mut decoder = GzDecoder::new(Headers {
            bytes: Vec::new(),
            max: exact.len() - 1,
        });
        assert!(
            decoder
                .write_all(&wire)
                .and_then(|_| decoder.finish())
                .is_err()
        );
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
