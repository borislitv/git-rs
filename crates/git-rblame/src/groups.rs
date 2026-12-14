use super::{MAX, Options, Result};
use flate2::bufread::GzDecoder;
use openssl::sha::Sha256;
use std::io::{Read, Write};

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

/// Verify gzip completion, blob binding and contiguous coverage before the
/// caller writes anything. Never concatenate a partial answer with fallback.
pub fn render(
    wire: &[u8],
    blob: &[u8],
    id: &str,
    path: &[u8],
    options: &Options,
) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(wire);
    let mut bytes = Vec::new();
    decoder
        .by_ref()
        .take(MAX as u64 + 37)
        .read_to_end(&mut bytes)
        .map_err(|_| BAD)?;
    if bytes.len() > MAX + 36 || !decoder.into_inner().is_empty() {
        return Err(BAD);
    }
    let mut digest = Sha256::new();
    digest.update(id.as_bytes());
    digest.update(path);
    digest.update(&[0]);
    digest.update(blob);
    if !blob.is_empty() && !blob.ends_with(b"\n") {
        digest.update(b"\n");
    }
    let mut input = bytes
        .as_slice()
        .strip_suffix(&digest.finish())
        .and_then(|b| b.strip_suffix(b"end\n"))
        .ok_or(BAD)?;
    let mut lines = blob.split_inclusive(|b| *b == b'\n');
    let total = lines.clone().count();
    let (first, last) = options.range.unwrap_or((1, total));
    let last = last.min(total);
    if options.range.is_some() && first > last {
        return Err("range outside blob");
    }
    let mut lines = lines.by_ref().skip(first - 1);
    let mut next = first;
    let mut output = Vec::new();
    while !input.is_empty() {
        let mut header = std::str::from_utf8(line(&mut input)?)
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
        if header.next().is_some()
            || end > total
            || target.max(first) != next
            || end < next
            || next > last
        {
            return Err(BAD);
        }
        let start = input;
        let author = line(&mut input)?.strip_prefix(b"author ").ok_or(BAD)?;
        while !line(&mut input)?.starts_with(b"filename ") {}
        let metadata = &start[..start.len() - input.len()];
        let stop = end.min(last);
        for n in next..=stop {
            let content = lines.next().ok_or(BAD)?;
            if output.len() + 128 + metadata.len() + content.len() > MAX + 128 {
                return Err("oversized blame output");
            }
            if options.porcelain {
                write!(output, "{commit} {} {n}", source + n - target).map_err(|_| BAD)?;
                if n == next {
                    write!(output, " {}", stop - next + 1).map_err(|_| BAD)?;
                }
                output.push(b'\n');
                output.extend_from_slice(metadata);
                output.push(b'\t');
            } else {
                write!(output, "{} (", &commit[..12]).map_err(|_| BAD)?;
                output.extend(author.iter().copied().filter(|b| !b.is_ascii_control()));
                write!(output, " {n:>6}) ").map_err(|_| BAD)?;
            }
            output.extend_from_slice(content);
            if !content.ends_with(b"\n") {
                output.push(b'\n');
            }
            if output.len() > MAX {
                return Err("oversized blame output");
            }
        }
        next = stop + 1;
    }
    if next != last + 1 {
        return Err(BAD);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_incomplete_or_unbound_response() {
        let id = "a".repeat(40);
        let group = format!("{id} 1 1 2\nauthor Test\nfilename f\nend\n");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(group.as_bytes()).unwrap();
        encoder
            .write_all(&openssl::sha::sha256(format!("{id}f\0x\ny\n").as_bytes()))
            .unwrap();
        let wire = encoder.finish().unwrap();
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
