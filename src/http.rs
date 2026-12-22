use crate::{
    Result,
    auth::{HttpCredentials, ROOT_REPOSITORY, Service, named_repository},
    engine::{Cgi, Engine},
    invalid,
    metrics::{self, Metric, Outcome, RequestTimer, Stage, Transport},
    object_source::Reader,
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsFd;
use std::time::Instant;

mod groups;

pub const MAX_BODY: u64 = 4 * 1024 * 1024 * 1024;
// Longest supported GET: full slug, SHA-1 hex and an entirely escaped path.
const MAX_REQUEST_LINE: usize = b"GET /.git/blame/?path= HTTP/1.1\r\n".len() + 200 + 40 + 3 * 4096;

pub struct Request {
    pub slug: String,
    pub service: Service,
    pub protocol: String,
    pub action: Action,
    chunked: bool,
    body_limit: Option<u64>,
    authorization: Option<String>,
    groups: Option<groups::Selection>,
}

pub enum Action {
    Git(Cgi),
    Blame(crate::blame::Request),
}

fn line(input: &mut impl BufRead, max: usize) -> Result<String> {
    let mut bytes = Vec::new();
    input.take((max + 1) as u64).read_until(b'\n', &mut bytes)?;
    if bytes.len() > max || !bytes.ends_with(b"\r\n") {
        return Err(invalid("invalid HTTP line"));
    }
    bytes.truncate(bytes.len() - 2);
    if bytes.iter().any(|c| *c < 32 || *c == 127) {
        return Err(invalid("HTTP control character"));
    }
    Ok(String::from_utf8(bytes)?)
}

impl Request {
    pub fn parse(input: &mut impl BufRead) -> Result<Self> {
        Self::parse_with_receive_profile(input, Default::default())
    }

    pub fn parse_with_receive_profile(
        input: &mut impl BufRead,
        profile: crate::receive::ResourceProfile,
    ) -> Result<Self> {
        let request_line = line(input, MAX_REQUEST_LINE)?;
        let parts: Vec<_> = request_line.splitn(4, ' ').collect();
        let [method, uri, version] = parts.as_slice() else {
            return Err(invalid("invalid HTTP request"));
        };
        if !["HTTP/1.0", "HTTP/1.1"].contains(version) || !["GET", "POST"].contains(method) {
            return Err(invalid("unsupported HTTP request"));
        }
        let mut headers = BTreeMap::new();
        let mut budget: usize = 16384;
        loop {
            let header = line(input, 8192)?;
            budget = budget
                .checked_sub(header.len() + 2)
                .ok_or_else(|| invalid("HTTP header budget exceeded"))?;
            if header.is_empty() {
                break;
            }
            let (key, value) = header
                .split_once(':')
                .ok_or_else(|| invalid("invalid HTTP header"))?;
            if key.is_empty() || !key.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
                return Err(invalid("invalid HTTP header name"));
            }
            if headers
                .insert(key.to_ascii_lowercase(), value.trim().to_string())
                .is_some()
            {
                return Err(invalid("duplicate HTTP header"));
            }
        }
        if headers.contains_key("expect") {
            return Err(invalid("HTTP Expect is unsupported"));
        }
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let path = path
            .strip_prefix('/')
            .ok_or_else(|| invalid("invalid Git URL"))?;
        let (slug, tail) = match path.split_once(".git/") {
            Some((slug, tail)) => (named_repository(slug)?, tail),
            None => (ROOT_REPOSITORY, path),
        };
        let blame = if *method == "GET" {
            tail.strip_prefix("blame/")
                .map(|commit| crate::blame::Request::parse(commit, query))
                .transpose()?
        } else {
            None
        };
        let service = if blame.is_some() {
            Service::Upload
        } else {
            match (*method, tail, query) {
                ("GET", "info/refs", "service=git-upload-pack")
                | ("POST", "git-upload-pack", "") => Service::Upload,
                ("GET", "info/refs", "service=git-receive-pack")
                | ("POST", "git-receive-pack", "") => Service::Receive,
                _ => return Err(invalid("unsupported Smart HTTP route")),
            }
        };
        let body_limit = if service == Service::Receive && *method == "POST" {
            profile.body_limit()
        } else {
            Some(MAX_BODY)
        };
        let length: Option<u64> = headers
            .get("content-length")
            .map(|value| {
                if value.is_empty() || !value.bytes().all(|c| c.is_ascii_digit()) {
                    return Err(invalid("invalid Content-Length"));
                }
                let length = value.parse()?;
                if body_limit.is_some_and(|limit| length > limit) {
                    return Err(invalid("HTTP body too large"));
                }
                Ok(length)
            })
            .transpose()?;
        let chunked = match headers.get("transfer-encoding").map(String::as_str) {
            Some("chunked") if length.is_none() => true,
            None => false,
            _ => return Err(invalid("invalid HTTP body framing")),
        };
        if *method == "GET" && (chunked || length.unwrap_or(0) != 0)
            || *method == "POST" && !chunked && length.is_none()
        {
            return Err(invalid("HTTP body framing required"));
        }
        let content_type = headers.remove("content-type").unwrap_or_default();
        if *method == "POST" && content_type != format!("application/x-{}-request", service.name())
        {
            return Err(invalid("unsupported Git content type"));
        }
        let encoding = headers.remove("content-encoding").unwrap_or_default();
        if !["", "gzip", "identity"].contains(&encoding.as_str()) {
            return Err(invalid("unsupported content encoding"));
        }
        let action = if let Some(blame) = blame {
            Action::Blame(blame)
        } else {
            Action::Git(Cgi {
                path: format!("/{tail}"),
                method: (*method).into(),
                query: query.into(),
                content_type,
                encoding,
                length,
            })
        };
        Ok(Self {
            slug: slug.into(),
            service,
            protocol: headers.remove("git-protocol").unwrap_or_default(),
            action,
            chunked,
            body_limit,
            authorization: headers.remove("authorization"),
            groups: groups::Selection::parse(&headers)?,
        })
    }

    pub fn authenticate<'a>(&self, credentials: &'a HttpCredentials) -> Option<&'a str> {
        credentials.authenticate(self.authorization.as_deref()?)
    }

    pub fn body<'a, R: BufRead>(&self, input: &'a mut R) -> Body<'a, R> {
        Body {
            input,
            chunked: self.chunked,
            remaining: if self.chunked {
                0
            } else {
                match &self.action {
                    Action::Git(cgi) => cgi.length.unwrap_or(0),
                    Action::Blame(_) => 0,
                }
            },
            total: 0,
            limit: self.body_limit,
            done: false,
        }
    }
}

pub struct Body<'a, R> {
    input: &'a mut R,
    chunked: bool,
    remaining: u64,
    total: u64,
    limit: Option<u64>,
    done: bool,
}

impl<R: BufRead> Read for Body<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if buffer.is_empty() || self.done {
            return Ok(0);
        }
        let bad = || {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid or oversized HTTP body",
            )
        };
        if self.chunked && self.remaining == 0 {
            let size = line(self.input, 128).map_err(|_| bad())?;
            if size.is_empty() || !size.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(bad());
            }
            self.remaining = u64::from_str_radix(&size, 16).map_err(|_| bad())?;
            if self.remaining == 0 {
                if !line(self.input, 2).map_err(|_| bad())?.is_empty() {
                    return Err(bad());
                }
                self.done = true;
                return Ok(0);
            }
        }
        if self
            .total
            .checked_add(self.remaining)
            .is_none_or(|end| self.limit.is_some_and(|limit| end > limit))
        {
            return Err(bad());
        }
        if self.remaining == 0 {
            self.done = true;
            return Ok(0);
        }
        let limit = buffer
            .len()
            .min(usize::try_from(self.remaining).unwrap_or(usize::MAX));
        let count = self.input.read(&mut buffer[..limit])?;
        if count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated HTTP body",
            ));
        }
        self.remaining -= count as u64;
        self.total += count as u64;
        if self.chunked && self.remaining == 0 {
            let mut crlf = [0; 2];
            self.input.read_exact(&mut crlf)?;
            if crlf != *b"\r\n" {
                return Err(bad());
            }
        }
        Ok(count)
    }
}

pub fn handle(mut stream: TcpStream, engine: &Engine, principal: &str) -> Result<()> {
    handle_with_auth(&mut stream, engine, Authentication::Development(principal))
}

/// Plaintext Smart HTTP for a TLS-terminating gateway on a trusted/encrypted
/// network path. Authenticate every discovery and RPC request independently.
pub fn handle_authenticated(
    mut stream: TcpStream,
    engine: &Engine,
    credentials: &HttpCredentials,
) -> Result<()> {
    handle_with_auth(&mut stream, engine, Authentication::Basic(credentials))
}

/// Separate, explicitly enabled upload-pack listener. There is no fallback
/// between an authentication failure and anonymous access in either direction.
pub fn handle_anonymous(mut stream: TcpStream, engine: &Engine) -> Result<()> {
    handle_with_auth(&mut stream, engine, Authentication::Anonymous)
}

enum Authentication<'a> {
    Development(&'a str),
    Basic(&'a HttpCredentials),
    Anonymous,
}

fn handle_with_auth(
    stream: &mut TcpStream,
    engine: &Engine,
    authentication: Authentication<'_>,
) -> Result<()> {
    let operation = crate::process::Operation::new(engine.operation_seconds);
    let mut request = operation.enter(|| RequestTimer::start(Transport::Http));
    let interrupt = stream.try_clone()?;
    let result = operation.with_interrupt(
        || {
            let _ = interrupt.shutdown(std::net::Shutdown::Both);
        },
        || handle_bounded(stream, engine, authentication, &mut request),
    );
    if result.is_err() {
        request.outcome(Outcome::Error);
    }
    result
}

fn handle_bounded(
    stream: &mut TcpStream,
    engine: &Engine,
    authentication: Authentication<'_>,
    timer: &mut RequestTimer,
) -> Result<()> {
    let remaining = crate::process::remaining()?;
    stream.set_read_timeout(Some(remaining))?;
    stream.set_write_timeout(Some(remaining))?;
    let mut input = BufReader::new(stream.try_clone()?);
    let request =
        match Request::parse_with_receive_profile(&mut input, engine.blame.cpu().receive_profile())
        {
            Ok(request) => request,
            Err(_) => {
                timer.outcome(Outcome::BadRequest);
                stream.write_all(
                    b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                )?;
                return Ok(());
            }
        };
    let principal = match authentication {
        Authentication::Anonymous => {
            // Return the same response for missing and private repositories.
            // The lease, snapshot and ongoing checks independently enforce ACLs.
            if request.authorization.is_some()
                || request.service != Service::Upload
                || !matches!(request.action, Action::Git(_))
                || !crate::metadata::anonymous_allowed(&request.slug)?
            {
                // Reserve Unauthorized for a Basic challenge (HTTP 401).
                timer.outcome(Outcome::Error);
                stream.write_all(b"HTTP/1.1 404 Not Found\r\nCache-Control: no-store\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")?;
                return Ok(());
            }
            crate::upload::http(engine, &request, Reader::Anonymous, &mut input, stream)?;
            timer.outcome(Outcome::Success);
            return Ok(());
        }
        Authentication::Development(principal) => principal,
        Authentication::Basic(credentials) => match request.authenticate(credentials) {
            Some(principal) => principal,
            None => {
                timer.outcome(Outcome::Unauthorized);
                stream.write_all(b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"git-rs\", charset=\"UTF-8\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")?;
                return Ok(());
            }
        },
    };
    if let Action::Blame(query) = &request.action {
        return handle_blame(
            stream,
            engine,
            principal,
            &request.slug,
            query,
            request.groups,
            timer,
        );
    }
    if request.service == crate::auth::Service::Receive {
        let result = engine.receive_http(&request, principal, &mut input, stream);
        if result.is_ok() {
            timer.outcome(Outcome::Success);
        }
        return result;
    }
    let result = crate::upload::http(
        engine,
        &request,
        Reader::Principal(principal),
        &mut input,
        stream,
    );
    if result.is_ok() {
        timer.outcome(Outcome::Success);
    }
    result
}

// Closing the local writer wakes poll even when a client is waiting quietly.
// This one-request connection expects no further data after the blame GET.
fn watch_blame(peer: &impl AsFd, finished: &impl AsFd, operation: &crate::process::Operation) {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::io::Errno;
    use rustix::net::{RecvFlags, recv};
    let mut descriptors = [
        PollFd::new(peer, PollFlags::IN),
        PollFd::new(finished, PollFlags::IN),
    ];
    loop {
        let remaining = operation
            .deadline()
            .saturating_duration_since(Instant::now());
        let Ok(timeout) = Timespec::try_from(remaining) else {
            break;
        };
        match poll(&mut descriptors, Some(&timeout)) {
            Err(Errno::INTR) => continue,
            Ok(_) if !descriptors[1].revents().is_empty() => return,
            Ok(0) | Err(_) => break,
            Ok(_) => match recv(peer, &mut [0u8][..], RecvFlags::DONTWAIT) {
                Err(Errno::INTR | Errno::AGAIN) => continue,
                _ => break,
            },
        }
    }
    operation.cancel();
}

fn handle_blame(
    stream: &mut TcpStream,
    engine: &Engine,
    principal: &str,
    slug: &str,
    query: &crate::blame::Request,
    groups: Option<groups::Selection>,
    timer: &mut RequestTimer,
) -> Result<()> {
    let operation = crate::process::Operation::current()
        .ok_or_else(|| invalid("blame requires a bounded operation"))?;
    let (finished, complete) = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
    let response = std::thread::scope(|scope| {
        // Drop before scope joins the watcher, including on unwind.
        let _complete = complete;
        std::thread::Builder::new()
            .spawn_scoped(scope, || watch_blame(stream, &finished, &operation))?;
        match groups {
            Some(selection) => engine.blame(slug, principal, &selection.query(query)),
            None => engine.blame(slug, principal, query),
        }
    });
    let status = match response {
        Ok(crate::blame::Response::Complete(body)) => {
            crate::process::check_operation()?;
            // Keep sealed output, source/cache holds, physical pins and actual
            // work admission alive until write/flush acknowledges consumption.
            let deadline = operation.deadline().min(body.deadline());
            let writing = crate::process::Operation::until(deadline);
            let interrupt = stream.try_clone()?;
            writing.with_interrupt(
                || {
                    let _ = interrupt.shutdown(std::net::Shutdown::Both);
                },
                || metrics::measure(Metric::Stage(Stage::BlameSend), || {
                    body.check()?;
                    if let Some(selection) = groups {
                        return groups::send(stream, &body, selection, query);
                    }
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
                        body.len()
                    )?;
                    body.write_to(stream)
                }),
            )?;
            timer.outcome(Outcome::Success);
            return Ok(());
        }
        Ok(crate::blame::Response::Busy) => "503 Service Unavailable",
        Ok(crate::blame::Response::NotFound) => "404 Not Found",
        Ok(crate::blame::Response::TooLarge) => "413 Content Too Large",
        Err(error) => {
            timer.outcome(Outcome::Error);
            stream.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n")?;
            return Err(error);
        }
    };
    timer.outcome(Outcome::Error);
    crate::process::check_operation()?;
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        0
    )?;
    stream.flush()?;
    Ok(())
}

pub fn loopback(address: &str) -> Result<SocketAddr> {
    let address: SocketAddr = address.parse()?;
    if !address.ip().is_loopback() {
        return Err(invalid(
            "unauthenticated development HTTP must bind loopback",
        ));
    }
    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::watch_blame;
    use crate::process::Operation;
    use std::os::unix::net::UnixStream;

    #[test]
    fn blame_completion_wakes_a_quiet_peer_without_cancelling_output() {
        use rustix::pipe::{PipeFlags, pipe_with};
        let (peer, client) = UnixStream::pair().unwrap();
        let (finished, complete) = pipe_with(PipeFlags::CLOEXEC).unwrap();
        let operation = Operation::new(2);
        std::thread::scope(|scope| {
            let watcher = scope.spawn(|| watch_blame(&peer, &finished, &operation));
            drop(complete);
            watcher.join().unwrap();
        });
        operation.check().unwrap();
        let (finished, _complete) = pipe_with(PipeFlags::CLOEXEC).unwrap();
        drop(client);
        watch_blame(&peer, &finished, &operation);
        assert!(std::time::Instant::now() < operation.deadline());
        assert!(operation.check().is_err());
    }
}
