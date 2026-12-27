#![forbid(unsafe_code)]

use git_rs::{
    Result,
    auth::{self, Service},
    blob::Store,
    cache::Cache,
    engine::Engine,
    history, http, invalid, metadata,
    metrics::{self, Listener, Outcome, RequestTimer, ServiceEvent, Transport},
    process::Admission,
    protocol, serving_socket,
};
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::TcpListener;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, atomic::Ordering};
use std::time::{Duration, Instant};

fn option(args: &[String], key: &str) -> Result<String> {
    args.windows(2)
        .find(|pair| pair[0] == key)
        .map(|pair| pair[1].clone())
        .ok_or_else(|| invalid(&format!("missing {key}")))
}

// Every serve/ssh option takes exactly one value. A path or a principal may
// itself be spelled like a flag, so only inspect keys at option boundaries.
fn paired_options<'a>(
    args: &'a [String],
    allowed: &[&str],
) -> Result<std::collections::BTreeMap<&'a str, &'a str>> {
    let mut options = std::collections::BTreeMap::new();
    for pair in args.chunks(2) {
        let [key, value] = pair else {
            return Err(invalid("missing option value"));
        };
        if !allowed.contains(&key.as_str())
            || options.insert(key.as_str(), value.as_str()).is_some()
        {
            return Err(invalid("unknown or duplicate HTTP or socket option"));
        }
    }
    Ok(options)
}

fn truncate_options(args: &[String]) -> Result<(usize, &Path, bool)> {
    // Both REPO and PRINCIPAL can legally be named like an option.
    let mut options = args.iter().skip(4).map(String::as_str);
    let (mut keep, mut backup, mut drop_other_refs) = (None, None, false);
    while let Some(key) = options.next() {
        match key {
            "--keep" if keep.is_none() => {
                let count = options.next().ok_or_else(|| invalid("missing count"))?;
                keep = Some(count.parse()?);
            }
            "--backup" if backup.is_none() => {
                let path = options
                    .next()
                    .ok_or_else(|| invalid("missing backup path"))?;
                backup = Some(Path::new(path));
            }
            "--drop-other-refs" if !drop_other_refs => drop_other_refs = true,
            _ => return Err(invalid("unknown or duplicate truncate option")),
        }
    }
    Ok((
        keep.ok_or_else(|| invalid("missing --keep"))?,
        backup.ok_or_else(|| invalid("missing --backup"))?,
        drop_other_refs,
    ))
}

fn cleanup_wait(options: &[String]) -> Result<Option<u64>> {
    match options {
        [] => Ok(None),
        [key, value] if key == "--wait" => {
            let seconds = value.parse()?;
            if !(1..=300).contains(&seconds) {
                return Err(invalid("cleanup wait must be in 1..=300 seconds"));
            }
            Ok(Some(seconds))
        }
        _ => Err(invalid("expected cleanup REPO PRINCIPAL [--wait SECONDS]")),
    }
}

fn source_cache_bytes() -> Result<usize> {
    Ok(std::env::var("GIT_RS_CACHE_BYTES")
        .unwrap_or_else(|_| "67108864".into())
        .parse()?)
}

fn operation_seconds() -> Result<u64> {
    let seconds = std::env::var("GIT_RS_OPERATION_SECONDS")
        .unwrap_or_else(|_| git_rs::process::DEADLINE.to_string())
        .parse()?;
    if !(1..=git_rs::process::MAX_OPERATION_SECONDS).contains(&seconds) {
        return Err(invalid("GIT_RS_OPERATION_SECONDS must be in 1..=3600"));
    }
    Ok(seconds)
}

fn blame_capacity(name: &str, default: usize) -> Result<usize> {
    std::env::var_os(name).map_or(Ok(default), |value| {
        value
            .to_str()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| invalid(&format!("{name} must be an unsigned integer")))
    })
}

fn connect_bridge(path: &Path, operation: &git_rs::process::Operation) -> Result<UnixStream> {
    use rustix::io::Errno;
    use rustix::net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with,
    };
    let address = SocketAddrUnix::new(path)?;
    loop {
        operation.check()?;
        let fd = socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
            None,
        )?;
        match connect(&fd, &address) {
            Ok(()) => {
                let socket = UnixStream::from(fd);
                socket.set_nonblocking(false)?;
                operation.check()?;
                return Ok(socket);
            }
            // Linux AF_UNIX reports a full listen queue as EAGAIN. No
            // connection is pending on this fd: retry with a fresh socket.
            Err(Errno::AGAIN | Errno::INTR) => {
                drop(fd);
                let remaining = operation
                    .deadline()
                    .saturating_duration_since(Instant::now());
                std::thread::sleep(remaining.min(Duration::from_millis(10)));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn bridge(args: &[String]) -> Result<()> {
    let options = paired_options(&args[2..], &["--principal", "--socket"])?;
    let principal = *options
        .get("--principal")
        .ok_or_else(|| invalid("missing --principal"))?;
    auth::principal(principal)?;
    let original = std::env::var("SSH_ORIGINAL_COMMAND")?;
    let (service, slug) = auth::ssh_command(&original)?;
    // The backend enforces its configured absolute budget. The independent
    // bridge must admit any supported backend budget, even without its config.
    let operation = git_rs::process::Operation::new(git_rs::process::MAX_OPERATION_SECONDS);
    let path = options
        .get("--socket")
        .ok_or_else(|| invalid("missing --socket"))?;
    let mut socket = connect_bridge(Path::new(path), &operation)?;
    let control = git_rs::receive_io::IoControl::new(operation.clone())?;
    let mut handshake =
        git_rs::receive_io::StreamOutput::new(socket.try_clone()?.into(), control.clone())?;
    for field in [
        "git-rs-ssh-1",
        principal,
        slug,
        service.name(),
        &std::env::var("GIT_PROTOCOL").unwrap_or_default(),
    ] {
        protocol::write_packet(&mut handshake, field.as_bytes())?;
    }
    handshake.flush()?;
    drop(handshake);
    let input = git_rs::receive_io::ReceiveInput::stdin(control.clone())?;
    let writer = socket.try_clone()?;
    let interrupt = socket.try_clone()?;
    let mut output = PollOutput::stdout(operation.clone())?
        .ok_or_else(|| invalid("SSH bridge stdout must be an exclusive pipe or stream socket"))?;
    std::thread::scope(|scope| {
        let sender = scope.spawn(move || {
            let result = input.forward_to(&writer);
            if result.is_ok() {
                let _ = writer.shutdown(std::net::Shutdown::Write);
            }
            result
        });
        let result = operation.with_interrupt(
            || {
                let _ = interrupt.shutdown(std::net::Shutdown::Both);
            },
            || protocol::receive_framed(&mut socket, &mut output),
        );
        // A framed terminal outcome, not client stdin EOF, ends the input pump.
        // Cancel before joining, including failures and full backend send buffers.
        control.cancel();
        let joined = sender
            .join()
            .map_err(|_| invalid("SSH input pump panicked"));
        let _ = joined?;
        result
    })
}

/// Exclusive bridge or history stdout. No global stdio lock survives a blocked client.
/// Pipe writes are <= PIPE_BUF after writable readiness; sockets use per-call
/// nonblocking sends. Arbitrary devices/files lack this stop contract.
struct PollOutput {
    fd: std::os::fd::OwnedFd,
    socket: bool,
    operation: Arc<git_rs::process::Operation>,
}

impl PollOutput {
    fn stdout(operation: Arc<git_rs::process::Operation>) -> Result<Option<Self>> {
        use std::os::fd::AsFd;
        let fd = std::io::stdout().as_fd().try_clone_to_owned()?;
        Self::from_fd(fd, operation)
    }

    fn from_fd(
        fd: std::os::fd::OwnedFd,
        operation: Arc<git_rs::process::Operation>,
    ) -> Result<Option<Self>> {
        let kind = rustix::fs::FileType::from_raw_mode(rustix::fs::fstat(&fd)?.st_mode);
        let socket = match kind {
            rustix::fs::FileType::Fifo => false,
            rustix::fs::FileType::Socket
                if rustix::net::sockopt::socket_type(&fd)? == rustix::net::SocketType::STREAM =>
            {
                true
            }
            _ => return Ok(None),
        };
        Ok(Some(Self {
            fd,
            socket,
            operation,
        }))
    }
}

impl Write for PollOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        if bytes.is_empty() {
            return Ok(0);
        }
        loop {
            self.operation.check().map_err(std::io::Error::other)?;
            let mut descriptors = [PollFd::new(&self.fd, PollFlags::OUT)];
            let remaining = self
                .operation
                .deadline()
                .saturating_duration_since(Instant::now());
            let interval = remaining.min(Duration::from_millis(10));
            let timeout = Timespec::try_from(interval).map_err(std::io::Error::other)?;
            poll(&mut descriptors, Some(&timeout))?;
            if descriptors[0].revents().is_empty() {
                continue;
            }
            self.operation.check().map_err(std::io::Error::other)?;
            let bytes = &bytes[..bytes.len().min(4096)];
            let result = if self.socket {
                rustix::net::send(
                    &self.fd,
                    bytes,
                    rustix::net::SendFlags::DONTWAIT | rustix::net::SendFlags::NOSIGNAL,
                )
            } else {
                rustix::io::write(&self.fd, bytes)
            };
            match result {
                Err(rustix::io::Errno::INTR | rustix::io::Errno::AGAIN) => continue,
                result => return result.map_err(Into::into),
            }
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn authorized_keys(args: &[String]) -> Result<()> {
    let mut mapping = String::new();
    fs::File::open(option(args, "--file")?)?
        .take(65537)
        .read_to_string(&mut mapping)?;
    if let Some(line) = auth::authorized_key(
        &mapping,
        &option(args, "--type")?,
        &option(args, "--key")?,
        std::env::current_exe()?
            .to_str()
            .ok_or_else(|| invalid("non UTF-8 executable path"))?,
        &option(args, "--socket")?,
    )? {
        std::io::stdout().lock().write_all(line.as_bytes())?;
    }
    Ok(())
}

fn field(socket: &mut UnixStream) -> Result<String> {
    let packet = protocol::read_packet(socket)?.ok_or_else(|| invalid("missing SSH field"))?;
    if packet.len() > 1024 {
        return Err(invalid("oversized SSH field"));
    }
    Ok(String::from_utf8(packet)?)
}

fn session(mut socket: UnixStream, engine: &Engine) -> Result<()> {
    let operation = git_rs::process::Operation::new(engine.operation_seconds);
    let mut request = operation.enter(|| RequestTimer::start(Transport::Ssh));
    let interrupt = socket.try_clone()?;
    let result = operation.with_interrupt(
        || {
            let _ = interrupt.shutdown(std::net::Shutdown::Both);
        },
        || session_bounded(&mut socket, engine),
    );
    request.outcome(if result.is_ok() {
        Outcome::Success
    } else {
        Outcome::Error
    });
    result
}

fn session_bounded(socket: &mut UnixStream, engine: &Engine) -> Result<()> {
    let timeout = Duration::from_secs(engine.operation_seconds);
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    if field(socket)? != "git-rs-ssh-1" {
        return Err(invalid("unsupported SSH bridge version"));
    }
    let principal = field(socket)?;
    auth::principal(&principal)?;
    let slug = field(socket)?;
    let service = Service::parse(&field(socket)?)?;
    let protocol = field(socket)?;
    let input = socket.try_clone()?;
    if service == Service::Receive {
        // The typed receive entrypoint owns its private terminal frame. It must
        // keep the source/admission receipt through that output and cleanup.
        return engine.receive_ssh(
            &slug,
            &principal,
            &protocol,
            input.into(),
            &mut protocol::Framed(socket),
        );
    }
    git_rs::upload::ssh(
        engine,
        &slug,
        &principal,
        &protocol,
        input.into(),
        socket.try_clone()?.into(),
    )
}

enum HttpIdentity {
    Development(String),
    Basic(auth::HttpCredentials),
    Anonymous,
}

// TcpListener::incoming never ends. A failed accept concerns one attempt,
// not the lifetime of the listener. Pace retries even under fd pressure.
fn accepted<T>(
    incoming: impl Iterator<Item = std::io::Result<T>>,
    failure: ServiceEvent,
) -> impl Iterator<Item = T> {
    incoming.filter_map(move |stream| match stream {
        Ok(stream) => Some(stream),
        Err(_) => {
            metrics::service_event(failure);
            std::thread::sleep(Duration::from_millis(50));
            None
        }
    })
}

fn serve(args: &[String]) -> Result<()> {
    // Rust retains the initial GNU C/ASCII thread locale. Blame::new verifies
    // that producer-bound codeset before workers/listeners; never setlocale or
    // uselocale while serving.
    if std::env::var_os("GIT_RS_PACK_THREADS").is_some() {
        return Err(invalid(
            "GIT_RS_PACK_THREADS is obsolete; use the shared CPU admission configuration",
        ));
    }
    if std::env::var_os("GIT_RS_BLAME_WORKER").is_some() {
        return Err(invalid(
            "GIT_RS_BLAME_WORKER is obsolete; remove it: blame now runs directly in the bounded Rust core executor",
        ));
    }
    let selected_resources = std::env::var_os("GIT_RS_BLAME_RESOURCE_PROFILE");
    let resources = git_rs::blame::ResourceProfile::from_os_value(selected_resources.as_deref())?;
    let selected_receive = std::env::var_os("GIT_RS_RECEIVE_RESOURCE_PROFILE");
    let receive = git_rs::receive::ResourceProfile::from_os_value(selected_receive.as_deref())?;
    let cache_bytes = source_cache_bytes()?;
    let jobs_budget = if resources == git_rs::blame::ResourceProfile::LargeV1
        && !receive.is_bootstrap()
        && std::env::var_os("GIT_RS_SERVING_MEMORY_LIMIT_BYTES").is_some()
    {
        // Static partitions: one large read and one ordinary receive, plus
        // both caches. Leave at least a quarter for runtime and transport.
        let memory = blame_capacity("GIT_RS_SERVING_MEMORY_LIMIT_BYTES", 0)?;
        let derived = blame_capacity(
            "GIT_RS_CACHE_MEMORY_BYTES",
            git_rs::derived_cache::CacheConfig::DEFAULT_MEMORY_BYTES,
        )?;
        Some(
            (memory - memory.div_ceil(4))
                .saturating_sub(cache_bytes)
                .saturating_sub(derived),
        )
    } else {
        None
    };
    let mut blame = git_rs::blame::Blame::new_with_serving_budget(
        blame_capacity("GIT_RS_BLAME_CONCURRENCY", 1)?,
        blame_capacity("GIT_RS_BLAME_WAITERS", 0)?,
        resources,
        receive,
        jobs_budget,
    )?;
    let seconds = operation_seconds()?;
    if let Some(key_file) = std::env::var_os("GIT_RS_BLAME_CHECKPOINT_KEY_FILE") {
        let config = git_rs::derived_cache::CacheConfig::from_env()?;
        // A root read hold covers loading and response consumption, including
        // a slow receiver. A cache probe must not shorten the response window.
        if resources.output_limit() > git_rs::blame::MAX_OUTPUT as usize
            && (config.read_seconds as u64) < seconds
        {
            return Err(invalid(
                "large blame output requires GIT_RS_CACHE_READ_SECONDS >= GIT_RS_OPERATION_SECONDS",
            ));
        }
        blame = blame.with_authenticated_cache(config, Path::new(&key_file))?;
    } else if std::env::var_os("GIT_RS_CACHE_NAMESPACE").is_some() {
        // The cache is optional. Invalid/unavailable cache configuration must not
        // remove the independently bounded local derivation path.
        if let Ok(config) = git_rs::derived_cache::CacheConfig::from_env()
            && (resources.output_limit() <= git_rs::blame::MAX_OUTPUT as usize
                || config.read_seconds as u64 >= seconds)
            && let Ok(cache) = git_rs::derived_cache::DerivedCache::open(config)
        {
            blame = blame.with_cache(cache);
        }
    }
    if let Some(path) = std::env::var_os("GIT_RS_BLAME_WARM_PATH") {
        let path = path
            .to_str()
            .ok_or_else(|| invalid("warm path must be percent-encoded UTF-8"))?;
        blame = blame.with_warming(git_rs::blame::WarmPolicy::one_path(path)?)?;
    }
    metrics::global();
    // Validate credentials before opening any serving listener. Production and
    // fixed-principal development HTTP can never be enabled in the same process.
    let options = paired_options(
        &args[2..],
        &[
            "--socket",
            "--health",
            "--http",
            "--http-credentials",
            "--anonymous-http",
            "--dev-http",
            "--dev-principal",
        ],
    )?;
    let production_http =
        options.contains_key("--http") || options.contains_key("--http-credentials");
    let development_http =
        options.contains_key("--dev-http") || options.contains_key("--dev-principal");
    let anonymous = options
        .get("--anonymous-http")
        .map(|address| (address.to_string(), HttpIdentity::Anonymous));
    if (production_http || anonymous.is_some()) && development_http {
        return Err(invalid(
            "production and development HTTP are mutually exclusive",
        ));
    }
    let http = if production_http {
        let (Some(address), Some(path)) =
            (options.get("--http"), options.get("--http-credentials"))
        else {
            return Err(invalid(
                "production HTTP requires one address and one credential file",
            ));
        };
        Some((
            address.to_string(),
            HttpIdentity::Basic(auth::HttpCredentials::load(Path::new(path))?),
        ))
    } else if development_http {
        let (Some(address), Some(principal)) =
            (options.get("--dev-http"), options.get("--dev-principal"))
        else {
            return Err(invalid(
                "development HTTP requires one address and one principal",
            ));
        };
        let address = http::loopback(address)?;
        auth::principal(principal)?;
        Some((
            address.to_string(),
            HttpIdentity::Development(principal.to_string()),
        ))
    } else {
        None
    };
    if receive.is_bootstrap() && http.is_none() {
        return Err(invalid("bootstrap receive requires a Smart HTTP listener"));
    }
    let socket = PathBuf::from(
        options
            .get("--socket")
            .ok_or_else(|| invalid("missing --socket"))?,
    );
    if receive.is_bootstrap() && cache_bytes > 64 * 1024 * 1024 {
        return Err(invalid(
            "bootstrap receive requires GIT_RS_CACHE_BYTES <= 67108864",
        ));
    }
    let engine = Arc::new(Engine {
        blame,
        store: Store::from_env()?,
        cache: Arc::new(Cache::source(
            cache_bytes,
            resources == git_rs::blame::ResourceProfile::LargeV1,
        )),
        operation_seconds: seconds,
    });
    // Keep startup configuration failures on the bounded CLI diagnostic path;
    // service diagnostics intentionally emit only closed runtime events.
    let _diagnostics = metrics::init_service_logs()?;
    let listener = serving_socket::ServingSocket::bind(&socket)?;
    let active = Admission::new(4);
    if let Some(address) = options.get("--health") {
        health(address, engine.clone(), active.clone())?;
    }
    for (address, identity) in http.into_iter().chain(anonymous) {
        let http = TcpListener::bind(address)?;
        let label = match &identity {
            HttpIdentity::Development(_) => "development HTTP",
            HttpIdentity::Basic(_) => "HTTP",
            HttpIdentity::Anonymous => "anonymous HTTP",
        };
        eprintln!("{label} {}", http.local_addr()?);
        let identity = Arc::new(identity);
        let engine = engine.clone();
        let active = active.clone();
        std::thread::Builder::new().spawn(move || {
            for stream in accepted(http.incoming(), ServiceEvent::HttpAcceptFailed) {
                if let Some(slot) = active.try_admit() {
                    let engine = engine.clone();
                    let identity = identity.clone();
                    // An OS thread rejection drops the closure's socket
                    // and admission slot, without killing the listener.
                    if std::thread::Builder::new()
                        .spawn(move || {
                            let _slot = slot;
                            let result = match identity.as_ref() {
                                HttpIdentity::Development(principal) => {
                                    http::handle(stream, &engine, principal)
                                }
                                HttpIdentity::Basic(credentials) => {
                                    http::handle_authenticated(stream, &engine, credentials)
                                }
                                HttpIdentity::Anonymous => http::handle_anonymous(stream, &engine),
                            };
                            if result.is_err() {
                                metrics::service_event(ServiceEvent::HttpOperationFailed);
                            }
                        })
                        .is_err()
                    {
                        metrics::global().reject(Listener::Http);
                        metrics::service_event(ServiceEvent::RequestThreadStartFailed);
                    }
                } else {
                    metrics::global().reject(Listener::Http);
                }
            }
        })?;
    }
    eprintln!("SSH bridge ready");
    for socket in listener.listener.incoming() {
        let socket = socket?;
        if let Some(slot) = active.try_admit() {
            let engine = engine.clone();
            if std::thread::Builder::new()
                .spawn(move || {
                    let _slot = slot;
                    if session(socket, &engine).is_err() {
                        metrics::service_event(ServiceEvent::SshOperationFailed);
                    }
                })
                .is_err()
            {
                metrics::global().reject(Listener::Ssh);
                metrics::service_event(ServiceEvent::RequestThreadStartFailed);
            }
        } else {
            metrics::global().reject(Listener::Ssh);
        }
    }
    Ok(())
}

fn health(address: &str, engine: Arc<Engine>, active: Arc<Admission>) -> Result<()> {
    let listener = TcpListener::bind(address)?;
    eprintln!("health {}", listener.local_addr()?);
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let updated = ready.clone();
    std::thread::Builder::new().spawn(move || {
        loop {
            let check = git_rs::process::Operation::new(5).enter(metadata::source_initialized);
            updated.store(check.unwrap_or(false), Ordering::Release);
            std::thread::sleep(Duration::from_secs(5));
        }
    })?;
    std::thread::Builder::new().spawn(move || {
        let health_active = Admission::new(8);
        for stream in accepted(listener.incoming(), ServiceEvent::HealthAcceptFailed) {
            // Health requests cannot queue behind one slow peer. Keep a separate
            // bounded budget, so Git admission cannot starve probes either.
            let Some(slot) = health_active.try_admit() else {
                metrics::global().reject(Listener::Health);
                continue;
            };
            let engine = engine.clone();
            let active = active.clone();
            let ready = ready.clone();
            if std::thread::Builder::new()
                .spawn(move || {
                    let _slot = slot;
                    let _ = health_request(stream, &engine, &active, &ready);
                })
                .is_err()
            {
                metrics::global().reject(Listener::Health);
                metrics::service_event(ServiceEvent::RequestThreadStartFailed);
            }
        }
    })?;
    Ok(())
}

fn health_request(
    mut stream: std::net::TcpStream,
    engine: &Engine,
    active: &Admission,
    ready: &std::sync::atomic::AtomicBool,
) -> Result<()> {
    let interrupt = stream.try_clone()?;
    git_rs::process::Operation::new(1).with_interrupt(
        || {
            let _ = interrupt.shutdown(std::net::Shutdown::Both);
        },
        || {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
            let path = health_path(&mut BufReader::new(&mut stream))?;
            let (status, body) = match path.as_str() {
                "/livez" => ("200 OK", "live\n".to_string()),
                "/readyz" if ready.load(Ordering::Acquire) => {
                    ("200 OK", "primary metadata available\n".to_string())
                }
                "/readyz" => (
                    "503 Service Unavailable",
                    "primary metadata unavailable\n".to_string(),
                ),
                "/metrics" => (
                    "200 OK",
                    metrics::global().render(active.active(), engine.cache.allocated()),
                ),
                _ => ("404 Not Found", String::new()),
            };
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )?;
            stream.shutdown(std::net::Shutdown::Write)?;
            Ok(())
        },
    )
}

// Probes share the transport's original one-second absolute interrupt. Consume
// the entire bounded header section before replying; closing with unread TCP
// headers can reset an otherwise successful response. Health never acquires SQL.
fn health_path(input: &mut impl BufRead) -> Result<String> {
    git_rs::health::path(input)
}

fn run() -> Result<()> {
    // History ref names and paths are Git bytes, including non-UTF-8 argv.
    let mut raw = std::env::args_os().collect::<Vec<_>>();
    let history_options = if raw.len() > 4 && raw[1] == "history" {
        raw.split_off(4)
    } else {
        Vec::new()
    };
    let args = raw
        .into_iter()
        .map(|arg| {
            arg.into_string()
                .map_err(|_| invalid("expected UTF-8 argument"))
        })
        .collect::<Result<Vec<_>>>()?;
    let command = args.get(1).map(String::as_str);
    git_rs::capacity_limits::configure()?;
    let _cleanup_logs = match command {
        Some(
            "warm-repository" | "warm-reconcile" | "history" | "backup" | "truncate" | "cleanup",
        ) => metrics::init_cleanup_logs(),
        _ => None,
    };
    match command {
        Some("--version") => {
            println!("git-rs {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("serve") => serve(&args),
        Some("maintenance") => git_rs::maintenance::run(git_rs::maintenance::Options {
            scratch: PathBuf::from(option(&args, "--scratch")?),
            health: option(&args, "--health")?.parse()?,
            once: args.iter().any(|arg| arg == "--once"),
            wait_seconds: if args.iter().any(|arg| arg == "--wait") {
                option(&args, "--wait")?.parse()?
            } else {
                120
            },
        }),
        Some("ssh") => bridge(&args),
        Some("authorized-keys") => authorized_keys(&args),
        Some("migrate") => metadata::migrate(),
        Some("init-source") if args.len() == 5 => {
            let role = (args[2] != "--use-app-credentials").then_some(args[2].as_str());
            git_rs::process::Operation::new(60)
                .enter(|| metadata::initialize_repository_warmer(role, &args[3], &args[4]))
        }
        Some("init-cache") if args.len() == 2 => git_rs::process::Operation::new(30)
            .enter(|| git_rs::derived_cache::DerivedCache::from_env()?.initialize()),
        Some("schema-ready") if args.len() == 2 => {
            git_rs::process::Operation::new(10).enter(|| {
                metadata::require_repository_warmer()?;
                git_rs::derived_cache::DerivedCache::from_env()?.initialized()
            })
        }
        Some("warm-repository") if args.len() == 2 => git_rs::blame::reconcile::run_repository(),
        Some("warm-reconcile") if args.len() == 2 || (args.len() == 3 && args[2] == "--once") => {
            git_rs::blame::reconcile::run(args.len() == 3)
        }
        Some("cache-migrate") if args.len() == 2 => git_rs::process::Operation::new(30)
            .enter(|| git_rs::derived_cache::DerivedCache::from_env()?.migrate()),
        Some("access") => git_rs::access::run(&args[2..]),
        Some("create") if args.len() == 4 => metadata::create(&args[2], &args[3]),
        Some("grant") if args.len() == 7 => {
            metadata::grant(&args[2], &args[3], &args[4], &args[5], args[6].as_bytes())
        }
        Some("cleanup") if args.len() >= 4 => git_rs::process::Operation::new(operation_seconds()?)
            .enter(|| {
                let wait = cleanup_wait(&args[4..])?;
                let mut state = history::cleanup(&args[2], &args[3])?;
                let result = git_rs::maintenance::queue::wait_queued(&mut state, wait.unwrap_or(0));
                println!(
                    "{}\t{}\t{}",
                    state.id,
                    state.state,
                    state.error_code.as_deref().unwrap_or("")
                );
                result
            }),
        Some(action @ ("history" | "backup" | "truncate")) if args.len() >= 4 => {
            let engine = Engine {
                blame: git_rs::blame::Blame::new(1, 0)?,
                store: Store::from_env()?,
                cache: Arc::new(if matches!(action, "backup" | "truncate") {
                    Cache::source(source_cache_bytes()?, false)
                } else {
                    Cache::new(0, 0)
                }),
                operation_seconds: operation_seconds()?,
            };
            let operation = git_rs::process::Operation::new(engine.operation_seconds);
            operation.enter(|| match action {
                "history" => {
                    // Consume pairs so that a literal filename like '--ref' is data.
                    let (mut branch, mut max, mut path) = (None, None, None);
                    let mut options = history_options.iter();
                    while let Some(key) = options.next() {
                        let value = options
                            .next()
                            .ok_or_else(|| invalid("missing history option value"))?
                            .as_bytes();
                        match key.as_bytes() {
                            b"--ref" if branch.is_none() => branch = Some(value),
                            b"--max-commits" if max.is_none() => {
                                max = Some(std::str::from_utf8(value)?.parse()?)
                            }
                            b"--path" if path.is_none() => path = Some(value),
                            _ => return Err(invalid("unknown or duplicate history option")),
                        }
                    }
                    let history = history::list_filtered(
                        &engine,
                        &args[2],
                        &args[3],
                        branch,
                        max.unwrap_or(1_000_000),
                        path,
                    )?;
                    let sink = PollOutput::stdout(operation.clone())?;
                    let mut output: Box<dyn Write> = match sink {
                        Some(sink) => Box::new(BufWriter::with_capacity(4096, sink)),
                        None => Box::new(std::io::stdout().lock()),
                    };
                    for id in history.iter() {
                        git_rs::process::check_operation()?;
                        writeln!(output, "{id}")?;
                    }
                    output.flush()?;
                    history.check()
                }
                "backup" => match &args[4..] {
                    [key, path] if key == "--output" => {
                        history::backup(&engine, &args[2], &args[3], Path::new(path))
                    }
                    _ => Err(invalid("expected backup REPO PRINCIPAL --output PATH")),
                },
                "truncate" => {
                    let (keep, backup, drop_other_refs) = truncate_options(&args)?;
                    if !metadata::source_initialized()? {
                        return Err(invalid(
                            "run git-rs migrate on the writable primary before truncation",
                        ));
                    }
                    history::truncate(&engine, &args[2], &args[3], keep, backup, drop_other_refs)
                }
                _ => Err(invalid("unsupported administration action")),
            })
        }
        _ => Err(invalid(
            "usage: git-rs serve --socket PATH [[--http ADDRESS --http-credentials FILE] [--anonymous-http ADDRESS] | --dev-http 127.0.0.1:PORT --dev-principal NAME] | warm-reconcile [--once] | maintenance --scratch PATH --health ADDRESS [--once --wait SECONDS] | ssh --socket PATH --principal NAME | migrate | cache-migrate | create REPO OWNER | grant REPO ACTOR SUBJECT ROLE PREFIX | access COMMAND | history REPO PRINCIPAL [--ref refs/heads/NAME] [--max-commits COUNT] [--path PATH] | backup REPO PRINCIPAL --output PATH | truncate REPO PRINCIPAL --keep COUNT --backup PATH [--drop-other-refs] | cleanup REPO PRINCIPAL [--wait SECONDS]",
        )),
    }
}

/// A terminal CLI diagnostic may own a blocked sink until process exit, but it
/// must never hold the exiting caller. Service diagnostics remain closed events;
/// neither an unavailable service worker nor a full queue triggers a sync write.
fn report_terminal_failure(error: Box<dyn std::error::Error + Send + Sync>) {
    // Exit follows immediately. Even thread-start failure must not run an
    // arbitrary error destructor on the exiting caller.
    let error = std::mem::ManuallyDrop::new(error);
    let service_record = metrics::terminal_service_record();
    let (done, finished) = std::sync::mpsc::sync_channel(1);
    if std::thread::Builder::new()
        .name("git-rs-terminal-error".into())
        .spawn(move || {
            // Formatting is off-thread too: an error's Display implementation is
            // not a bounded operation. Never join this process-lifetime helper.
            if let Some(record) = service_record {
                // Both serve and maintenance have already stopped their queue.
                let _ = std::io::stderr().write_all(record);
            } else {
                let error = std::mem::ManuallyDrop::into_inner(error);
                eprintln!("git-rs: {error}");
            }
            let _ = done.send(());
        })
        .is_ok()
    {
        let _ = finished.recv_timeout(Duration::from_millis(200));
    }
}

fn main() {
    // The default hook may block indefinitely on stderr before an executor can
    // catch a panic. Do not format untrusted payloads or perform I/O here. The
    // executor turns unwinding into a bounded failed-job acknowledgment.
    std::panic::set_hook(Box::new(|_| {}));
    let timings = metrics::init_timing_logs();
    let result = run();
    drop(timings);
    if let Err(error) = result {
        report_terminal_failure(error);
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use git_rs::process::Operation;

    #[test]
    fn serve_options_keep_flag_shaped_principals_and_paths_literal() {
        let allowed = [
            "--dev-principal",
            "--anonymous-http",
            "--socket",
            "--health",
        ];
        let args = [
            "--socket",
            "--health",
            "--dev-principal",
            "--anonymous-http",
        ]
        .map(String::from);
        let options = paired_options(&args, &allowed).unwrap();
        assert_eq!(options.len(), 2);
        assert_eq!(options["--socket"], "--health");
        assert_eq!(options["--dev-principal"], "--anonymous-http");
        assert!(paired_options(&args[..3], &allowed).is_err());
        let duplicate = ["--socket", "one", "--socket", "two"].map(String::from);
        assert!(paired_options(&duplicate, &allowed).is_err());
    }

    #[test]
    fn full_history_pipe_expires_with_the_original_operation() {
        use rustix::io::Errno;
        use rustix::pipe::{PipeFlags, pipe_with};
        let (_reader, writer) = pipe_with(PipeFlags::CLOEXEC | PipeFlags::NONBLOCK).unwrap();
        loop {
            match rustix::io::write(&writer, &[0; 4096]) {
                Ok(n) => assert!(n > 0),
                Err(Errno::AGAIN) => break,
                Err(error) => panic!("fill pipe: {error}"),
            }
        }
        let deadline = Instant::now() + Duration::from_millis(50);
        let operation = Operation::until(deadline);
        let sink = PollOutput::from_fd(writer, operation).unwrap().unwrap();
        let mut output = BufWriter::with_capacity(4096, sink);
        writeln!(output, "{:040x}", 1).unwrap();
        assert!(output.flush().is_err());
        assert!(Instant::now() >= deadline);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn full_unix_backlog_uses_the_bridge_deadline() {
        use std::os::unix::net::UnixListener;
        let path = std::env::temp_dir().join(git_rs::scratch::identifier().unwrap());
        let listener = UnixListener::bind(&path).unwrap();
        rustix::net::listen(&listener, 0).unwrap();
        // On Linux a zero backlog accepts one connection, then returns EAGAIN
        // on a nonblocking connect until the listener accepts that connection.
        let _first = connect_bridge(&path, &Operation::new(1)).unwrap();
        let deadline = Instant::now() + Duration::from_millis(50);
        let operation = Operation::until(deadline);
        let (send, receive) = std::sync::mpsc::channel();
        let result = std::thread::scope(|scope| {
            scope.spawn(|| send.send(connect_bridge(&path, &operation)).unwrap());
            let result = receive.recv_timeout(Duration::from_secs(2));
            // Release even a regressed blocking connect before joining it.
            drop(listener.accept().unwrap());
            result
        });
        let expired = operation.check().is_err();
        let connected = connect_bridge(&path, &Operation::new(1));
        fs::remove_file(path).unwrap();
        assert!(result.unwrap().is_err() && expired);
        connected.unwrap();
    }

    #[test]
    fn accept_error_does_not_discard_the_next_connection() {
        for event in [
            ServiceEvent::HttpAcceptFailed,
            ServiceEvent::HealthAcceptFailed,
        ] {
            let incoming = [Err(std::io::ErrorKind::ConnectionAborted.into()), Ok(42)];
            assert_eq!(accepted(incoming.into_iter(), event).next(), Some(42));
        }
    }

    #[test]
    fn cleanup_validates_the_whole_option_tail() {
        assert_eq!(cleanup_wait(&[]).unwrap(), None);
        for seconds in [1, 300] {
            let options = ["--wait".into(), seconds.to_string()];
            assert_eq!(cleanup_wait(&options).unwrap(), Some(seconds));
        }
        for tail in [
            "--wait",
            "--wait x",
            "--wait 0",
            "--wait 301",
            "--wait 1 --wait 2",
            "extra",
        ] {
            let options: Vec<_> = tail.split_whitespace().map(String::from).collect();
            assert!(cleanup_wait(&options).is_err());
        }
    }

    #[test]
    fn truncate_only_consumes_explicit_options_after_the_owner() {
        for (repo, owner) in [
            ("--drop-other-refs", "alice"),
            ("repo", "--drop-other-refs"),
            ("--keep", "1"),
        ] {
            let mut args = vec!["git-rs", "truncate", repo, owner];
            args.extend(["--keep", "100", "--backup", "/new"]);
            let mut args: Vec<_> = args.into_iter().map(String::from).collect();
            let expected = (100, Path::new("/new"), false);
            assert_eq!(truncate_options(&args).unwrap(), expected);
            args.push("--drop-other-refs".into());
            assert!(truncate_options(&args).unwrap().2);
            args.push("--drop-other-refs".into());
            assert!(truncate_options(&args).is_err());
        }
    }
}
