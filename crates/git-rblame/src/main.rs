#![forbid(unsafe_code)]
//! Optional Git external command. Only the local client executes native Git.
mod groups;

use percent_encoding::{NON_ALPHANUMERIC, percent_encode};
use reqwest::{Url, header, redirect::Policy};
use std::{
    env,
    ffi::{OsStr, OsString},
    io::{self, Write},
    os::unix::{ffi::OsStrExt, process::CommandExt},
    process::{Command, Stdio},
    time::Duration,
};

const MEDIA: &str = "application/vnd.git-rs.blame-groups-v1+gzip";
const DEFAULT_OUTPUT: usize = 256 << 20;
const MAX_OUTPUT: usize = 2 << 30;
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Default)]
struct Options {
    revision: Option<OsString>,
    path: OsString,
    range: Option<(usize, usize)>,
    porcelain: bool,
}

impl Options {
    fn parse(args: &[OsString]) -> Result<Self> {
        let mut options = Self::default();
        let mut args = args.iter();
        let mut positional = Vec::new();
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--") => {
                    options.path = args.next().ok_or("missing path")?.clone();
                    if args.next().is_some() {
                        return Err("expected one path");
                    }
                    break;
                }
                Some("--line-porcelain") => options.porcelain = true,
                Some("--root" | "--no-textconv" | "--diff-algorithm=myers") => (),
                Some("-L") if options.range.is_none() => {
                    let (a, b) = args
                        .next()
                        .and_then(|a| a.to_str())
                        .and_then(|s| s.split_once(','))
                        .ok_or("expected -L START,END")?;
                    let parse = |s: &str| {
                        s.parse::<u32>()
                            .ok()
                            .filter(|v| *v > 0 && !s.starts_with('+'))
                            .ok_or("invalid line range")
                    };
                    let (a, b) = (parse(a)?, parse(b)?);
                    if a > b {
                        return Err("invalid line range");
                    }
                    options.range = Some((a as usize, b as usize));
                }
                _ if arg.as_bytes().starts_with(b"-") => return Err("unsupported server option"),
                _ => positional.push(arg),
            }
        }
        if options.path.is_empty() {
            options.path = positional.pop().ok_or("missing path")?.clone();
        }
        options.revision = positional.pop().cloned();
        if !positional.is_empty()
            || options
                .path
                .as_bytes()
                .split(|b| *b == b'/')
                .any(|p| matches!(p, b"" | b"." | b".."))
        {
            return Err("expected a literal relative path");
        }
        Ok(options)
    }
}

fn git(args: &[&OsStr]) -> Result<Vec<u8>> {
    let result = Command::new("git")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|_| "Git unavailable")?;
    if !result.status.success() {
        return Err("local Git lookup failed");
    }
    Ok(result.stdout)
}

fn line(args: &[&OsStr]) -> Result<Vec<u8>> {
    let mut bytes = git(args)?;
    if bytes.pop() != Some(b'\n') {
        return Err("invalid Git response");
    }
    Ok(bytes)
}

fn config(name: &str) -> Result<String> {
    String::from_utf8(line(&["config".as_ref(), "--get".as_ref(), name.as_ref()])?)
        .map_err(|_| "invalid configuration")
}

fn number(
    name: &str,
    default: usize,
    min: usize,
    max: usize,
    error: &'static str,
) -> Result<usize> {
    // Let Git distinguish an absent setting from an empty or malformed one.
    let bytes = line(&[
        "config".as_ref(),
        "--get".as_ref(),
        "--default".as_ref(),
        OsStr::new(&default.to_string()),
        name.as_ref(),
    ])?;
    std::str::from_utf8(&bytes)
        .ok()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|n| (min..=max).contains(n))
        .ok_or(error)
}

fn endpoint(raw: &str) -> Result<Url> {
    let bad = "expected a clean https://host/repo.git or https://host/ URL";
    if raw.chars().any(|c| c.is_control() || c.is_whitespace()) || raw.contains(['%', '@', '\\']) {
        return Err(bad);
    }
    let url = Url::parse(raw).map_err(|_| bad)?;
    let local = url.scheme() == "http" && url.host_str() == Some("127.0.0.1");
    if (!local && url.scheme() != "https")
        || url.host().is_none()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
        || (url.path() != "/" && !url.path().ends_with(".git"))
    {
        return Err(bad);
    }
    Ok(url)
}

fn credentials(url: &Url) -> Result<(String, String)> {
    let error = "Git credential lookup failed";
    let mut child = Command::new("git")
        .args(["credential", "fill"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| error)?;
    let written = writeln!(child.stdin.take().expect("piped input"), "url={url}\n");
    let result = child.wait_with_output().map_err(|_| error)?;
    if written.is_err() || !result.status.success() {
        return Err(error);
    }
    let data = std::str::from_utf8(&result.stdout).map_err(|_| error)?;
    let field = |key| {
        data.lines()
            .find_map(|s| s.strip_prefix(key))
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .ok_or(error)
    };
    Ok((field("username=")?, field("password=")?))
}

async fn request(
    mut url: Url,
    commit: &str,
    path: &[u8],
    range: Option<(usize, usize)>,
    limit: usize,
    timeout: Duration,
) -> Result<Vec<u8>> {
    let anonymous = url.scheme() == "http" && config("rblame.anonymous").as_deref() == Ok("true");
    let auth = if anonymous {
        None
    } else {
        Some(credentials(&url)?)
    };
    url.set_path(&format!(
        "{}/blame/{commit}",
        url.path().trim_end_matches('/')
    ));
    url.set_query(Some(&format!(
        "path={}",
        percent_encode(path, NON_ALPHANUMERIC)
    )));
    let client = reqwest::Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(5))
        .timeout(timeout)
        .build()
        .map_err(|_| "HTTP initialization failed")?;
    let mut get = client.get(url).header(header::ACCEPT, MEDIA);
    if let Some((username, password)) = auth {
        get = get.basic_auth(username, Some(password));
    }
    if let Some((a, b)) = range {
        get = get.header("x-git-rs-lines", format!("{a}-{b}"));
    }
    let mut response = get.send().await.map_err(|_| "server unavailable")?;
    match response.status().as_u16() {
        200 => (),
        401 | 403 => return Err("access denied"),
        404 => return Err("commit or path unavailable on server"),
        _ => return Err("server did not complete blame"),
    }
    if !response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|v| v == MEDIA)
    {
        return Err("server lacks compact blame support");
    }
    let mut body = groups::Body::new(limit);
    while let Some(chunk) = response.chunk().await.map_err(|_| "incomplete response")? {
        body.push(&chunk)?;
    }
    body.finish()
}

fn local_blob(spec: &OsStr, id: &str, path: &[u8], options: &Options) -> Result<groups::Blob> {
    let size = line(&["cat-file".as_ref(), "-s".as_ref(), spec])?;
    let size = std::str::from_utf8(&size)
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n <= 128 << 20)
        .ok_or("unsupported blob size")?;
    let mut child = Command::new("git")
        .args(["cat-file", "blob"])
        .arg(spec)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "Git unavailable")?;
    // Drop the reader before waiting, including on an early size/read error.
    let stdout = child.stdout.take().expect("piped output");
    let result = groups::read_blob(stdout, size, id, path, options);
    if !child.wait().map_err(|_| "Git unavailable")?.success() {
        return Err("local Git lookup failed");
    }
    result
}

fn remote(args: &[OsString]) -> Result<groups::Answer> {
    let options = Options::parse(args)?;
    let url = endpoint(&config("rblame.url").map_err(|_| "configure rblame.url in this clone")?)?;
    let limit = number(
        "rblame.maxOutputBytes",
        DEFAULT_OUTPUT,
        DEFAULT_OUTPUT,
        MAX_OUTPUT,
        "rblame.maxOutputBytes must be decimal bytes from 268435456 to 2147483648",
    )?;
    let timeout = number(
        "rblame.timeoutSeconds",
        120,
        1,
        3600,
        "rblame.timeoutSeconds must be decimal seconds from 1 to 3600",
    )?;
    let mut revision = options.revision.clone().unwrap_or_else(|| "HEAD".into());
    revision.push("^{commit}");
    let id = String::from_utf8(line(&[
        "rev-parse".as_ref(),
        "--verify".as_ref(),
        "--end-of-options".as_ref(),
        &revision,
    ])?)
    .map_err(|_| "invalid revision")?;
    if id.len() != 40 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("expected SHA-1 history");
    }
    if options.revision.is_none()
        && !git(&[
            "--literal-pathspecs".as_ref(),
            "status".as_ref(),
            "--porcelain".as_ref(),
            "--".as_ref(),
            &options.path,
        ])?
        .is_empty()
    {
        return Err("uncommitted changes");
    }
    let mut path = line(&["rev-parse".as_ref(), "--show-prefix".as_ref()])?;
    path.extend_from_slice(options.path.as_bytes());
    let mut spec = OsString::from(format!("{id}:"));
    spec.push(OsStr::from_bytes(&path));
    let blob = local_blob(&spec, &id, &path, &options)?;
    let headers = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "runtime unavailable")?
        .block_on(request(
            url,
            &id,
            &path,
            options.range,
            limit,
            Duration::from_secs(timeout as u64),
        ))?;
    groups::prepare(headers, blob, &options, limit)
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let mut args = args.as_slice();
    if args.first().is_some_and(|v| v == "--version") {
        println!("git-rblame {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if args.is_empty() || args[0] == "--help" || args[0] == "-h" {
        println!(
            "git rblame [--require-server] [--line-porcelain] [-L START,END] [REV] [--] FILE\n\
             Set git config --local rblame.url https://host/repo.git to enable server assistance.\n\
             rblame.maxOutputBytes: decimal bytes from {DEFAULT_OUTPUT} (default) to {MAX_OUTPUT}.\n\
             rblame.timeoutSeconds: 1 to 3600 seconds (default 120)."
        );
        return Ok(());
    }
    let strict = args[0] == "--require-server";
    if strict {
        args = &args[1..];
    }
    match remote(args) {
        Ok(answer) => {
            let mut out = io::BufWriter::with_capacity(64 * 1024, io::stdout().lock());
            answer.write_to(&mut out)?;
            out.flush()
        }
        Err(reason) if strict => {
            eprintln!("git-rblame: {reason}");
            std::process::exit(1)
        }
        Err(reason) => {
            eprintln!("git-rblame: {reason}; running local git blame");
            Err(Command::new("git").arg("blame").args(args).exec())
        }
    }
}
