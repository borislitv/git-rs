# git rblame

Install the optional Git external command from the same GitHub release as the
server. Linux amd64 builds target Ubuntu 24.04 with OpenSSL 3. Native Git must
be on `PATH`. Download `SHA256SUMS` and the matching archive to a clean directory:

```sh
version=0.1.19
archive=git-rblame-$version-linux-amd64.tar.gz
gh release download "v$version" -R borislitv/git-rs -p "$archive" -p SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf "$archive" git-rblame
install -Dm755 git-rblame "$HOME/.local/bin/git-rblame"
export PATH="$HOME/.local/bin:$PATH"
git rblame --version
```

In each clone, explicitly select the trusted HTTPS repository URL. This also
works with an SSH checkout. For an origin-root repository use `https://host/`.
Set up the normal Git credential helper for that HTTP origin first. The client
uses `git credential fill` with terminal prompts disabled. Never put tokens in
the URL. Only literal `127.0.0.1` permits plaintext HTTP for a private tunnel
or local testing; `rblame.anonymous=true` is only for loopback development.
Redirects and automatic proxy discovery are disabled.

```sh
git config --local rblame.url https://git.example.invalid/team/project.git
git rblame src/lib.rs
git rblame -L 10,30 HEAD~3 -- src/lib.rs
git rblame --require-server --line-porcelain HEAD -- src/lib.rs
```

Default remote display: abbreviated commit, author, line and local content.
For machine comparison use `--line-porcelain`; the server profile corresponds
to `git blame --root --line-porcelain --diff-algorithm=myers --no-textconv REV -- FILE`
with normal Git defaults (no mailmap or ignore-revision customizations). One
numeric `-L START,END` is supported. Give a literal path relative to the current
directory, without `.` or `..` components. From a subdirectory, use the following
form for a path relative to the repository root:

```sh
git -C "$(git rev-parse --show-toplevel)" rblame --require-server HEAD -- src/lib.rs
```

`git blame` itself stays local.

For a server configured for larger annotations, raise the client limit explicitly:
`git -c rblame.maxOutputBytes=2147483648 rblame --require-server --line-porcelain HEAD -- path`.
Use decimal bytes from 268435456 (default) through 2147483648. The limit applies
separately to the compressed response, decoded headers and rendered selection.
Set `rblame.timeoutSeconds` to allow a longer server request (1–3600 seconds,
default 120). The client validates the whole response and the rendered size
before writing the first byte.

If the file has uncommitted changes and no explicit revision was given, Git
handles the working tree locally. Unsupported options, missing credentials,
unpublished commits, a missing endpoint or an invalid/incomplete response also
fall back to `git blame` with the original arguments and a message on stderr.
Put `--require-server` first for a nonzero exit instead. Supply an explicit
revision for a committed snapshot even when the working tree has changed.

## Transport

The [authenticated blame endpoint](blame.md) accepts
`Accept: application/vnd.git-rs.blame-groups-v1+gzip` and optionally
`X-Git-Rs-Lines: START-END`. It projects the same complete verified answer,
including only intersecting native groups, each with its four-field header
and metadata through `filename`. Compression shares repeated metadata across
groups. File contents stay in the clone. The gzip member ends with `end\n`
and a binary SHA-256 over the requested lowercase 40-byte commit hex, raw path,
NUL and blob bytes (one LF added to a nonempty unterminated final line).
The client checks framing, digest, coverage and size before displaying any output.
TLS authenticates the server; the digest checks agreement with the local blob.
Range selection reduces the response, not the cold server computation. Even
for one line the client reads and hashes the entire local committed blob. The
normal full-response endpoint and existing cache keys remain available.
