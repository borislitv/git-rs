# Dependency sources and provenance

The Cargo manifests and `Cargo.lock` are the executable dependency definition.
Prefer unmodified maintained upstream libraries, with registry checksums or full
immutable revisions. If a library needs changes, keep them and their tests in its
`borislitv` fork, pin the full commit in Cargo and record its upstream base and
licenses. Do not copy dependency code or patch files into this repository. The
only local Cargo dependency is the application's own `crates/git-core`.

## Current source inventory

| Component | Maintained upstream / owned source | Purpose and provenance |
| --- | --- | --- |
| Gitoxide | [GitoxideLabs/gitoxide](https://github.com/GitoxideLabs/gitoxide), [borislitv/gitoxide](https://github.com/borislitv/gitoxide) | Controlled pack/delta/index, packet-line, ref/config/URL validation, admitted traversal, diff and blame; `gitoxide-source.json` binds the revision, controlled sources, package/license closure and upstream base |
| imara-diff | [pascalkuthe/imara-diff](https://github.com/pascalkuthe/imara-diff) | Maintained diff source within the Gitoxide fork; its `gix-imara-diff/UPSTREAM-PROVENANCE.tsv` and Apache-2.0 notice preserve origin |
| Kubert | [olix0r/kubert](https://github.com/olix0r/kubert), [borislitv/kubert](https://github.com/borislitv/kubert) | Named Kubernetes Lease resourceVersion CAS/SSA, bounded operations and monotonic local claim expiry; Apache-2.0, normal root `lease`/`openssl-tls` dependency; `kubert-source.json` and fork `FORK_PROVENANCE.md` |
| iconv-native | [borislitv/iconv-native-rs](https://github.com/borislitv/iconv-native-rs) | Safe wrapper for the matched GNU libc iconv runtime; only `libc-iconv`, no command-line fallback; `codec-source.json` |
| zstd | [gyscos/zstd-rs](https://github.com/gyscos/zstd-rs) | Registry `zstd-safe` and `zstd-sys`; `zstd-source.json` binds both archive checksums, bundled native source, features and notices |
| postcard | [jamesmunns/postcard](https://github.com/jamesmunns/postcard) | Bounded signed history blocks; serde encoding, exact registry checksum in `Cargo.lock` |
| flate2 / zlib-rs | [rust-lang/flate2-rs](https://github.com/rust-lang/flate2-rs), [trifectatechfoundation/zlib-rs](https://github.com/trifectatechfoundation/zlib-rs) | Controlled HTTP gzip decode and maintained compression primitives; registry checksums/features/licenses in `gzip-source.json` |
| rustix | [bytecodealliance/rustix](https://github.com/bytecodealliance/rustix) | Safe owned descriptor, pipe, socket and poll I/O; registry checksum and minimal I/O profile in `rustix-source.json` |
| quick-xml / serde | [tafia/quick-xml](https://github.com/tafia/quick-xml), [serde-rs/serde](https://github.com/serde-rs/serde) | Bounded S3 protocol response parsing; exact resolved versions/checksums in the lockfile |
| kube-client / k8s-openapi | [kube-rs/kube](https://github.com/kube-rs/kube), [Arnavion/k8s-openapi](https://github.com/Arnavion/k8s-openapi) | Typed in-cluster TLS client and API objects; the compiled API feature does not replace qualification against the selected real Kubernetes server |

Gitoxide is the selected `NativeRootV1` blame engine. Stock Gitoxide lost a line on
an independent-root merge; libgit2 preferred a rename over a same-path parent.
The [archived standalone comparison][probe] contains the inputs, lockfile, commands
and results. The [product regression](../crates/git-core/tests/blame.rs) compares
both cases to native Git. Run it when changing the pin. For the other forks and
non-blame callers, prefer a supported upstream API when it satisfies the same byte,
resource and cancellation contracts. Do not reproduce a missing private API in the
application. Codec replacements must also read existing artifacts; Lease changes
must retain the PostgreSQL fence.
The `gix-imara-diff` lock edge retains `hashbrown 0.16.1`; resolving another Gitoxide
revision must not silently change that separately qualified diff dependency.

### Fork review and exit criteria

- **Gitoxide:** the pin also supplies pack/delta budget enforcement, tree-diff
  cancellation and admitted topological traversal. The root and core share IDs,
  `Find` implementations and buffers from this workspace. Switching just one
  caller to a registry crate would give it a second, incompatible set of types.
  Move a coherent set together after checking native blame, malformed input,
  cancellation and peak ownership. The package count is not a count of forks.
- **iconv-native:** [upstream 0.2.0](https://docs.rs/iconv-native/0.2.0/iconv_native/)
  exposes whole-buffer conversion. The streaming converter, verified libc/gconv
  identity and producer binding are still used for bounded native-compatible
  metadata. Require byte parity on invalid and stateful encodings and a bounded
  failure path before removing this dependency.
- **Kubert:** [upstream 0.25.0](https://docs.rs/kubert/0.25.0/src/kubert/lease.rs.html)
  uses wall time for expiry, a `u16` transition counter and per-request timeouts.
  A replacement must pass `tests/leader_dependency.rs`: a metadata-only change
  must not revive an expired observation, 65535 must advance to 65536, and
  `i32::MAX` must fail closed. Keep a single deadline across the CAS operation.
  Reimplementing the election loop locally would just move that maintenance here.
- **zstd:** upstream 8.4.0 exposes frame headers and context sizes through safe
  APIs. The application reserves 4 MiB for compression or 2 MiB for decompression
  plus 64 KiB headroom before creating a context and checks `sizeof` after native
  steps. These are accounting limits for this fixed profile, not an RSS ceiling.
  The source audit checks the resolved graph and the native license files in the
  registry archive; `tools/dependency-notices.py` includes them in the image.

`tools/check-core-source.py` checks source records, normal manifest edges, locked
identities and selected feature profiles. Optional checkout arguments additionally
check the owned remote, exact clean revision, controlled source hashes and notices.
Resolved Cargo metadata is needed for feature-unification checks: direct manifest
features alone do not describe the complete graph. `make vendor-check` exercises
the selected maintained dependency packages separately from application tests.

`tools/dependency-notices.py` consumes offline locked Cargo metadata and exports
bounded source/license records and notice files into the production image under
`/usr/share/git-rs/dependencies/`. Machine-readable source records are also shipped
under `/usr/share/git-rs/sources/`. A metadata graph may include build/test edges;
it is not a dynamic-linkage manifest, license opinion or successful qualification
verdict. Preserve the original notices, including the native zstd selected license.

The Dockerfile pins the Ubuntu base and official Rust component archives. Compiler
and runtime share one OS package transaction, then runtime pruning verifies its
libc/libc-bin/OpenSSL ABI tuple. GNU libc loader/gconv compatibility must be checked
as a complete closure. A pinned base does not freeze later APT security updates;
actual package inventories bind each built image. See [build dependencies](dependencies.md).

The native Git 2.56.0 archive and hash belong only to the external client/oracle
image. They are neither a server dependency nor an acceptable fallback. The
production filesystem inventory, actual runtime lifecycle and independent native
client results are separate evidence; no one of them establishes the others.

Production cache compression uses single-threaded API level `2` (`zstd -2`), with
its declared window/size/checksum/dictionary constraints. Keep
`ZSTD_SYS_USE_PKG_CONFIG` absent, including an empty or `0` value; it must not select
an unrecorded system codec. Source records and qualification remain revision-bound.

[probe]: https://github.com/borislitv/git-rs/tree/ec0853e9411cef838b91454083fdd4d318aece3e/tests/upstream_probe
