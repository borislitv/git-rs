# git-rs

Experimental stateless Git backend in safe Rust, backed by PostgreSQL and S3-compatible storage.

Ordinary Git clients connect through SSH or Smart HTTP behind a TLS gateway.
Application replicas have no persistent repository
volume: PostgreSQL stores authoritative refs/permissions and S3 stores immutable native Git
pack/idx objects. Requests use bounded Rust-owned buffers and immutable object-store ranges. Optional
independently configured PostgreSQL/S3 derived artifacts can share complete blame
bodies and authenticated completed work; they never replace source authorization.

**Status: experimental prerelease, not a production HA certification.** Read
[operations, recovery and limits](OPERATIONS.md) before storing important data.

## Architecture

```text
Git client / ssh-agent
        | SSH public-key authentication
        v
OpenSSH sidecar -- restricted principal + private Unix socket --> safe Rust backend
                                                                 |         |
                                                   refs/catalog  |         | pack/idx
                                                                 v         v
                                                        PostgreSQL       HTTPS S3
                                                        (CNPG)           (Ceph RGW)
```

- Safe Rust with Tokio, tokio-postgres and a bounded SQL pool; `unsafe_code` is forbidden.
  SQL runs in-process, with verified TLS and no SQL subprocess. The shared core uses
  maintained Gitoxide pack, delta, ref-name, graph, traversal and blame libraries.
  Blame path resolution, metadata, ancestry, attribution and complete porcelain run
  in the pinned Rust core over demand-acquired verified objects. Header probes do
  not inflate full blobs or spawn Git.
  Receive/upload protocols, strict ingestion, history and bundle output run in Rust.
  The production image contains no native Git executable, helpers or client repositories;
  native Git is an external compatibility client and test oracle. See the
  [data-plane contracts and qualification scope](docs/rust-data-plane.md).
- S3 uses a shared in-process HTTP client and the official AWS SigV4 signer. Pack transfers stream
  through bounded buffers; connections are reused, and cancellation drops partial responses.
  HTTPS verifies the certificate chain and hostname; requests do not follow redirects or retry.
- A push uploads immutable objects, then publishes the complete ref update and pack catalog in
  one SQL transaction with authorization and old-OID compare-and-swap. Every push is all-or-nothing,
  including clients that do not request `--atomic`.
- Readers/writers take durable database leases. Explicit maintenance requires an exclusive lease;
  connection loss leaves the lease until expiry rather than prematurely releasing a reader.
  Upload, history and backup use the refs and packs from one leased snapshot. A concurrent
  push can advance refs without interrupting that read. Each Smart HTTP request takes its
  own authorized snapshot; discovery does not grant access to objects in a later request.
- Concurrent operations share one bounded CPU runtime and a RAM LRU/singleflight range cache.
  With an explicit serving memory limit, `large-v1` reserves one ordinary HTTP/SSH
  push slot alongside one reader. For an empty repository, [multipart bootstrap](docs/large-receive.md)
  streams a private pack to S3 and validates authenticated ranges before publication.
  Evicted reader pins retain their actual capacity charge. No request bare repository,
  pack-file materialization or filesystem cache is required; cold replicas read SQL/S3.
- Rust-generated native-compatible bundles, ordered history and owner-only history truncation
  preserve leased source ownership. Source cleanup is a durable job run by a separately elected
  same-binary maintenance Deployment, never synchronous serving-path deletion.
- Supported fetch behavior includes Git protocol v0/v1/v2, shallow clones, tags and notes.
  SSH and authenticated Smart HTTP share [user, service and group grants](OPERATIONS.md#repository-administration).
  A separate, optional listener supports [anonymous clone and fetch](OPERATIONS.md#anonymous-http-listener)
  only for explicitly selected repositories.

### Path history and imported repositories

Convert legacy histories (for example CVS) to ordinary Git commits and refs before pushing.
Keep revision mappings and conversion policy with the importer. The server uses the same
merge graph, byte paths, access checks and backup format for imported and native repositories.

Use [ordinary Git](#native-client-usage) for path history and blame. On the server,
[history `--path`](OPERATIONS.md#native-compatible-backups-and-ordered-history) is an
administrative query with a different merge policy: it compares tree entries against
the first parent while walking every side branch. The [repository warmer](docs/warm-reconcile-runtime.md)
can share signed parent and changed-path blocks across processes. The query still
verifies the full commit inventory; it can skip tree comparisons for known misses.

## Releases and Helm

**0.1.19** speeds up blame for individual files with long histories and reports
[graph progress](docs/warm-reconcile-runtime.md#deep-merge-histories) during
long reads. Upgrade readers and warmers together and allow a cold blame pass.
No schema change from 0.1.18.

**0.1.18** reduces repeated work on fragmented edits, wide trees and repositories
with many packs. Warming shares cached reads and skips completed work across
turns. [Refresh both databases](OPERATIONS.md#elected-source-maintenance-and-schema-upgrade)
before upgrading readers and workers. Allow a cold blame pass for the new producer.

**0.1.17** starts long histories in the first wave of parallel
[graph warming](docs/warm-reconcile-runtime.md#deep-merge-histories).
Set `repositoryWarmer.graphPublishSeconds` to give large results more time
to reach the cache without extending individual reader holds. Upgrade readers
and warmers together and rewarm blame. No schema change from 0.1.16.

**0.1.16** fixes blame on large, fragmented changes and reduces repeated work
on unchanged history. A [dedicated graph warmer](docs/warm-reconcile-runtime.md#deep-merge-histories)
can now spend up to seven days on a path. Upgrade readers and warmers together
and rewarm the new producer. No schema change from 0.1.15.

**0.1.15** adds [dedicated merge-history warming](docs/warm-reconcile-runtime.md#deep-merge-histories)
and configurable [complete annotation limits](OPERATIONS.md#catalog-capacity).
Drain old processes and [refresh both schemas](OPERATIONS.md#source-layout-3)
before restarting readers and writers.

**0.1.14** lets an operator [size a large catalog](OPERATIONS.md#catalog-capacity)
without rebuilding the server. Adaptive warming shares work across due repositories.
Run `git-rs migrate` before starting the new workers, including on layout 3.

**0.1.13** lets overlapping clones and fetches wait for the busy reader
instead of immediately dropping the connection. The [waiting limits](OPERATIONS.md#serving-memory-sizing)
preserve the existing CPU and push budgets. No schema change from 0.1.12.

**0.1.12** reduces CPU work when clones and backups read scattered entries
from large packs. The complete pack and each reused range are still verified.
No schema change from 0.1.11.

**0.1.11** lets ordinary pushes reuse previously validated tips. Maintenance
can compact groups of similar-sized packs and leave large packs in place.
Full clones and backups can stream larger histories within the catalog and
resource limits. The chart adds an optional Grafana dashboard and PodMonitor.
Drain old processes and [run `git-rs migrate`](OPERATIONS.md#source-layout-3)
even on layout 3 before restarting with matching binaries. Migration preserves
existing data; [older histories](docs/large-receive.md#re-importing-older-repositories)
still need validation before a push can reuse their tips. Maintenance elects its
worker in PostgreSQL; remove old Kubernetes Lease and API-access settings from values.
Rewarm blame after this engine update. A server-only version bump no longer changes
artifact compatibility; engine, codec and native-runtime changes still do.

**0.1.10** adds group membership, multiple write prefixes and `git-rs access` for
operators and automation. Anonymous HTTP and the custom SSH adapter default to off.
Drain old processes and [migrate the source database to layout 3](OPERATIONS.md#source-layout-3)
before enabling the new runtime. Refresh dedicated warmer bindings and rewarm with
the new producer. This release also fixes shallow fetches across merges.

**0.1.9** keeps clone, fetch and history snapshots usable across concurrent
pushes. A `large-v1` server with an explicit memory limit reserves one ordinary
push slot alongside its reader. The opt-in `multipart-bootstrap-v1` profile
streams the first HTTP pack into private S3 storage and validates it by range
before publishing refs. See [limits and sizing](docs/large-receive.md).
Upgrade readers and warmers together and rewarm the new producer. No schema change.

**0.1.8** fixes premature EOF during clone and fetch when the outgoing pack
includes a complete delta chain that is expensive to reconstruct. Backup can
copy the same chains and reuse immutable source ranges within an export.
Reconstructing missing bases still enforces the full decode limits. Upgrade
readers and warmers together and rewarm the new producer. No schema change.

**0.1.7** lets a reader answer blame after a push using a signed ancestor
index and local edits, before the worker publishes the new tip. It also fixes
blame for regular files that replace submodule entries. Upgrade
readers and warmers together and rewarm the new producer. No schema change.

**0.1.6** reuses parsed pack indexes on repeated reads and checks ordinary
source leases and permissions in one SQL snapshot. Upgrade both readers and
warmers and rewarm the new producer. No schema change from 0.1.5.

**0.1.5** reuses verified group headers across ranges on the same reader.
The first request still verifies the signed lineage and the full blob. Upgrade
readers and warmers together and rewarm the new producer. No schema change.

**0.1.4** fixes adaptive blame attribution around repeated lines before a shared
tail. Versions 0.1.2 and 0.1.3 can assign those lines to a different commit than
Git. Upgrade both readers and warmers and rewarm with the corrected producer.
No database migration is needed when upgrading from 0.1.3.

**0.1.3** reuses prepared lines inside each adaptive window and batches lane-local
memory reservations against the job budget. The new producer needs a fresh warm
pass. The database layouts and client protocol are unchanged from 0.1.2.

**0.1.2** adds [adaptive repository warming](docs/warm-reconcile-runtime.md#adaptive-repository-warming):
resumable linear blame, indexed group reads, shared pack decoding and a PostgreSQL
work queue. Existing installations must run `git-rs migrate` before `init-source`.
**0.1.1** ships [git rblame](docs/rblame.md) alongside the runtime and chart,
adds incremental warming across readable repositories and supports persistent
blame results, attribution maps and signed history blocks.
**0.1.0-rc.6** added an [opt-in multipart bootstrap profile](docs/large-receive.md)
for the first Smart HTTP push to an empty repository. It drops the fixed HTTP
receive body ceiling for that profile and verifies the stored pack before
publishing refs. Existing profiles keep their limits.
The [repository HA profile](charts/git-rs/examples/repository-ha.yaml)
bootstraps independent source and cache databases and defaults to one repository-wide warmer.
The release workflow pins the verified server image digest in the packaged chart.
Use the **0.1.19** release with this revision's examples:

| Artifact | Location |
| --- | --- |
| Runtime image, Linux amd64 | `ghcr.io/borislitv/git-rs:0.1.19` |
| OCI application chart | `oci://ghcr.io/borislitv/charts/git-rs` |
| Chart archive, checksums, provenance | [GitHub Releases](https://github.com/borislitv/git-rs/releases) |

```sh
helm pull oci://ghcr.io/borislitv/charts/git-rs --version 0.1.19
helm show values oci://ghcr.io/borislitv/charts/git-rs --version 0.1.19
```

The chart is **independent, with `dependencies: []`**. It directly renders optional CNPG Cluster,
Barman ObjectStore/ScheduledBackup and a namespaced ObjectBucketClaim. Ceph, RGW, its bucket
StorageClass, operators and CRDs are existing platform infrastructure, not installed by this chart.
Configure the S3 endpoint explicitly and use a platform-managed Retain bucket class.
HTTPS remains the default.

- [Chart configuration and installation](charts/git-rs/README.md).
- [CNPG + existing Ceph/RGW bucket provisioning example](charts/git-rs/values-example.yaml).
- [External TLS PostgreSQL/S3 example](charts/git-rs/values-external.example.yaml).

Pull requests run focused HTTP/S3 and Helm checks. Tags run those checks, build the exact runtime
image and exercise a synthetic authenticated native push and clone at `/` with PostgreSQL and S3.
The release workflow creates or resumes a single draft for the verified tag before pushing
either GHCR package. It publishes the draft with the current checksums and notes only after
anonymous pulls succeed. Leave the draft and tag under the workflow's sole control until it
finishes; GitHub Releases and GHCR do not share an atomic update. The full runtime qualification stays available
via **Run workflow** in the CI workflow (`gh workflow run ci.yaml --ref <branch>`); it does not
run on each push or tag. First-time GHCR
packages may require their owner to select **public** visibility in package settings and rerun the
failed release job. A public repository alone does not make new packages public. See
[GitHub package visibility](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)
and [current package billing](https://docs.github.com/en/billing/concepts/product-billing/github-packages).

## Native client usage

The default sidecar uses the shared OpenSSH account `git-rs`; server-managed public-key mappings select each logical
principal. Existing OpenSSH agents and hardware-backed keys work through normal SSH authentication.
Verify the server host key through a trusted channel before connecting.

```sh
git clone git-rs@git.example.invalid:team/project.git
cd project
git fetch origin
git log -- src/lib.rs
git blame -- src/lib.rs
git push origin main
```

The supported URL form is `USER@HOST:relative/slug.git`. Slugs are logical names, not server
filesystem paths: slash-separated ASCII letters, digits, `_` and `-`, at most 200 bytes. Absolute
paths, traversal, arbitrary SSH commands and shell sessions are rejected.

For authenticated HTTPS, configure the chart's `http` and `httpRoute` settings and use an ordinary
Git credential helper with a server-issued principal/token. Do not embed tokens in URLs or flags:

```sh
git clone https://git.example.invalid/team/project.git
```

`git log` and `git blame` operate on the clone. In a full clone, Git can build
its own [commit-graph](https://git-scm.com/docs/git-commit-graph) with changed-path
Bloom filters. For example, with Git 2.56, run these **inside the clone**:

```sh
git config --local fetch.writeCommitGraph true
git config --local commitGraph.changedPaths true
git commit-graph write --reachable --changed-paths
git commit-graph verify
```

Subsequent fetches can update the graph incrementally. For a manual refresh use
`git commit-graph write --reachable --changed-paths --split` after fetching.
These settings are per clone. Filters can skip unrelated changes; a file edited
in every commit can still require every diff. Git transfers normal objects and
refs. The server's optional caches are independent of this local index.

For files edited in many commits, the optional [git rblame](docs/rblame.md)
extension can retrieve shared attribution and combine it with local file bytes.

The gateway terminates HTTPS, preserves `Authorization`, and connects over a trusted/encrypted
path to the backend. The application HTTP listener is plaintext; HTTPRoute alone supplies neither
authentication nor transport encryption. See [credential setup](OPERATIONS.md#authenticated-http-listener).

The same authenticated listener provides [complete immutable blame](docs/blame.md) for a
published commit and literal file path. The Rust core produces complete line-porcelain
output with bounded admission, payload size and operation lifetime. External worker
selection is obsolete and rejected. The default NativeRootV1 profile enables five
request-local tuning switches. See the [profile and its limits](docs/rust-data-plane.md).
Optional authenticated checkpoints and post-confirmation
one-path warming are described in [operations](OPERATIONS.md#authenticated-checkpoints-and-warming);
persisted reuse remains independently configured, not enabled by the tuning profile.

Prometheus request, phase, detailed stage, dependency, subprocess and cache metrics are available
at `/metrics` on the internal health listener. Opt-in correlated timing records use a bounded,
lossy background writer. See [metrics, timing logs and scrape configuration](docs/metrics.md).

## Prebuilt VM evaluation

Use the supplied Linux amd64 VM package to try push, clone, fetch, pull and complete
blame without a Rust toolchain. Verify `SHA256SUMS`, load `git-rs-runtime.tar` and
select the immutable image ID from `release.json`. The persistent launcher preserves
its PostgreSQL/S3 volumes and credentials across stop/start. See the
[VM instructions](examples/playground/README.md) for the complete two-client flow,
loopback-only access, restart verification and explicit prebuilt-image upgrades.
A package manifest binds inputs; release qualification evidence is separate.

## Developer build and verification

Requires Linux, Rust **1.99+**, Python **3.13+** with `venv` and OpenSSL development headers/pkg-config for builds/checks.
`make check` imports PyYAML for the Kubernetes controller contracts.
External compatibility fixtures use Git **2.56.0** and OpenSSH server/client in the
separate `test` image. The production runtime does not install native Git or GNU timeout.
Bounded-memory Rust tests also require util-linux **`/usr/bin/prlimit`**.
Build and runtime use Ubuntu **26.04**. The Dockerfile
checks official Rust/Git archive hashes, upgrades distribution packages and records the installed
runtime inventory. [Dependency qualification](docs/dependencies.md) distinguishes reproducibility
from security freshness; scheduled rebuilds are still necessary.

```sh
cargo fetch --locked
cargo build --release --offline --locked
python3 -m venv .local/check-python
. .local/check-python/bin/activate
python3 -m pip install PyYAML==6.0.3
make check
docker build --build-arg "VCS_REF=$(git rev-parse HEAD)" --target release -t git-rs:dev .
```

Black-box tests use only generated identities, synthetic repositories and disposable local
PostgreSQL/Versity containers. CI transfers four commit-bound image roles: the
builder, external client/oracle, production runtime and explicit Git-free fixture
runtime. Qualification consumes these prebuilt inputs; it never builds inside a
measurement phase. See [runtime contracts](docs/runtime-contracts.md) for the
independent systemd bounds, serial SQL contracts, Kubernetes 1.37 and exact cleanup.

```sh
make bench                 # release-mode RAM-cache microbenchmark
python3 -m pip install jsonschema==4.26.0  # same virtual environment as make check
make chart                 # Helm 4.3.1 and 3.22.1 compatibility in CI
python3 tests/chart.py --operator-schemas  # opt-in network check of public pinned CRD schemas
```

The integration phase holds back a native-generated pack's final byte for
125 seconds, then requires confirmed two-ref publication, native clone/fsck and lease release
within a configured 180-second budget. CI includes this wall-clock deadline check.
The `test-server` image adds only explicitly selected observer/receive fixtures;
ordinary serving still runs the unmodified production image. Kubernetes smoke uses
an independent oracle pod, verifies runtime image digests, performs a schema-first
maintenance enablement and checks standby readiness, leader replacement and queued
cleanup. The maintenance phase exercises renewal failure and same-pod takeover.
These are verification definitions, not a successful-run or production HA claim;
inspect the exact source, binary/image identities, inventory, outcomes and cleanup evidence.

## Current limits

- All data-plane paths use demand-acquired indexes and bounded immutable ranges.
  Object selection, indexes, graph work, decoded objects and output share explicit
  admission; exceeding a bound is an error, not a native fallback or whole-pack allocation.
- Git SHA-1 repositories only; four admitted requests per serving process; operation deadline
  defaults to 120 seconds and is configurable from 1 to 3600 seconds;
  incoming pack/body up to 4 GiB on the baseline profile. [HTTP bootstrap profiles](docs/large-receive.md)
  have separate body, pack and memory limits. Durable holds cover the remaining operation plus a
  30-second cleanup margin; longer operations also extend crash-recovery maintenance delays.
- `GIT_RS_PACK_THREADS` and `GIT_RS_BLAME_WORKER` are obsolete and rejected.
  `GIT_RS_BLAME_CONCURRENCY`/`GIT_RS_BLAME_WAITERS` configure the shared CPU runtime:
  default one worker/no queue, at most four total slots. Increasing admission does not raise quotas.
- Blame defaults to one executing job and no queue, with a 128 MiB uncompressed-blob
  limit and a 256 MiB complete-output limit. Optional complete-body/checkpoint reuse
  still requires source holds and fresh fences. Jobs have finite independent lifetimes;
  waiters retain their individual deadlines. Warming is disabled by default.
- The serving RAM range cache defaults to 64 MiB with up to 16,384 lookup slots
  and up to 256 concurrent shared fills. The entry
  limit is 8 MiB for `baseline-v1`; `large-v1` uses half the configured capacity clamped
  to 8–128 MiB. Fills, metadata and evicted-but-live pins retain their byte charges.
  This is backing-capacity accounting, not a process/pod RSS or allocator-overhead guarantee.
- Default branch `main` is protected from deletion/rewind, including owner pushes. Read access
  is repository-wide; ref write prefixes do not hide objects or branches from readers.
- Source schema v3 preserves the existing grants, maintenance fences, jobs, journals and retired
  identities. Upgrade with maintenance disabled. Downgrading the source layout is unsupported.
  Derived-cache migrations remain independent.
- No Git LFS service, filtered clone promises, operator-managed
  coordinated PITR, version-aware object purge or automatic serving-path garbage collection.
- Local integration tests do not prove CNPG synchronous failover, Ceph durability or recovery
  after losing an entire storage failure domain.
