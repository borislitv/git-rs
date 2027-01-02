# Operations and recovery

git-rs is an experimental prerelease. Its local fault tests establish specific application
behaviors, not a guarantee of production HA or a coordinated storage recovery procedure.

## Configuration and trust boundary

`git-rs serve --socket PATH [--health ADDRESS]` runs the backend. The socket's parent must
be private (`0700`); the socket and owner lock are `0600`. One serving owner holds the lock
through cleanup, refuses a live socket and replaces only a stale socket. Removal checks its
recorded file identity. Serving needs no request repository, pack-file scratch or persistent
repository volume. A pod's `emptyDir` contains no authoritative Git data.

The runtime uses Tini as PID 1 to forward termination signals and reap descendants. The backend
does not implement application-level graceful signal draining: termination is a crash-safe stop,
and active clients can receive an unknown outcome. Durable leases expire independently of the pod.

### Current-tip blame warming

`git-rs warm-reconcile` is an optional worker, not a serving mode. It immediately scans its
configured targets, then waits `GIT_RS_WARM_INTERVAL_SECONDS` (default 60, range 1–3600) after
each full pass. `GIT_RS_WARM_JOB_SECONDS` bounds each slot (default 120, range 2–300,
minimum 3 for adaptive warming). Each replica
has one serial worker, no queue, a 32 MiB source RAM cache, its own per-job capacity budget and
its own bounded PG/S3 clients. Long targets can delay later slots in a pass; these settings are
not a freshness SLA. `--once` runs one pass for diagnostics; success does not mean every slot
published a body. Absent/unauthorized targets, contended leases, claimed builds and compatible
cache hits are skips. Stop the deployment to roll back; a killed worker's shared source hold
expires on the database clock (remaining job time plus up to 30 seconds). Graceful completion
releases it even if the target or ACL was revoked. A later pass also repairs an evicted body.

1. Run `git-rs migrate` as the metadata schema owner and `git-rs cache-migrate` separately using
   cache administration credentials. The warm source API migration is additive; leave its
   tables in place on rollback. Do not run either migration with the worker login.
2. Provision a dedicated real PostgreSQL login for each worker scope (replicas of one scope
   share that login). Do not use a login that owns objects, is a member of serving/admin roles,
   or has inherited or `PUBLIC` grants to metadata tables or publication/maintenance APIs.
   Bind the login directly; `SET ROLE` does not change `session_user`. For example, after
   securely provisioning `git_rs_warm_example` with `LOGIN NOINHERIT`, grant only:

   ```sql
   GRANT USAGE ON SCHEMA git_rs TO git_rs_warm_example;
   GRANT EXECUTE ON FUNCTION git_rs.warm_slots(),
       git_rs.warm_acquire(integer,uuid,integer), git_rs.warm_identity(uuid),
       git_rs.warm_snapshot(uuid), git_rs.warm_check(uuid,uuid,bigint,bigint,bytea),
       git_rs.warm_release(uuid) TO git_rs_warm_example;
   ```

3. As metadata administrator, register each exact `(repository UUID, authorized Git principal,
   full branch ref, raw path)` in a slot numbered 1–64. Only the administrator can edit targets.
   A target does not grant the Git principal read permission. The live ACL, ref tip, generation
   and storage epoch are still checked. The following synthetic example uses `dir/` followed
   by byte `ff`. Unregister by deleting the row, or revoke the principal's read permission;
   neither action releases an in-flight storage hold prematurely.

   ```sql
   INSERT INTO git_rs.warm_targets(worker,slot,repo_id,principal,branch,path)
   VALUES ('git_rs_warm_example',1,'ac000000-0000-0000-0000-000000000001',
           'warm-reader',convert_to('refs/heads/main','UTF8'),decode('6469722fff','hex'));
   ```

4. Set source `PG*` to that login with TLS verification. Give source `GIT_RS_S3_*` credentials
   **only** `GetObject` (including range reads) on `repos/<configured UUID>/operations/*` for
   each configured UUID. No listing, upload or delete. Git packs contain repository-wide
   object bytes, so the object-store authorization scope is repository-level; the worker's
   SQL and derivation scope is the exact target. Rotate IAM scope on target changes.
   Give `GIT_RS_CACHE_PG*`/`GIT_RS_CACHE_DSN` separate cache runtime credentials and give
   `GIT_RS_CACHE_S3_*` read/write, not delete, on only the configured derived namespace prefix.
   Do not mount maintenance credentials. Match the serving producer, resource profile,
   cache namespace, owner, signing key and codec configuration. For a direct invocation,
   `GIT_RS_BLAME_CHECKPOINT_KEY_FILE` must name a protected absolute 32-byte regular file.
5. To validate the worker, run one operator-controlled `warm-reconcile --once` in an owned
   fixture with independent credentials and resource limits. See the
   [loopback runtime contract](docs/warm-reconcile-runtime.md). Run the SQL contract against a
   disposable migrated database (`psql -X -v ON_ERROR_STOP=1 -f tests/warm_reconcile.sql`); add
   `-v warm_cache_fixture=1` if that database also has the independently migrated cache schema.
   This worker is separate from the elected source maintenance process.

The reconciler never schedules from receive. The older `GIT_RS_BLAME_WARM_PATH` hint remains
available for compatibility; leave it unset when deploying the separate worker. A confirmed
push and a successful reconciliation are independent. An authenticated unchanged-parent body
can satisfy a scan; no child alias is published. A cold miss takes the existing complete-body
build lease and follows the normal core and codec path, not the foreground-only composed
response shortcut. The metadata and artifact databases are not a single transaction: a ref or
ACL change racing a cache commit cannot make the artifact a source authorization grant.

| Environment | Meaning |
| --- | --- |
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | Tokio PostgreSQL primary metadata connection |
| `PGSSLMODE=verify-full`, `PGSSLROOTCERT` | required PostgreSQL certificate/hostname verification |
| `PGTARGETSESSIONATTRS=read-write` | select a writable primary |
| `PGSSLCERT`, `PGSSLKEY` | optional client certificate and unencrypted PKCS#8 key, configured together |
| `GIT_RS_S3_ENDPOINT`, `GIT_RS_S3_BUCKET`, `GIT_RS_S3_REGION` | HTTPS path-style S3 endpoint/bucket; default region `us-east-1` |
| `GIT_RS_S3_ALLOW_IN_CLUSTER_HTTP=1` | Opt into source S3 HTTP only at `<service>.<namespace>.svc.cluster.local`; off by default |
| `GIT_RS_S3_ACCESS_KEY`, `GIT_RS_S3_SECRET_KEY` | service S3 credentials |
| `SSL_CERT_FILE`, `SSL_CERT_DIR` | custom S3 TLS trust roots for the in-process transport |
| `GIT_RS_CACHE_BYTES` | RAM cache for immutable source ranges in `serve`, `backup` and `truncate`. Default 67108864 bytes; `0` disables it. Each CLI invocation starts cold and releases its cache on exit. |
| `GIT_RS_METADATA_BYTES` | per-snapshot allocation-accounting budget, default/max 134217728 bytes; minimum 4096 |
| `GIT_RS_OPERATION_SECONDS` | operation deadline, integer `1..3600`, default 120 |
| `GIT_RS_BLAME_CONCURRENCY`, `GIT_RS_BLAME_WAITERS` | shared receive/upload/blame/history CPU runtime: 1 / 0; concurrency 1–4, waiters 0–3, total at most 4 |
| `GIT_RS_BLAME_RESOURCE_PROFILE` | startup-only blame policy: `baseline-v1` (default) or explicit `large-v1`; large requires concurrency 1 / queued waiters 0; see [blame resource policy](docs/blame.md#explicit-blame-resource-policy) |
| `GIT_RS_SERVING_MEMORY_LIMIT_BYTES` | `serve` container memory limit in bytes. Enables a reserved ordinary push slot with `large-v1` and `baseline-v1` receive; see sizing below. |
| `GIT_RS_RECEIVE_RESOURCE_PROFILE` | `serve` only: `baseline-v1` by default. For one Smart HTTP import to an empty repository use `large-bootstrap-v1` (RAM) or `multipart-bootstrap-v1` (private S3 staging); see [bootstrap limits and telemetry](docs/large-receive.md) |
| `GIT_RS_BLAME_CHECKPOINT_KEY_FILE` | optional protected absolute 32-byte signing-key file; requires explicit cache configuration |
| `GIT_RS_BLAME_WARM_PATH` | optional single literal percent-encoded path; requires authenticated checkpoint cache; disabled by default |
| `GIT_RS_DEBUG_TIMINGS=1` | opt-in fixed-field timing logs; initialized once at process entry, off by default |

### Serving memory sizing

With `large-v1`, ordinary receive and an explicit serving memory limit, the
shared executor reserves a second worker for one HTTP or SSH push. Keep the
configured concurrency at 1 and waiters at 0. Reads and warming cannot take
the push slot; a second push cannot take the read slot. Saturation can still
reject requests. Without a declared limit the existing shared admission applies.
Neither bootstrap profile adds a worker.

On ordinary listeners, up to two concurrent HTTP or SSH fetches can wait for
a busy shared reader for at most 30 seconds within their original deadlines.
This includes ref discovery. They hold transport slots, not CPU jobs, leases or
body buffers. No fetch borrows the reserved push worker. There is no FIFO
guarantee. An admitted HTTP connection that exhausts this waiting capacity
receives 503 before the upload starts; the four-connection limit still applies.
Both dedicated bootstrap profiles reject competing fetches immediately while
the exclusive slot is occupied.

At startup the reserved configuration must fit 4 GiB for the large reader,
1 GiB for receive, `GIT_RS_CACHE_BYTES` and `GIT_RS_CACHE_MEMORY_BYTES` (each
defaults to 64 MiB) in at most 75% of the declared limit. For example, 8 GiB
fits with both defaults; 6 GiB fails startup. The remaining quarter allows for
transport, allocator and runtime overhead; measure actual cgroup usage. The
repository HA chart takes the limit from the serving container's `limits.memory`.

The Helm chart obtains credentials from existing Secrets or bucket-claim outputs. Do not put
credentials, private keys or real identity maps in values files, command-line flags or source
control. S3 requests use the in-process signed HTTP transport without proxies,
redirects or automatic retries. Server paths do not execute native Git, client
hooks/configuration or external worker programs. Dependency diagnostics suppress
URLs, credentials and raw external responses.

The source S3 HTTP opt-in is for trusted Kubernetes networks with an existing
HTTP-only object Service. Requests are still signed, but their contents are not
encrypted. It does not allow HTTP for separate cache endpoints or affect HTTPS
certificate and hostname verification.

SQL uses an eight-connection process-local deadpool-postgres pool and a two-worker Tokio runtime.
Pool waits, connection establishment, query streaming and session reset share the operation's
absolute deadline. Failed/cancelled sessions are discarded; cancellation also attempts a bounded
PostgreSQL CancelRequest. Successful sessions are rolled back/reset before reuse. No SQL subprocess
or libpq is used. The application retains its synchronous transport API; database I/O runs on Tokio.
The listed PG variables are supported explicitly, not the full libpq environment/service-file API.
Connection setup is capped at five seconds; statement/lock timeouts are 30/5 seconds. Configuration,
credentials and CA roots are loaded once per process; restart pods after rotating them.

Metadata decoding charges encoded row bytes, retained row overhead and a fixed reserve.
Data-plane source admission reserves its metadata budget before SQL and bounds retained
refs, pack/index entries and ref-name bytes. Four admitted transports may retain snapshots
while one shared CPU worker executes by default. These are collection/backing estimates,
not an allocator or total-RSS guarantee; driver/TLS/runtime overhead still needs headroom.
Capacity exhaustion fails the operation without partial source publication.

Only trusted operators holding database/service credentials may run administrative CLI commands.
The supplied actor argument is not an authentication mechanism for an administrative shell.
Untrusted SSH clients can request only `git-upload-pack`/`git-receive-pack`; OpenSSH authenticates
their key and the server-owned map selects their principal.

For loopback testing only, `--dev-http 127.0.0.1:PORT --dev-principal NAME` sets one server-selected
identity for an unauthenticated Smart HTTP listener. `GIT_RS_DEV_HTTP=1` permits loopback-only
plaintext PostgreSQL/S3 fixtures. It is not a production authentication scheme.

Complete immutable blame uses the authenticated HTTP identity and a leased, published read
snapshot. By default it admits one computation per process, accepts at most 256 MiB of complete output, rejects
blobs over 128 MiB and shares the operation deadline. Path resolution, ancestry,
attribution and complete porcelain use the pinned Rust core, without a native
blame subprocess or fallback. Receive/upload, history, bundles and maintenance use
the same Rust core and bounded source provider. See the
[endpoint and completed-work contract](docs/blame.md).

Remove `GIT_RS_BLAME_WORKER` and `GIT_RS_PACK_THREADS` from inherited environments:
even an empty setting is obsolete and causes serving startup to fail. Old worker,
`packThreads` and serving `scratch` chart settings are rejected. Use the matching
local chart/binary and inspect rendered manifests during an upgrade.

Production uses the qualified NativeRootV1 core profile with all five performance
tuning switches on. The vendor default and explicit conservative core profile
remain all-off. There is no production tuning/producer override.
The default is one executing job and no queue. Waiters have individual deadlines;
actual jobs have a finite independent lifetime and retain source holds,
buffers and admission through cleanup. Disconnecting a running waiter cannot
release another waiter's source. Abandoned queued work is cancelled cooperatively.
Increasing admission does not increase CPU, RAM, SQL or container allowances.

## Independently configured derived artifacts

Complete blame may reuse shared complete bodies through `derived_cache`. With
explicit authenticated configuration it can also reuse completed objects and
mapping checkpoints. It always requires a fresh authorized source and fences;
cache data is never source authority. Run `git-rs cache-migrate` independently of
source `migrate`. Both schemas use logged tables; no transaction spans their databases.

Bodies use bounded chunk/manifest storage. Payloads of at least 4 KiB are considered
for single-threaded zstd level 2 with a 1 MiB window. Compression is retained only
when it saves at least 128 bytes and 1/16 of the logical length; otherwise storage
remains raw. The stored size selects inline PostgreSQL versus separately configured
cache S3. This is optional reuse, not a claim that the maximum body fits default
cache quotas or that shared-database performance has been qualified.

Both stored and decoded payload sizes remain independently limited to 8 MiB.
Logical size/digest, artifact keys, signatures and namespace byte charges do not
change with encoding. Compressed frames require the declared size, checksum, no
dictionary, one standard frame and no trailing bytes. Decoding uses bounded chunks,
checks cancellation and admits native workspace and output before allocation.
PostgreSQL decoding consumes the borrowed stored Row bytes directly; S3 still owns
its bounded downloaded buffer. These are not end-to-end zero-copy or total-RSS claims.

Supply `GIT_RS_CACHE_NAMESPACE` and `GIT_RS_CACHE_OWNER` as stable, canonical
lowercase UUIDs. They bind an explicitly owned namespace and its immutable
`cache/<namespace>/` object prefix. Namespace creation records the database role
and quotas; reopening it with another owner/role or different quotas is rejected.
Create the dedicated `git_rs_cache` login with permission to create its schema,
then revoke database-wide CREATE permission after migration. It needs no access
to `git_rs` source tables. Migration and serving currently use the same cache role.
The owner UUID is an identity, not an authentication credential.

| Environment | Default / requirement |
| --- | --- |
| `GIT_RS_CACHE_DSN` | Optional independent PostgreSQL DSN; never log its value |
| `GIT_RS_CACHE_PGHOST`, `PGPORT`, `PGDATABASE` (all with `GIT_RS_CACHE_` prefix) | Fall back to source host/port/database |
| `GIT_RS_CACHE_PGUSER` | `git_rs_cache`; source username is not inherited |
| `GIT_RS_CACHE_PGPASSWORD` | Dedicated cache password; source password is not inherited |
| `GIT_RS_CACHE_PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCERT`, `PGSSLKEY`, `PGTARGETSESSIONATTRS` (all with prefix) | Inherit source TLS policy when omitted; verified hostname/chain required outside loopback development |
| `GIT_RS_CACHE_CONNECTIONS` | 4; range 1–8, independent of source pool |
| `GIT_RS_CACHE_INLINE_BYTES` | 262144 stored bytes; raise up to maximum payload for bounded all-PG comparison |
| `GIT_RS_CACHE_MAX_PAYLOAD_BYTES` | 8388608; logical and stored payloads are each bounded by this limit, hard maximum 8 MiB |
| `GIT_RS_CACHE_MEMORY_BYTES` | 67108864; includes payload capacity and conservative transient reservations, not total process RSS |
| `GIT_RS_CACHE_NAMESPACE_BYTES`, `GIT_RS_CACHE_NAMESPACE_ROWS` | 1073741824 / 10000 artifact rows; fail closed on quota exhaustion; one fixed maintenance-authority row is reserved separately |
| `GIT_RS_CACHE_TTL_SECONDS` | 3600; range 1–86400 (bounded mode) |
| `GIT_RS_CACHE_PERSISTENT` | unset: bounded; `1`: [persistent history](#persistent-history) |
| `GIT_RS_CACHE_LEASE_SECONDS`, `GIT_RS_CACHE_JOB_SECONDS` | 15 / 60; job hard lifetime at most 120 seconds |
| `GIT_RS_CACHE_READ_SECONDS`, `GIT_RS_CACHE_GRACE_SECONDS` | 30 / 30; separate reader lifetime (1–3600 seconds) and retirement grace |
| `GIT_RS_CACHE_BATCH_ROWS` | 64; maximum 100 per maintenance batch |
| `GIT_RS_CACHE_S3_ENDPOINT`, `GIT_RS_CACHE_S3_BUCKET`, `GIT_RS_CACHE_S3_REGION`, `GIT_RS_CACHE_S3_ACCESS_KEY`, `GIT_RS_CACHE_S3_SECRET_KEY` | Explicit cache-only storage; no fallback to source S3 configuration |

Configure cache S3 credentials restricted to the cache bucket/prefix, without
access to authoritative `repos/` objects. With no cache S3 configuration, oversized
inline artifacts bypass publication. The coordinator keeps a bounded local result
or reports overload; cache failure does not authorize changing source commit status.
Separate schema/database/pool does not isolate shared-cluster CPU, I/O or WAL.

For PostgreSQL-only complete blame storage, set `GIT_RS_CACHE_INLINE_BYTES=8388608`
and `GIT_RS_CACHE_MAX_PAYLOAD_BYTES=8388608`, and leave cache S3 settings unset.
The signed body descriptor and its individually encoded chunks (up to 4 MiB
logical bytes each) are stored in the cache database. Source packs still use
the authoritative storage configuration.

No serving path calls cache deletion. Maintenance closes admission by irreversible
retirement, then waits for valid read holds and grace. Object deletion requires a
never-versioned bucket. Retained tombstones are reconsidered after late PUTs; no
guessed network-settlement TTL permits deleting their identities. S3 reservations
and tombstone rows remain charged, even after physical deletion, so exhaustion is
bounded and explicit. Namespace rotation requires a fresh UUID/prefix and explicit
old-writer/reader quiescence; an empty replacement database cannot authorize purge.

Pool creation is capped at five seconds; cache statement/lock timeouts are 5/1
seconds and calls share the caller's remaining operation budget. Interrupted binary
responses destroy their sessions. Successful sessions are fully consumed/reset.
RAM accounting excludes allocator/runtime/TLS overhead; provision additional
headroom. Payload callbacks must buffer complete success and validate source/read
authority before returning it, rather than stream a result before the final check.

### Authenticated checkpoints and warming

Without a checkpoint key, optional cache configuration can retain complete bodies;
invalid/unavailable ordinary cache setup leaves the local derivation path available.
Setting `GIT_RS_BLAME_CHECKPOINT_KEY_FILE` instead makes startup validate the cache
configuration and signing file explicitly; invalid signing configuration fails
startup rather than silently selecting an unauthenticated checkpoint writer.

The same key authenticates complete response bodies in a separate HMAC domain.
A complete body is the cached line-porcelain response, including authorship and
commit metadata. Its signed descriptor binds the expected source/security scope,
producer/options and ordered chunk lengths/digests. A cache database writer
without the key cannot replace that response by repairing ordinary checksums.
Unsigned, altered, incompatible, foreign-scope or wrong-key bodies are cache
misses and trigger authorized recomputation. Signing mode has no unsigned fallback;
without signing, the cache writer remains trusted for complete-body semantics.

The signing file must be a regular non-symlink file at an absolute path, exactly
32 random bytes, owned by root or the service UID and with no group/other access.
Every ancestor must be a real directory owned by root or the service UID, without
group/other write permission. A private child directory under world-writable
`/tmp` does not meet this policy. Provision through secret management; never log
the bytes, embed them in values, or put them in command arguments. Symlink-based
Secret projections must be adapted to a protected real-file layout before use.

Authorized producers sharing checkpoints must share the namespace, immutable
cache owner UUID and key, and run the bound producer/options implementation.
HMAC-SHA256 authenticates completed objects/mappings and both complete byte-line
partitions, scoped to repository, principal, generation, storage epoch, query and
producer/options. Objects additionally verify kind, size and OID. Checksums or
well-formed mappings alone do not prove canonical Myers tie selection. No suspended
traversal frontier or vendor interner state is a reusable checkpoint.

Rotate by provisioning a new protected key file and restarting all producers.
There is no key-file hot reload; existing processes retain the old key in memory.
New instances treat old-key checkpoints and complete bodies as optional misses,
not authorization.
Changing the key does not rotate cache ownership or authorize purging old data.
For namespace rotation, use a fresh canonical UUID/prefix, declare its owner and
quotas explicitly, and quiesce old writers/readers before separately fenced cleanup.

The bounded WorkSet stores at most 16 MiB of framed records plus 3072-record
metadata, 2048 mappings, 4 MiB per mapping and 1 MiB per object. Capacity and
temporary copies share the selected blame job budget (baseline 1 GiB; explicit
large 4 GiB), not a process RSS guarantee. Imports
become visible only after cache-consumption and fresh source fences. Callbacks do
no SQL/network I/O. Complete-edge checkpoints occur after 256 successful mapping
insertions or five seconds, plus a final complete batch. Optional storage writes
may be skipped; source/codec errors and cancellation cannot become cache success.

`GIT_RS_BLAME_WARM_PATH` opts into one literal percent-encoded path, without tree
discovery. Only confirmed publication can schedule a changed branch tip. Warming
uses the same CPU pool and actual-work admission, one warm slot, and an independent
30-second deadline assigned before submission. Fresh authorization/generation/
epoch/tip checks happen after dequeue. It may consume query capacity; busy/stale/
failed warming cannot reject or roll back a confirmed push. Keep it disabled until
its resource impact is qualified for the deployment.

### Cache schema upgrade and rollback

On a new install, run `git-rs migrate` as the source schema owner and, if using
the derived cache, `git-rs cache-migrate` as the cache owner. Each command creates
its own schema. The numbers in PostgreSQL identify storage layouts, not releases:

| Schema | Current | What the earlier layouts contained |
| --- | --- | --- |
| `git_rs` | 3 | Refs, permissions and pack metadata (1), durable maintenance (2), and direct and group grants with multiple write prefixes (3). |
| `git_rs_cache` | 5 | Opaque payloads (1), blame builds and manifests (2), a retirement index (3), explicit raw/zstd storage (4) and larger complete bodies and read holds (5). |

An empty cache installs layout 5 directly and registers the configured namespace.
For an existing cache, retain its owner, namespace and object prefix. Under one
transaction lock the migrator adds only missing structures and installs the current
functions. A DDL failure rolls back to the starting layout. Building the index locks
writers; after a timeout or lost acknowledgement, read the version and retry.

To roll back the application, disable caching or give the old binary a
separate compatible cache database, namespace and object prefix. Do not reset
version numbers. Old readers can still hold raw payloads; they skip compressed
rows. Retire the old namespace only after writers quiesce and read holds and
deletion grace expire. A fresh database cannot authorize deletion of old objects.

### Verification and publication limits

The automatic release gate runs the focused HTTP/S3 and Helm checks and a native
push/clone smoke with the exact image. It is not full runtime qualification.

The manually dispatched **CI** workflow defines bounded `tests/cache_gate.py` qualification,
ordinary workspace checks and prebuilt actual-image integration. Separate `blame-images` and dependent `blame`
jobs transfer four exact image roles, then explicitly run the ignored
blame contracts, `tests/blame_artifacts.py` contracts/faults/legacy-migration harness
and focused `--blame-core-only` integration. Preparation and each measured phase
retain 900-second bounds. The separate runtime gate discovers and serially executes
source/maintenance SQL contracts and uses fresh owned Kubernetes 1.37 fixtures.
See [runtime verification](docs/runtime-contracts.md). Wiring does not establish
successful execution: inspect the exact revision, selected inventory, results and
cleanup artifacts. See the [current coverage inventory](docs/rust-data-plane.md#current-ci-coverage-and-publication-gaps).
Legacy migration evidence requires actual old binaries with verified hashes.
Runtime codec rejection probes that modify runtime files require disposable
isolated containers, never the runner host. Root/memo evidence is functional and
actual-work reuse evidence only. Qualified synthetic native-parity/performance
measurements do not establish a general production latency, throughput, RSS or
deployment HA guarantee. Preserve the qualified default profile; changing it
requires fresh native, resource and performance qualification.

## Authenticated HTTP listener

`serve --http 0.0.0.0:8080 --http-credentials /etc/git-rs/http/credentials` enables the authenticated
Smart HTTP listener. It is mutually exclusive with `--dev-http`. Supply a read-only Secret file
with one `PRINCIPAL TOKEN` entry per line, separated by exactly one ASCII space. Blank lines are
allowed; comments are not. Principals use the SSH principal grammar. Tokens contain 32–128 ASCII
letters, digits, `_` or `-`; generate each from at least 32 cryptographically random bytes encoded
as unpadded Base64url. The file accepts 1–256 identities and at most 65,536 bytes; duplicate
principals/tokens and malformed records fail startup. Actual tokens do not belong in documentation
or Helm values. Credentials are loaded at startup; rotate the Secret and restart serving replicas.

HTTP Basic credentials select the principal on every discovery and RPC request before backend
access. Missing, malformed or incorrect credentials receive `401` and a Basic challenge. Forwarded
identity headers are ignored; a reader cannot become an owner through gateway-provided headers.
Repository permissions are shared with SSH. Use a Git credential helper, not credential-bearing URLs.

The application listener is plaintext. Require an HTTPS listener on the existing Gateway API
Gateway and a trusted/encrypted gateway-to-pod connection, such as correctly configured Istio mTLS.
HTTPRoute does not configure TLS or authentication, and the legacy Istio Gateway kind is a different
API. Preserve the Authorization header; do not automatically retry receive-pack POST requests.
Enabled HTTPRoute requires standard Gateway API v1.7+ and a controller supporting explicit
`retry.attempts: 0`. The chart sets this field: merely omitting retry configuration can leave
controller-default retries active. Verify the effective proxy configuration as well as the route.
Check the route's `Accepted` and `ResolvedRefs` status and perform an authenticated native Git smoke.
Keep diagnostics on their separate port; they are not the HTTPRoute backend.

## Anonymous HTTP listener

Two independent switches are required. Start the same backend with a separate
`--anonymous-http 0.0.0.0:8082` socket, then enable a particular repository:

```sh
git-rs access anonymous team/project alice on
git-rs access explain team/project anonymous:
git clone https://read.example.invalid/team/project.git
git-rs access anonymous team/project alice off
```

Route only this listener through the intended HTTPS hostname and restrict network
access before granting read. It accepts upload-pack discovery and RPC only. A
private or missing repository, an Authorization header, receive-pack or a blame
request gets an empty 404 on an otherwise valid route. Each discovery and RPC
checks the grant independently. Do not remove credentials at the gateway or cache
responses across ACL changes. The authenticated listener still requires Basic;
authentication failure never falls back to anonymous. Development HTTP cannot
run alongside either listener. `anonymous:` is reserved; a login named `git` or
`anonymous` has no implicit permissions.

## Repository administration

Use the source database operator environment with verified TLS. `access` is a
trusted CLI: the operator authenticates a caller and supplies its canonical login
as `ACTOR`. A repository change checks that this login is an effective owner.
Directory changes can affect every repository and require the trusted operator;
never forward end-user arguments to the CLI or give Git clients SQL credentials.
Git transports do not expose an administration endpoint.

```sh
git-rs migrate
git-rs access subject user alice enabled
git-rs create team/project alice
git-rs access subject service ci-agent enabled
git-rs access subject group group:builders enabled
git-rs access member group:builders ci-agent add
git-rs access grant team/project alice group:builders writer refs/heads/builds/
git-rs access grant team/project alice ci-agent maintainer refs/heads/builds/tmp/
git-rs access list
git-rs access list team/project
git-rs access explain team/project ci-agent
git-rs access revoke team/project alice ci-agent refs/heads/builds/tmp/
git-rs access member group:builders ci-agent remove
git-rs access subject service ci-agent disabled
```

User and service IDs share a case-sensitive namespace: 1–128 ASCII letters,
digits or `-_.@`. Map every credential for one account to the same permanent ID.
Never reuse it for another account. Groups are `group:NAME` with the same grammar
for `NAME`; members are individual logins, never groups. Disabling a login removes
all effective access; disabling a group removes just that path. Re-enabling restores
the retained assignments. Review them first. An edit that leaves an affected
repository without an enabled owner (including through membership) rolls back.

| Role | Read | Ref writes |
| --- | --- | --- |
| reader | whole repository | none |
| writer | whole repository | create in prefix; advance commits by fast-forward (including notes); no deletion or existing-tag rewrite |
| maintainer | whole repository | also non-fast-forward/delete in prefix, except protected default branch |
| owner | whole repository | maintainer behavior plus grants and explicit truncate/cleanup |

`access grant` sets one role per registered subject and prefix. `access revoke`
removes just that assignment. Prefixes start with `refs/`, end in `/` and must
admit a valid Git ref. Use `refs/` for reader and owner. All roles read the entire
repository. Each ref update needs one matching grant for that action: in the
example, `ci-agent` can rewind only under `builds/tmp/`. One denied ref rejects
the entire push. No role can delete or rewind `main` through push. Publication
rechecks permissions under the repository lock. Each upload-pack discovery and
RPC acquires and checks its own source snapshot. Revocation blocks subsequent
requests; an already authorized transfer can finish.

The original `git-rs grant REPO ACTOR ID ROLE PREFIX` replaces a single direct
login grant, registering an unknown login as `legacy`. `none` removes that direct
grant. It refuses to overwrite multiple prefixes and never revokes group access.
This compatibility command also accepts valid narrower reader and owner prefixes.
They limit owner writes, never reading or administration. Use `access grant`
for new policies. Invalid or overlong historical prefixes can be revoked, but
cannot be newly granted.

### Atomic access updates

`access list` returns subjects and memberships. `access list REPO` returns stored
grants, including disabled subjects. `access explain REPO ID` returns every
effective grant for one login, with the direct login or group in `subject`.
Prefixes include `prefix_hex` for lossless inspection and `prefix` when UTF-8
and at most 1 MiB. All three stream one consistent JSON document with `version: 1`
and a database-wide `revision`. Consume it only after a successful exit.

Read the current revision, then send one JSON document on stdin. `access apply`
edits the directory; `access apply REPO ACTOR` edits one repository. Use
`access apply --repo REPO --actor ACTOR` for literal names such as `--dry-run`.
In a `revoke` change supply either `prefix` or the lowercase `prefix_hex`
returned by `list` (including for non-UTF-8 names), never both. Examples
below use illustrative revisions; read again before each write.

```json
{"version":1,"revision":7,"changes":[
  {"op":"subject","kind":"user","subject":"bob","enabled":true},
  {"op":"member","subject":"group:builders","principal":"bob","present":true}
]}
```

```json
{"version":1,"revision":8,"changes":[
  {"op":"grant","subject":"bob","role":"reader","prefix":"refs/"},
  {"op":"revoke","subject":"group:builders","prefix":"refs/heads/builds/"},
  {"op":"anonymous","enabled":false}
]}
```

Append `--dry-run` to either command to run the same checks and roll back.
The result includes `dry_run`, the resulting revision and `changed` (one-based
change indexes). A no-op keeps the revision. A dry run reserves nothing. On a
stale revision (SQLSTATE `40001`) or unknown commit outcome, read back state
and recompute the patch. Single edits do not require a revision. Changes run in
order; create both subjects before adding membership. Batches are limited to
1 MiB and 1–1000 distinct targets; unknown fields and duplicate targets fail.

### Source layout 3

1. Back up source metadata and pack objects. Record direct grants and check that
   each repository has an owner. Drain serving, warmers, maintenance, old migration
   hooks and administrative writers. Keep maintenance disabled through migration.
2. Run the new `git-rs migrate` as schema owner. A transaction advisory lock
   serializes initialization, upgrades from layout 1 or 2, and repeat refreshes of
   layout 3. Unsupported layouts fail. The old permissions table becomes
   `acl_grants`; `permissions` is now an effective view with potentially multiple
   rows per login. Review any explicit SQL grants on the renamed table. With
   a derived cache, [refresh the cache separately](#elected-source-maintenance-and-schema-upgrade)
   before restarting readers and workers.
3. Verify `SELECT version FROM git_rs.schema_version` returns `3`. Compare
   `access list REPO` to the recorded assignments. Migrated logins retain IDs,
   prefixes and roles as `legacy`. Classify each once with `access subject user`
   or `access subject service` and its desired state. The classified kind is
   immutable. No anonymous grants are created. A historical narrow owner still
   has repository-wide administration rights. Repeat `init-source` for each
   dedicated warmer login with its intended selector and principal.
4. Restart compatible replicas and warmers, verify a native clone and authorized
   push, then enable maintenance. A failed DDL transaction can be retried after
   correcting the cause. After commit use layout-3-compatible binaries only.

## Publication, crashes and retries

The catalog admits at most 4096 physical packs and 128 MiB of indexes per repository
on supported publication paths. An actual new insert taking it above either
limit raises SQLSTATE `P1C01` (pack count) or `P1C02` (index bytes) in the
AFTER INSERT trigger. The entire
publication rolls back, including refs, audit/journal, generation and earlier pack
inserts in the same transaction. Previously committed staged upload intents remain
available for fenced cleanup. Deduplicated `ON CONFLICT DO NOTHING` attachments
and ref-only pushes do not consume a catalog slot. Final DB-clock lease checks
still apply. Compaction deletes the selected inputs before inserting their replacement,
so a catalog at exactly 4096 can still be compacted.

After draining old writers and running `migrate`, ordinary pushes can reuse
[previously verified tips](docs/large-receive.md#later-ordinary-pushes).
Check for `receive_tip_catalog`, `receive_tips`, `full_object_packs`, the
`full_object_catalog` view and the `maintenance_swap_group` function even on
layout 3. Back up the entire source database consistently with its immutable
pack/index objects. This includes `ref_updates`, `operations`, refs, the pack
catalog and the underlying proof tables. Never rebuild a proof by assigning
the current epoch or digest to stale data. Prefer a coordinated roll-forward
with the compatible worker and server.

The migration revokes `PUBLIC EXECUTE` on the five new publication functions.
The usual schema owner retains access. For separate SQL logins, check the
intended grants on the new tables and views and grant execution explicitly:
`receive_prepare_tips` and `receive_record_tips` for serving, `maintenance_swap_group`
and `receive_carry_tips` for maintenance, and `record_full_pack` for both and
for the truncation command. These functions run with the caller's privileges.
The dedicated read-only warmer needs none of these grants.

The eight-pack trigger queues a planning pass. A successful pass can leave
several packs or find no eligible group. Check `maintenance_operations` and
the catalog to distinguish a committed swap from a planning pass. Larger
full-object catalogs combine up to eight similarly sized inputs at a time,
with at most 8 GiB of pack data and 24 MiB of indexes per group. When all
selected objects also exist in retained packs, the result can be an empty
pack. The next group includes that empty pack so the same hash can be reused
without a catalog conflict. Small catalogs
(up to 32 eligible packs, 4 MiB of data and 24 MiB of indexes) can merge in
one pass if no single pack accounts for over half the data. An original
validated bootstrap stays pinned. Unknown layouts need
the legacy complete rewrite to avoid stranding delta bases. The worker preserves
unreachable objects; compaction cannot reclaim history or replace backups.
Track cumulative index bytes and pack count. Large single inputs, mixed delta
layouts, active tree size and cold reads can still require operator planning.
Before enabling maintenance on an existing installation, rehearse a full
rewrite of a restored copy if any unpinned layout is unknown. That path
still has a 1,000,000-object builder limit and a 12 GiB output pack limit.
Count unreachable objects as well as reachable ones. Leave room for new
packs and indexes while the worker runs. An over-limit legacy rewrite
cannot be fixed by retrying the same job.

Retire older source migrators before upgrading. If an earlier v3 preview
installed `receive_record_tips(uuid,uuid,bigint,integer)`, drain those writers
before migration. The old call cannot express per-target validation and is
removed. Run `git-rs migrate` with the updated binary even on schema v3. It
refreshes the trigger function transactionally and is repeatable. Verify that the
enabled `maintenance_catalog_enqueue` trigger on `git_rs.packs` calls the installed
`git_rs.maintenance_compact_enqueue()` function, and that its definition matches
the updated migration. Check for existing excess before upgrading:

```sql
SELECT repo_id, count(*), sum(idx_size) FROM git_rs.packs GROUP BY repo_id
HAVING count(*) > 4096 OR sum(idx_size) > 134217728;
```

The migration does not scan/reject or repair existing oversized catalogs.
Legacy metadata can still be read through the
metadata API, but bounded source loading and compaction can reject such catalogs;
this guard is prevention, not an oversized-catalog recovery procedure. Do not
delete catalog rows or objects as an improvised recovery. The concurrency guarantee
is for supported repository-locked publication paths, not arbitrary administrative
SQL using stale repeatable-read snapshots.

1. A request authorizes, acquires a committed shared repository lease and takes a fresh metadata
   snapshot. Rust reads catalogued physical objects through bounded authenticated ranges.
2. One complete immutable command batch is sealed before SQL/status. Controlled Rust ingestion
   validates all physical entries, typed graph closure and fast-forward facts; new pack/idx
   identities have durable staged intents before immutable uploads. Multipart
   bootstrap streams to its private pack key before validation. Only the
   validated pack and index with successful readback can enter publication.
3. One SQL transaction locks the repository, validates the live lease/storage epoch, current
   permissions, old OIDs and complete ref namespace post-image, and publishes refs/catalog/audit.
4. If the COMMIT transport is lost, the same operation/manifest is confirmed with a fresh
   WAL-producing synchronous transaction. Without confirmation the client receives failure.
   HTTP pushes that negotiate `report-status` use Git's status report. Without
   it a failed publication returns HTTP 500, never an empty success response.

A failed client request can still have committed when confirmation also becomes unavailable.
Inspect remote refs and `git_rs.operations` after reconnecting; do not infer rollback from a lost
connection or blindly repeat a destructive maintenance command. Ordinary push retries use native
Git old-OID checks. SQL commit durability still depends on PostgreSQL/CNPG and storage configuration.

Committed leases cover the remaining absolute operation budget, rounded up to a second, plus
a 30-second actual-work cleanup margin. Both shared requests and exclusive maintenance
use that rule; no heartbeat or live database connection is required to retain a hold. Operations
default to 120 seconds and may be explicitly configured up to 3600 seconds. A crashed holder can
therefore delay maintenance for up to its remaining budget plus the margin. Maintenance waits at
most five seconds for admission, then reports busy; retry after active operations/crashed leases
finish. Expired leases cannot authorize publication, even if their process is still alive.

SSH and HTTP share the request's absolute lifetime; periodic client traffic cannot
extend it. Health retains its independent one-second budget. PostgreSQL connection/statement/lock
limits and the baseline 110-second per-object S3 transfer limit still apply within a longer
request budget. The [RAM bootstrap](docs/large-receive.md) pack PUT can use the entire
remaining operation budget.
Configure gateway timeouts consistently when opting into longer operations. Pod termination is
still a crash-safe stop, not application-level request draining.

Serving never deletes objects. Interrupted or rejected uploads are tracked as staged objects;
explicit owner cleanup enqueues elected work to retire/reclaim uncatalogued objects.
A PUT with an unknown outcome leaves a
planned tombstone even after deletion, because its remote write may finish late. Subsequent
cleanup retries the deletion; tombstone retention is currently unbounded.

## Native-compatible backups and ordered history

Any principal with read permission can export the entire visible repository as a native bundle:

```sh
umask 077
mkdir -p /secure/git-backups
git-rs backup team/project alice \
  --output /secure/git-backups/project-before-maintenance.bundle
```

On a client with access to the completed bundle, verify it in a fresh empty
repository so that existing objects cannot satisfy missing prerequisites:

```sh
verify_repo=$(mktemp -d) &&
  git init --bare --object-format=sha1 "$verify_repo" &&
  git -C "$verify_repo" bundle verify /secure/git-backups/project-before-maintenance.bundle
```

The Rust bundle writer uses a leased snapshot, admitted object selection and streaming
pack output. The destination must be absolute with a private (`0700`) parent. The bundle is verified
privately, fsynced and published with create-if-absent semantics and mode `0600`. Existing backup
files are never overwritten. Store the verified artifact on durable storage outside the serving
pod before treating it as a backup; a pod-local bundle disappears with ephemeral storage.
The external `git bundle verify` command is an independent client/oracle check, not a
server subprocess.

`git-rs history team/project alice --ref refs/heads/main --max-commits 1000000`
prints ordered commit OIDs using maintained topological traversal. The limit accepts
`1..1000000`; an omitted ref selects the snapshot's actual default branch. The
completed result retains source holds and CPU admission through output consumption.

`git-rs history team/project alice --path src/lib.rs --max-commits 20` prints up to
20 **matching** OIDs. The path is one literal repository-relative byte string
(1–4096 bytes; no empty, `.` or `..` components). Quote shell metacharacters.
Directories compare by tree ID, files by ID and mode. Links and submodules are
entries, never followed. Deletion counts; a root compares against absence.
The walk still visits all parents in topological order, comparing each commit
with its first parent. A merge and the side commit that introduced a change can
both appear. There is no rename following or `git log -- PATH` simplification.
The limit bounds output; even a short query verifies the full commit inventory.

With the same cache configuration and protected `GIT_RS_BLAME_CHECKPOINT_KEY_FILE`
as `warm-repository`, the command can use [signed block hints](docs/warm-reconcile-runtime.md#signed-history-blocks)
for the same repository, reader and storage epoch. It spends at most one two-second
cache operation collecting up to 160,000 negative answers from 1,024 blocks, including
side parents. Absent, invalid or partial hints leave the corresponding comparisons
to the physical walk. For ordinary Git clients see [local indexing](README.md#native-client-usage).

Bundles preserve native Git refs/objects, not PostgreSQL permissions/audit/operations. To restore
Git contents into a new repository, verify the bundle, mirror-clone it, create a fresh logical
repository/grant, then use ordinary `git push --mirror` with an authorized owner identity.

Full service recovery requires a coordinated PostgreSQL snapshot/WAL position **and** its complete
immutable S3 object set. Optional Barman configuration backs up PostgreSQL, not live Git packs.
Do not restore metadata to a point whose packs were physically deleted by later truncation.

## Physical history truncation

Truncation rewrites branch histories and permanently deletes former live pack/idx objects from
the live S3 bucket. A verified backup is mandatory. Retained commits receive new OIDs where parents
change; signatures/mergetag are removed. For merge histories, N is the topo-ordered count per branch,
not first-parent depth. Boundary commits become roots; each branch tip tree is preserved.

**Before truncating a writable repository**, rehearse the rewrite and a subsequent
ordinary push on an isolated copy. Truncation removes the original validation
journal. If the retained graph exceeds the ordinary walk budget, even a small
push can fail after a successful clone. To remove an obsolete branch, delete
its ref. Normal compaction preserves validated tips.

Truncation records the verified replacement layout, not a receive proof.
A full-object pack remains eligible for grouping. A self-contained delta pack
stays pinned, so maintenance can combine later packs without rewriting it.

Allow memory for `GIT_RS_CACHE_BYTES` in addition to the job budget. The backup and rewrite
share one source cache. Disabling it can cause a separate storage request for each object
header during selection. The new pack and index are always read back independently.

Ordered maintenance procedure:

1. Verify the owner identity, repository, intended N, destination durability and admitted resource headroom.
   Confirm that the bucket has never enabled versioning and no independent lifecycle deletes data.
2. Save any required old history and check clients/automation are prepared for rewritten OIDs.
3. Run the owner command with a new backup destination:

   ```sh
    git-rs truncate team/project alice --keep 100 \
     --backup /secure/git-backups/project-before-truncate.bundle
   ```

   If tags/notes/other nonbranch refs exist, the command refuses unless the operator explicitly adds
   `--drop-other-refs`. That option removes those refs from the live repository; they remain in the
   verified backup.
4. After success, fetch/clone anew, inspect retained history and verify the backup. If the command
   reports an unknown publication outcome, inspect current refs/catalog before any retry.
5. Keep the backup. Physical deletion is separate queued work. Enqueue a job and
   wait up to two minutes for its outcome:

   ```sh
   GIT_RS_OPERATION_SECONDS=150 git-rs cleanup team/project alice --wait 120
   ```

Cleanup prints `job-id<TAB>state<TAB>error-code`; without `--wait` it only enqueues.
Waiting accepts `1..300` seconds and shares the operation deadline with enqueue.
If time runs out, the last confirmed state may still be queued or running. A
polling error also prints the last receipt and returns a nonzero exit status.
Keep the ID: another invocation enqueues a new request. A separate elected worker
uses PostgreSQL authority, job tokens, reader fencing, durable retirement rows and
a storage epoch. Failed DELETEs remain retryable. Bucket versioning enabled,
suspended or unknown is rejected; version-aware permanent
deletion is not implemented. Physical live-object deletion is not secure erasure: backup bundles,
client clones, WAL and retained metadata backups can still contain old data.

## Elected source maintenance and schema upgrade

Serving and ordinary enqueue commands need no Kubernetes credentials. Deploy
`git-rs maintenance --scratch /scratch/private --health 0.0.0.0:8081` separately,
with two replicas. It needs no Kubernetes API access. Scratch is an
explicit private ephemeral workspace, not a repository/cache source of truth.
`--once --wait SECONDS` is an elected fixture/operator mode, never an unfenced
one-shot deletion fallback.

The source PostgreSQL primary elects one worker with an atomic campaign UUID
and increasing fence. The chart disables service-account token mounting. A Pod UID
labels its process for operators; outside Kubernetes the process generates its own
identity. Each new campaign has a fresh UUID. Only a confirmed PostgreSQL fence
with a live DB-clock lease authorizes work. Logged job/result/publication journals
bind leader fence, fresh job token and claim generation. Expired campaigns cannot
revive. Loss/uncertainty stops claims, cancels actual CPU/I/O and forbids publication;
normal shutdown drains work before releasing the fence. A timed-out confirmation
never extends local authority, even when the database committed the renewal.

| Maintenance setting | Default / contract |
| --- | --- |
| `GIT_RS_POD_UID` | Optional owner prefix; the chart supplies the Pod UID |
| `GIT_RS_LEADER_EXPIRY_SAFETY_SECONDS` | 2; safety margin subtracted from local lease validity |
| `GIT_RS_LEADER_PG_FENCE_LEASE_SECONDS`, `GIT_RS_LEADER_PG_FENCE_HEARTBEAT_SECONDS` | 20 / 5; live DB-clock renewal and independent local expiry |
| `GIT_RS_MAINTENANCE_JOB_LEASE_SECONDS`, `GIT_RS_MAINTENANCE_JOB_SECONDS` | 20 / 120; separate job lease and hard operation lifetime |
| `GIT_RS_MAINTENANCE_CONCURRENCY` | Exactly 1 source job |
| `GIT_RS_MAINTENANCE_SCAN_BATCH`, `GIT_RS_MAINTENANCE_SCAN_SECONDS`, `GIT_RS_MAINTENANCE_SCAN_BUDGET_MILLIS` | 100 / 60 / 1000; durable cursor, maximum batch 1000 |
| `GIT_RS_MAINTENANCE_DELETE_BATCH` | 100; maximum 1000 |
| `GIT_RS_CACHE_BYTES` | Maintenance range cache 512 MiB, maximum 512 MiB |
| `GIT_RS_MAINTENANCE_SHUTDOWN_SECONDS` | 90; range 60–120, shorter than pod termination grace |

Compaction preserves every catalog object, including unreachable objects. Automatic
reachability `full_gc` terminates with `reachability_retention_policy_required`:
there is no implicit retention/backup-root policy. Unsupported bucket versioning
and capacity exhaustion are explicit dead-letter errors; other transient failures
retry with bounded attempts/backoff. Permanent retired identities, staged intents
and multipart cursors survive restart and successful physical deletion.

From 0.1.18 to 0.1.19, upgrade readers and warmers together. No schema update
is needed. From 0.1.17 or older, refresh both databases as described below.
Plan for a cold blame pass with the
new producer. For [dedicated graph warming](docs/warm-reconcile-runtime.md#deep-merge-histories)
set `repositoryWarmer.graphSeconds` to the required path budget, up to 604800.
If large results time out during cache publication, set `repositoryWarmer.graphPublishSeconds`
to 2–3600 seconds instead of the default `jobSeconds`. Publication must still
finish within the path budget. Individual reader holds stay short.

Before a schema upgrade, drain source writers, readers, workers and maintenance.
Run `git-rs migrate` on the writable source primary, even on layout 3. For an
existing derived cache, run `git-rs cache-migrate` as its owner, even on layout 5.
Keep the same namespace, owner, object prefix and persistence policy. Then repeat
`init-source` with the existing worker binding and `init-cache` where deployed.
Where a repository warmer is configured, check `schema-ready` before restarting
compatible readers. For source-only deployments check serving readiness. Then
restart workers and writers. Do not mix older readers with extended manifests. Budget
for a cold pass when the producer changes. Verify a native checkout, fetch and
blame. No source or cache reset is required.

For installations older than 0.1.11, upgrade in two operations:

1. Drain incompatible processes, including old maintenance workers. Run `git-rs migrate`
   even for layout 3 before restarting an existing installation. Keep `maintenance.enabled=false`
   until readiness and a native smoke test pass. Use `git-rs schema-ready` with
   a repository warmer and serving `/readyz` on source-only installations.
2. Enable `maintenance.enabled=true` with the same image digest. Both replicas should
   become ready, but only one should answer `/leaderz` with 200. Validate a queued
   job and its immutable result before accepting maintenance.

For a new installation with automated migration, the chart creates a regular
migration Job alongside the workloads. Use `helm ... --wait --wait-for-jobs`.
The Job does not wait for serving readiness. Remove legacy Lease settings from
values; a retained Lease from a prior release no longer grants any authority.
There is no source downgrade/reset procedure. Preserve leadership fences and
journals; rollback requires a schema-v3-compatible binary and drained ownership.

## Catalog capacity

Use Helm `capacityLimits` or the same JSON object in `GIT_RS_CAPACITY_LIMITS`.
Set the same policy on all serving, publishing and warming processes. A restart
applies a new policy. Restart all readers *before* admitting a larger catalog.
Do not lower bounds or roll back readers below the largest stored repository.
Unknown fields, incompatible limits and out-of-range values fail startup.

| Field | Default | Upper bound |
| --- | ---: | ---: |
| `index_bytes` (sum of physical indexes) | 128 MiB | 2 GiB |
| `pack_objects` (one reader index) | 4,000,000 | 64,000,000 |
| `bootstrap_objects` (one empty-repository HTTP receive) | 600,000 | `pack_objects` |
| `export_edges` (fetch graph) | 10,000,000 | 4,000,000,000 |
| `export_bytes` (fetch output) | 64 GiB | 2 TiB |
| `upload_job_bytes` (fetch memory) | 1 GiB | 64 GiB |
| `object_bytes` (fetch object) | 128 MiB | 2 GiB |
| `decode_bytes` (fetch decoder) | 256 MiB | 8 GiB |
| `warm_commits` (repository census) | 2,000,000 | 8,000,000 |
| `blame_commits` (large-v1 history per path) | 1,000,000 | 8,000,000 |
| `blame_output_bytes` (large-v1 complete annotation) | 256 MiB | 2 GiB |

For example, set `capacityLimits.blame_output_bytes: 2147483648` with
`haCache.serving: true`, `haCache.memoryBytes: 3221225472` and
`haCache.readSeconds: 3600`. The last two settings correspond to
`GIT_RS_CACHE_MEMORY_BYTES` and `GIT_RS_CACHE_READ_SECONDS`. Use at least
`max(120, operationSeconds)` for the read hold: it covers both retrieval and
delivery. An abandoned hold can delay collection for up to that lifetime.
Large responses require at least 4 MiB per cache payload and enough signed-cache
RAM for the body plus 64 MiB after reserving a quarter for group projections.
The adaptive warmer caps this RAM at one eighth of its container limit; allow
at least 24 GiB of warmer memory for this example. If using a bounded namespace,
allow at least the logical body size plus 64 KiB, and six rows per 4 MiB chunk
plus eight more. Other stored artifacts and simultaneous readers also consume
quota. Account for the decoded working set and request timeout separately. The client also has
[its own output ceiling](docs/rblame.md). Baseline output, maximum source blob
size and the checkpoint and mapping limits are unchanged.

Use integers in bytes, not unit strings. For example, `{"index_bytes":536870912,
"pack_objects":8000000,"bootstrap_objects":5000000}` allows five million incoming
objects with enough space for a worst-case v2 index (`1072 + 36 * bootstrap_objects`).
`export_edges` also raises the bootstrap edge and read budgets above their 64 million
floor. Raising `upload_job_bytes` requires sized large-v1 serving and baseline receive.
Keep `decode_bytes` at least `object_bytes`. These ceilings do not allocate RAM,
extend deadlines, change ordinary push validation or make a 12 GiB multipart input
larger. Backup, truncation and compaction retain their separate limits. Rehearse
recovery before crossing those bounds. The limits below describe the defaults.

## Resource and service checks

- The serving process shares one RAM range cache (default 64 MiB) across requests.
  The entry size limit is 8 MiB for `baseline-v1` and half the configured capacity
  clamped to 8–128 MiB for `large-v1`. Total admission still applies. Metadata, buffer
  capacity, in-flight fills and evicted reader pins are charged in bytes without 4 KiB
  rounding. The lookup table targets one slot per 4 KiB of configured
  capacity, clamped to 256–16,384 slots. It can fall back to 256 slots
  on allocation failure. At most 256 shared fills run at once. Invalidation drops
  lookups without refunding pinned readers or allowing a crossed fill to reinstall itself.
  Accounting excludes allocator/kernel/TLS/runtime overhead and is not total pod RSS.
- Four admitted transports share one CPU runtime, default one worker/no queue. Raising
  `GIT_RS_BLAME_CONCURRENCY`/`GIT_RS_BLAME_WAITERS` does not raise resource quotas.
- Physical packs use bounded ranges, admitted indexes and controlled delta resolution;
  graph/selection/output buffers and replacement overlap retain separate capacity charges.
- Absolute transport deadlines cover headers, SSH handshake and blocked response writes; the
  operation budget is not reset after parsing. Health has a separate eight-request admission cap
  and one-second absolute connection budget, so a single trickling client cannot starve probes.
- Upload, receive and backup support up to 10,000 refs (1,024 bytes each), 4,096 packs,
  128 MiB of aggregate indexes and individual source packs up to 12 GiB. The baseline
  incoming pack/body limit is 4 GiB; expanded objects still have to fit the shared
  1 GiB CPU-job budget. The [bootstrap profiles](docs/large-receive.md) have separate
  wire and memory limits and require an empty repository.
  Chart defaults are provisional, not a guarantee that worst-case concurrent work fits.
- Fetch and bundle export (including the backup before truncation) use a graph
  object limit of `max(1000000, floor(total_index_bytes / 24))`, capped at
  5,592,405. Each physical SHA-1 index entry takes at least 24 bytes. This
  ceiling covers the catalog's distinct objects while retaining the existing
  limits of 10 million edges, 64 GiB of pack output, job capacity and deadline.
  A successful small push does not guarantee that a full clone fits these
  independent limits. Rehearse cold clones and restore from verified backups
  as the visible graph grows.
- Receive accepts at most 10,000 commands; truncation N is `1..10000` with retained
  commit metadata up to 64 MiB per branch. The rewrite shares the export
  session's graph limits and must fit one source pack (at most 4,000,000
  index entries). If the selection exceeds that count, the verified backup
  remains available and the source catalog stays unchanged. History listing
  traverses at most one million commits.
- `/livez` checks process responsiveness. Serving and maintenance `/readyz` require
  a writable primary with the current source tables and functions, not just layout 3.
  They do not certify S3 or replication health. `/leaderz` additionally requires live
  local authority. Gate initial exposure on migration and a native Git smoke test.
- `/metrics` on the health listener exposes request/phase/stage/dependency/subprocess histograms,
  failures, cache outcomes, S3 object bytes and admission rejections, alongside the active/cache
  gauges. See [metrics and PromQL](docs/metrics.md). Monitor pod/child RSS, CPU throttling,
  ephemeral storage and database replication separately.
- Enable `debugTimings: true` in the chart, or `GIT_RS_DEBUG_TIMINGS=1` before process start, for
  correlated stage records. A 1024-record lossy queue separates sink writes from request and SQL
  cleanup paths. Monitor `git_rs_timing_logs_dropped_total`; missing diagnostics never imply a
  successful or absent operation. Timing logs add profiling overhead; disable them for scoring.

Before production use, validate CNPG synchronous failover and unknown-commit behavior under the
actual topology, Ceph/RGW durability and deletion semantics, clock/deadline margins, namespace
admission policy, resource exhaustion, credential rotation and a coordinated restore drill.

CNPG `ANY 1` synchronous commit alone does not guarantee lossless automatic failover: the primary
and its acknowledged standby can become unavailable while a stale standby remains. Evaluate the
installed operator's experimental `postgresql.synchronous.failoverQuorum` option and test partitions
and promotion behavior. The chart does not claim that replica count or synchronous configuration
constitutes an HA acceptance test.

### Persistent history

For durable derived history, set `GIT_RS_CACHE_PERSISTENT=1` on the migrator,
bootstrap, readers and workers. Omit `GIT_RS_CACHE_NAMESPACE_BYTES`,
`GIT_RS_CACHE_NAMESPACE_ROWS` and `GIT_RS_CACHE_TTL_SECONDS`. With existing
writers quiesced, run `git-rs cache-migrate` as cache owner. This installs or
refreshes layout 5 and converts only the specified owned namespace.
`init-cache` alone cannot convert an existing bounded namespace. Existing live,
unexpired results retain their identities. Expired and invalidated results are
not revived. To return to bounded mode use a separate namespace and prefix.

Completed immutable results and history blocks have infinite expiry. A removed
file may still be read at a historical commit; deletion at a tip does not evict
it. Invalidation still applies. Source authorization remains mandatory. Workset
checkpoints and temporary chunk lookups retain finite expiry, as do job leases,
pins and reader holds. A live manifest keeps its chunks readable. Namespace byte
and row counters remain available with NULL maxima. Monitor actual storage and
backups: no automatic pruning of results from obsolete epochs or producers occurs.
