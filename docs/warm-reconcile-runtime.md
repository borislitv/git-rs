# Warm reconciliation: owned loopback integration contract

Run `tests/warm_reconcile_runtime.py` only against newly provisioned, disposable fixtures.
It drives the production `git-rs warm-reconcile --once` process, native Git HTTP pushes,
real PostgreSQL and a VersityGW POSIX backend. The restarted HTTP consumer is the existing
`blame-http-fixture` binary with the same Engine, default producer and signed cache settings;
its test-only observer distinguishes an exact `CacheHit` from a parent hit or recomputation.
This is a correctness contract, not evidence of periodic timing, resource isolation under load,
Kubernetes service readiness, or production qualification.

## Large signed-body I/O regression

Use a **fresh** fixture prepared below and run the same guarded command with
`tests/warm_body_io_runtime.py` in place of `tests/warm_reconcile_runtime.py`. This separate
test uses a synthetic 20 MiB source blob, `large-v1`, and 384 MiB of derived-cache RAM.
It delays the first real cache S3 exchange in each direction of the test by at least 2.20s
(source S3 is untouched). It requires the ordinary body-build lease to advance while the
staging exchange is blocked, the multi-chunk body to be durable before foreground starts,
and the restarted foreground to report an exact authenticated hit with native-exact bytes.
Run with the same 240s outer guard. A pass does not qualify 164 MB throughput.

For signed `large-v1` exact reads, a directory hint gets at most 2s. Only a ready key
qualifies for up to 24s **total** from probe start. The hint does not authenticate the root,
provide source access, replace read holds, or count an independently verified parent hit as
an exact hit. The
unchanged-parent read, baseline profile and unsigned cache mode retain the 2s allowance
per lookup. A ready-but-unavailable payload can still consume the longer bounded window.

For signed `large-v1` publication, the provisional serial-I/O envelope is 2s plus 0.5s per
started 4 MiB logical chunk, at most 34s. That is 22s for 164,000,000 bytes or 22.5s for
164 MiB. This covers staging, root CAS and confirmation, not attribution. A scoped heartbeat
renews the original cache build before staging and every 2s during it; each periodic renewal
RPC has at most 1s. The window also ends at the original operation/control/build deadline,
whichever is first. Neither source holds nor build hard limits are extended. Baseline and
unsigned publication keep their original 2s budget. For a 164 MB test, provision enough
cache RAM for the retained decoded body **plus** codec and transport workspace (the default
64 MiB is insufficient), and keep enough of the configured read hold for output consumption
after chunk verification. Budget arithmetic is not a latency measurement: capture real
chunk counts, staging/lookup wall times, cache allocation and SQL/S3 waits before tuning.

### Initial warming over multiple quanta

For an operator-controlled one-off run, put `GIT_RS_BLAME_RESOURCE_PROFILE=large-v1` and
`GIT_RS_WARM_INITIAL_SECONDS` in the scoped worker environment, then run
`git-rs warm-reconcile --once`. Without the initial-budget setting the ordinary small
job path is unchanged. Do not set it on periodic `warm-reconcile` or on `serve`.
Both the aggregate and per-quantum budgets must allow at least 2 seconds (3 in
adaptive mode), including time to acquire a source snapshot before publication.

| Setting | Default when enabled | Maximum |
| --- | ---: | ---: |
| `GIT_RS_WARM_INITIAL_SECONDS` (aggregate scan work, all targets) | explicit | 7,200 s |
| `GIT_RS_WARM_JOB_SECONDS` (each quantum, including finalization) | 120 | 300 s |
| `GIT_RS_WARM_SEGMENT_EDGES` (all parent edges per segment, including unchanged edges) | 256 | 16,384 |
| `GIT_RS_WARM_INITIAL_SEGMENTS` (computed segments per target, plus one finalization) | 2,048 | 4,096 |
| `GIT_RS_WARM_INITIAL_LANES` (adjacent segments per quantum, capped by available CPUs) | 1 | 16 |
| `GIT_RS_WARM_INITIAL_MIB` (shared per-target admission for retained summary and active work) | 4,096 | 32,768 MiB |
| `GIT_RS_WARM_INITIAL_RANGE_MIB` (separate immutable source range cache) | 32 | 1,024 MiB |
| `GIT_RS_WARM_QUANTUM_PAUSE_MS` (no source hold during pause; optional pacing) | 0 | 5,000 ms |

The worker plans adjacent bounded windows under one scoped hold per quantum. Independent
producers run against that same hold, deadline and capacity budget. The worker folds the
completed segments in newest-to-oldest order into a single in-memory prefix before dropping
the hold. The segment limit counts all folded windows, including parallel ones. The prefix
has no serialization/import route; original allocation tokens
retain their capacity and controls. A new quantum uses a fresh session and deadline but must
match repository, principal, branch, tip, path, generation, epoch, and the core producer and
options scope. No warm source, cache or build hold crosses quanta. Revocation or a mismatch
discards the prefix. A merge, rename or boundary declined by the segment producer discards
the prefix and tries the normal bounded reconciliation path. Restart begins again from the
durable target, not from a partial body or persisted frontier.

Only the final quantum may sign the ordinary body, and only after the core finishes the
complete locally computed prefix and verifies its provenance. After confirming body publication,
the same live worker may also publish a signed completed attribution map from that local result.
Map publication is optional and has its own key and build lease within the final quantum's budget.
It uses at most a quarter of the remaining time, capped at 15 s, and skips claiming if the
allotted time cannot support a whole-second build lease.
A later authorized GET of a changed tip may reuse this map after validating the intervening history.
An existing exact body is a skip, even if its map is absent; to populate maps for old body-only
entries, warm after expiry or in a fresh cache namespace. No imported maps or WorkSets are promoted
into local signing authority. The foreground budget is unchanged.
Admission is not an RSS guarantee; configure pod limits separately. The aggregate and quantum
deadlines are work deadlines; bounded lease cleanup may finish after them. Use an outer process
guard for a hard wall-clock limit. Run only one initial worker per target: replicas can duplicate
prefix work because no partial-build lease survives a quantum.

For the synthetic runtime contract use a fresh fixture below and substitute
`tests/warm_initial_runtime.py` in the same guarded command. It requires multiple committed
hold releases, tests ACL revoke and process termination between quanta, checks memory and
segment-count exhaustion, and requires a restarted foreground exact hit with native bytes.
In a separate warm pass with enough time for an optional build lease, it then pushes 16 append
commits in one batch and checks that a fresh foreground process uses the signed map for every
unchanged line, without a full scan or a new signed result.
Add `--cache-placement all-pg` to use a compressible multipart fixture. It omits cache S3
configuration, checks PostgreSQL placement and the stored and logical hashes of each data
chunk, then compares the fresh HTTP hit through socket EOF. The default tests S3-backed chunks.
Use `--initial-lanes 2` with at least two fixture CPUs to exercise parallel production, expiry
of the prior control, and ordered reduction before publication. The window size and resource
budget must be qualified against the workload. If a segment,
or the final metadata/encoding/publication quantum, cannot fit, the job fails rather than
extending time or signing incomplete work.

## Prepare and run

1. Obtain **prebuilt, same-revision** Linux `git-rs` and `blame-http-fixture` (the release and
   fixture binaries produced by the regular runtime build), and a full native Git **2.56.0**
   installation including its HTTP helper. Record binary digests and PostgreSQL/VersityGW
   versions outside the secrets file. The harness does not build or download anything.
2. Start a fresh PostgreSQL primary and IAM-enabled VersityGW on `127.0.0.1` only, with
   private, empty data directories. Use PostgreSQL SCRAM for TCP, and use admin credentials
   only for provisioning. For a local PostgreSQL installation, a typical startup is
   `pg_ctl -D "$PGDATA" -o '-h 127.0.0.1 -p 55432' -w -t 10 start` after `initdb`.
   Use the VersityGW release's `posix` mode and listen-address option; if using the prebuilt
   repository fixture image, publish its port 7070 only to `127.0.0.1`. Do not reuse a
   shared gateway or its administrators' credentials in application environments.
3. As the fixture PG administrator, create the following logins and databases. Assign
   individual disposable SCRAM passwords using `psql`'s interactive `\password ROLE`
   command or your local fixture secret mechanism. Do not put real credentials in SQL
   history or a committed file. Save the **same** repository UUID in the two marker strings,
   the JSON and the VersityGW source-reader policy. Generate fresh UUIDs for another run.

   ```sql
   CREATE ROLE warm_source_owner LOGIN;
   CREATE ROLE warm_cache_owner LOGIN;
   CREATE ROLE warm_reader_example LOGIN NOINHERIT;
   CREATE DATABASE warm_src_example OWNER warm_source_owner;
   CREATE DATABASE warm_cache_example OWNER warm_cache_owner;
   COMMENT ON DATABASE warm_src_example IS 'git-rs-warm-runtime:ac000000-0000-0000-0000-000000000001';
   COMMENT ON DATABASE warm_cache_example IS 'git-rs-warm-runtime:ac000000-0000-0000-0000-000000000001';
   REVOKE CONNECT ON DATABASE warm_src_example FROM PUBLIC;
   REVOKE CONNECT ON DATABASE warm_cache_example FROM PUBLIC;
   GRANT CONNECT ON DATABASE warm_src_example TO warm_reader_example;
   ```

   Leave both application schemas absent. The script first creates the pre-warm v2 source
   schema and an existing repository row, then migrates to v3, grants the narrow warm
   API, and reruns `migrate` to verify that it preserves both the existing repository and the
   grants. It uses the actual scoped login to list the configured slot and checks that it has
   no source table grants. The independent artifact DB is migrated with `git-rs cache-migrate`.
4. Provision two fresh VersityGW buckets and three distinct application access keys. Use
   the gateway's normal IAM/ACL administration for the exact pinned version. Inspect the
   installed policy before running; the script does not probe write or delete denials or
   infer prefix scope from an access-key string.

   | Credential | Required access |
   | --- | --- |
   | `source_s3` | Source bucket pack/index reads and publication writes, including the receive multipart operations. |
   | `warm_source_s3` | **Only** `s3:GetObject` on `arn:aws:s3:::warm-source-example/repos/ac000000-0000-0000-0000-000000000001/operations/*` (including range GET). No other source prefixes, listing, write or delete. |
   | `cache_s3` | Read/write, not delete, under `arn:aws:s3:::warm-cache-example/cache/ac000000-0000-0000-0000-000000000002/*`. |

   If the selected gateway configuration cannot enforce a prefix-only source-reader key,
   stop rather than substitute a broad identity. The cache PG login is intentionally shared
   between warmer and observer: the current cache DB guard binds a namespace to its database
   role as well as its owner UUID. This is separate from both source logins. The script uses
   the cache schema owner in the disposable cache DB for migration and expiry injection; it is
   **not** a production cache role recipe.
5. Save this JSON shape with synthetic fixture values in an owner-private `0600` file.
   Create a separate, empty `0700` work directory of at most 80 bytes in path length. Place
   it **under a protected real directory**, not under `/tmp` or other group/world-writable
   ancestors: the Rust signing-file check rejects those ancestors even if the final directory
   is private. A short `$HOME/warm-run` in a private account is suitable.

   ```json
   {
     "pg_port": 55432,
     "s3_port": 57070,
     "repository": "ac000000-0000-0000-0000-000000000001",
     "namespace": "ac000000-0000-0000-0000-000000000002",
     "owner": "ac000000-0000-0000-0000-000000000003",
     "source_db": {"database": "warm_src_example", "user": "warm_source_owner", "password": "REPLACE"},
     "cache_db": {"database": "warm_cache_example", "user": "warm_cache_owner", "password": "REPLACE"},
     "warm_role": {"user": "warm_reader_example", "password": "REPLACE"},
     "source_s3": {"bucket": "warm-source-example", "access": "REPLACE", "secret": "REPLACE"},
     "warm_source_s3": {"access": "REPLACE", "secret": "REPLACE"},
     "cache_s3": {"bucket": "warm-cache-example", "access": "REPLACE", "secret": "REPLACE"}
   }
   ```

6. From the APP root, run:

   ```sh
   timeout --kill-after=15s 240s python3 -B tests/warm_reconcile_runtime.py \
     --owned-loopback synthetic-only --config "$HOME/warm-fixture.json" \
     --workdir "$HOME/warm-run" --git /absolute/native-git-2.56.0/bin/git \
     --binary /absolute/prebuilt/git-rs --observer /absolute/prebuilt/blame-http-fixture
   ```

   Keep the logs private. Stop the fixture daemons, then dispose of only the two marked
   databases, two fixture buckets, the generated signing file and the test directories.
   Use new fixture state on reruns. A timeout wrapper must send SIGTERM first so the harness
   has a chance to stop its child process groups.

## Pass criteria

- The production receive listener reports `/readyz` before use. An initial native push
  produces no cache entry; one worker pass warms the initial raw-byte path. Two subsequent
  pushes change that file while no worker is alive. After receive stops, one new worker
  process publishes exactly the newest changed tip, not the intermediate tip. The exact
  canonical key and a live S3-backed child must exist before any HTTP request for the tip.
- A fresh foreground process returns native Git's exact 200 porcelain bytes and increments
  only the exact body-hit counter, with no foreground computation or body build claim.
  Neither that hit nor another `--once` scan changes the ready immutable body identity.
- Logical eviction expires **every** directory entry for the isolated namespace, including
  WorkSets, completed maps and seeds. The script waits for the old build leases on the DB
  clock; it does not delete S3 objects or manufacture cache payloads/signatures. A new worker
  must publish a fresh payload for the same exact key; another fresh observer must hit it.
- A revoked Alice cannot read her retained signed body; an ungranted Bob gets the same
  empty denial (`500` under the current fixed-principal handler). Rebinding the slot while
  Bob is ungranted publishes nothing. After granting Bob, the worker publishes a distinct
  principal-scoped key; Bob gets a native-exact hit and Alice remains denied. All read holds
   drain and warm passes never change source publication state.

## Continuous repository discovery

`git-rs warm-repository` is a long-lived process for one Git principal. Configure
the dedicated database login once with `git-rs init-source ROLE SLUG PRINCIPAL` as the source
application owner. The command initializes an empty database, grants the scoped function API
and records the binding; it grants no Git ACL. On the separate cache database run `git-rs
init-cache` with the cache namespace, owner and quotas. Repeating either command on the current
schema is supported. Existing earlier schemas require an explicit migration. The
[`repository-ha` Helm profile](../charts/git-rs/examples/repository-ha.yaml) automates first
installation and checks both databases before starting `serve`.

Both ordinary and adaptive `warm-repository` use the initial warmer and require
the `large-v1` profile on a 64-bit runtime. Select the profile explicitly in
the worker's own environment. Configure source PostgreSQL and S3
access, the initialized cache connection, namespace, owner and storage settings,
and the same protected 32-byte signing key as the readers. For example, with
those connections configured, use these explicit budgets for an ordinary sweep
with `GIT_RS_WARM_MEMORY_LIMIT_BYTES` and `GIT_RS_WARM_CPU_LIMIT_MILLI` unset:

```sh
GIT_RS_BLAME_RESOURCE_PROFILE=large-v1 \
GIT_RS_BLAME_CHECKPOINT_KEY_FILE=/etc/git-rs/checkpoint.key \
GIT_RS_CACHE_MEMORY_BYTES=402653184 \
GIT_RS_WARM_INITIAL_MIB=4096 GIT_RS_WARM_INITIAL_RANGE_MIB=64 \
GIT_RS_WARM_INITIAL_LANES=1 GIT_RS_WARM_JOB_SECONDS=300 \
GIT_RS_WARM_INITIAL_SECONDS=7200 git-rs warm-repository
```

Here each selected (tip, path) gets up to 7,200 seconds across quanta of at
most 300 seconds each. In contrast, `warm-reconcile --once` shares its initial
deadline across all slots. Size the worker for the job, source and derived caches,
census and runtime overhead; these example settings are not a process memory cap.

For a worker in the same trust boundary as `serve`, run `git-rs init-source
--use-app-credentials SLUG PRINCIPAL` as the application owner and use the same source
PostgreSQL and S3 credentials in both workloads. The command binds the current login
without issuing any grants. This mode does not restrict what those credentials can do
outside the warmer. The Git principal's repository ACL is still required for warming.

The slug `/` selects the exact repository served at the Smart HTTP origin root.
It does not grant discovery or access to any named repository.

For all current and future repositories readable by one principal, bind the worker with
`git-rs init-source git_rs_warm '*' alice` (quote the literal `*` in the shell).
This selector is specific to `init-source`. It replaces the login's previous binding.
It neither creates permissions nor changes which principals can use signed results.
The source object reader must independently be able to read each included repository's
pack prefix. A narrowly scoped reader key does not gain access through SQL discovery.

**Upgrade:** follow the [source layout 3 procedure](../OPERATIONS.md#source-layout-3).
Drain serving, maintenance, workers and other source writers before migrating.
After `git-rs migrate`, repeat `init-source` with the intended login, selector
and principal before starting the compatible worker. This also installs the new
function grants for a dedicated login. `schema-ready` alone does not do this.

Each sweep discovers readable repositories with `refs/heads/*` in pages of 128 UUIDs.
Each repository has a separate head listing and a separate census, even for identical
commits. A change behind the page cursor is picked up on the next sweep. The worker
processes one repository at a time; a failed census does not abort the others.
Within a repository each reachable commit
contributes at most once to each exact byte path it changes relative to its first parent (a root
is compared to the empty tree); the walk follows **all** parents. Renames do not join names. A
file with **more than** `GIT_RS_WARM_MIN_COMMITS` changes (default 1000) is selected on each
distinct branch tip where it still exists. There is no configured path list or top-N. The worker
can extend its RAM census by just the new commits when it proves all previous tips are still
reachable. It recounts after restart, authority/epoch change or an unproven continuation.
The first census still needs history and tree differences; signed blocks can supply these
on restart. The per-repository bounds are 10,000 heads, 2,000,000 commits by default,
8,000,000 parent edges and 256 MiB of path accounting. `warm_commits` in
`GIT_RS_CAPACITY_LIMITS` raises the census commit ceiling and the maximum accepted selection
threshold, not the separate `blame_commits` budget. Exceeding a bound fails that repository's pass. In the log,
`commits` is the index size, `census_new` the number merged into it this sweep (including
`index_hits` restored from signed blocks), `selected` the
number of (tip,path) attempts and `candidates` the number of paths above threshold before
checking current membership. File failures are counted and retried on a later sweep.

On threshold crossing a path moves from the counter map to an ordered candidate set.
`tip_scans` counts distinct tips requiring candidate resolution. `tip_trees` counts the
tree objects examined for this resolution, excluding the census and blame itself. Each
visited directory requires parsing its flat list of entries. Only candidate directories
are expanded; no leaf blobs are fetched for selection. Empty candidate sets require no
tip reads. Links are files, never followed; directories, missing paths and gitlinks are skipped.

The worker retains complete per-tip selections in RAM (8 MiB accounting limit per repository,
including empty selections). A wider selection is processed in full and resolved again next
time. Unchanged tips retain their selections across proven advances unless another branch
pushes a path over the threshold. A recount, principal change or storage epoch change resets
all selections for that repository. Each sweep retains up to 512 MiB of estimated index
state for the next sweep, separate from the active census and job budgets. Overflow causes
replay, never a top-N cutoff. The old and new sets can overlap during a sweep.
Even when `tip_scans=0`, each target goes through fresh source acquisition and the normal
signed-body readiness check. Selection reuse cannot hide expiration or a failed build.

### Deep merge histories

For an exact repository with long non-linear history, use an adaptive worker
with a persistent signed cache. Set `repositoryWarmer.graphSeconds` (2–604800
seconds per path, up to 7 days) and optionally `graphLanes` (1–32, default 1), or the environment
variables `GIT_RS_WARM_GRAPH_SECONDS` and `GIT_RS_WARM_GRAPH_LANES`. Omit both
to keep the normal lineage and segment strategy. A wildcard worker cannot
use this mode. The normal census and strict selection threshold still apply.

The worker first looks for each exact signed body. On a miss it runs ordinary
blame across the graph instead of building linear summaries up to a merge.
Each lane needs at least 4 GiB from the half of container memory available
to jobs. CPU and memory can reduce the requested width. Large catalogs and
outputs may need fewer lanes. With multiple lanes and more paths than lanes,
the first wave starts with the paths changed by the most distinct commits in
the census. Ties and the remaining work follow byte order. This never narrows
the selection. An interrupted pass keeps its cursor order instead. Log target
numbers still refer to byte order, not scheduling order.

`graph_progress` counts completed source calls per target, including shared-index
probes that miss and the subsequent fallback reads. The worker samples every
1024 calls and logs at most once per ten minutes. CPU-only work may not produce
a sample. `graph_walk` reports completed
attribution time, commit and diff counts, raw blob reads and physical verification
work before encoding and publication. `blob_ms` is included in `walk_ms`; `sha1_ms`
includes metadata and may overlap blob acquisition. Do not add these times.
`graph_confirmed` covers the current batch for one tip. Check `repository_warm`
for the expected selection and zero failures after the final head check.

Each source read uses a short hold (`repositoryWarmer.jobSeconds`, at most
300 seconds plus cleanup). For large annotations set `repositoryWarmer.graphPublishSeconds`
(`GIT_RS_WARM_GRAPH_PUBLISH_SECONDS`, 2–3600, default `jobSeconds`) to allow
one signed publication to span successive overlapping, rechecked source holds.
The build deadline is fixed at publication admission. The path deadline includes
the initial probe, attribution, waiting for the publication lane and publication
itself. Raising `graphSeconds` does not raise the caps on individual holds or
build leases. Pack preload uses the same configured
time limit separately for each pack; the sweep has no single seven-day deadline.
Replacement holds overlap for the same tip,
generation, epoch and principal. A lost claim or changed source prevents
completion. The worker verifies published results through signed reads before
reporting `graph_confirmed`; an interrupted cold path restarts from scratch.

### Signed history blocks

`warm-repository` saves completed first-parent runs in the independent derived
cache. Each `history-index-v1` block contains up to 256 commits (1 MiB accounting
limit), all parent IDs, and exact changed byte paths. Changes to trees and gitlinks
are tracked separately from file counts. If that optional set is too large, all
path queries for the row fall back to physical comparisons. A commit too wide for
a block still counts in full; readers may have to walk it again.

After restart, the worker starts from newly authorized branch heads. It counts each
reachable commit once, following side parents separately. On a miss it checks up to
64 first-parent IDs at a time for an older block boundary before diffing. Directory
hits only suggest where to split. Each block needs a live source hold, normal cache
integrity checks and a separate MAC over the namespace, writer, repository, principal,
epoch, exact starting SHA-1, format, policy, producer and contents. Ref generation
still fences live access but is absent from immutable keys. Only fresh physical
comparisons are signed. Missing, expired or invalid blocks are recomputed; a failed
authentication invalidates only the matching payload. Keep the signing key consistent
on readers and writers. The worker checks the head set again before merging counts.

`census_new - index_hits` measures commits processed physically for the census, not
object reads or blame work. A stable in-memory sweep reports zero for both. The
server index is never sent as a client commit-graph.

### Attribution and runtime checks

A signed exact body, or a signed body from a physically proven unchanged immediate parent, is
already usable. Otherwise the worker computes a local result under fresh source holds and
publishes the body and, when available, an attribution map. A foreground GET after a push can
use a prior map and compute only the changed suffix. A composed response neither re-signs
imported attribution nor claims the body key needed by the local worker. If the candidate
is rejected, a completely local result may still claim that key before publication.
Producing a new signed base on a **changed** file may therefore still traverse its history.
The census and the durable attribution map are different things. Expired artifacts are misses;
the all-PG worker runs a bounded, leased cache reclamation batch each sweep. Keep namespace
row/byte headroom and size TTL for the full sweep when using bounded retention. These budgets
are not guarantees that every file will fit or that the first GET meets a latency target.

The initial warmer reuses the census parent graph to plan the interior of linear windows.
Boundary commits and blobs are resolved physically, and the producer still checks the
actual history, declining unsuitable windows for ordinary attribution. Only locally
computed results are signed. `GIT_RS_DEBUG_TIMINGS=1` reports `initial_warm_plan` and
`initial_warm_quantum` separately. For `large-v1` the shared immutable source cache admits
entries up to half its configured capacity (entry limit clamped between 8 MiB and the
configured catalog budget, 128 MiB by default). Total cache admission still applies.

### Adaptive repository warming

To opt in on `warm-repository` with `large-v1`, set both
`GIT_RS_WARM_MEMORY_LIMIT_BYTES` and `GIT_RS_WARM_CPU_LIMIT_MILLI`. Do not set
`GIT_RS_WARM_INITIAL_MIB`, `GIT_RS_WARM_INITIAL_RANGE_MIB` or `GIT_RS_WARM_INITIAL_LANES`.
Use the container limits, not node capacity. For example, for a 16 GiB, 8 CPU
container set `GIT_RS_WARM_MEMORY_LIMIT_BYTES=17179869184` and
`GIT_RS_WARM_CPU_LIMIT_MILLI=8000`. Requires a 64-bit target and at least
4 GiB. One half of memory is the job admission ceiling, one quarter is shared
source data and 1/32 (at most 1 GiB) is the derived cache. The job includes a
shared decoder quota of one quarter of job bytes for eligible catalogs. These
are allocation limits, not an RSS guarantee. Allow headroom for retained census
data, runtime, network, codecs and thread stacks. The initial lane count is the
smaller of available parallelism, whole CPU units (minimum one), one lane per
512 MiB of job memory and 128. Linear windows use at most 64 edges. Workers
reduce concurrency and then window length under pressure and grow after fast batches.

For a deep import, size `GIT_RS_WARM_INITIAL_SEGMENTS` for both linear windows
and segmented fallback. A path added after the root may need a final window
to discover its missing predecessor. Allow at least the history depth divided
by the smaller of 64 and `GIT_RS_WARM_SEGMENT_EDGES`, rounded up. For example,
65,536 windows of 64 edges cover four million commits. Shorter windows under
pressure or an exhausted per-target deadline can still require another pass.

Upgrade the existing source schema with `git-rs migrate` and repeat `init-source`
for the intended binding before switching the worker. Follow the [layout 3
upgrade](../OPERATIONS.md#source-layout-3). Direct and group grants are both
effective; multiple grants do not duplicate heads. The old sweep is still the default. A worker polls
the committed repository generation once per idle second and reconciles stable
heads at `GIT_RS_WARM_INTERVAL_SECONDS`. One scheduling claim covers one repository
for a login for up to 330 seconds, renewed before acquiring a new source hold.
Push transactions already advance generation, so consecutive publications coalesce
without an extra push-side call. The claim does not grant Git access. A stopped
worker's lease and read holds must expire before another worker can resume.

**Fair scheduling requires the current source functions.** Even on an existing layout 3
installation, refresh them with `git-rs migrate` before switching workers. This preserves
the queue, grants and existing data. The older function signatures alone do not ensure
fairness. Newly discovered repositories and changed generations become eligible immediately
but no longer jump ahead of older overdue work. A live claim excludes its own repository
from the pending check.

One worker still processes one repository at a time. At safe boundaries it checks for
peers after 16 work units or 10 seconds, whichever comes first. Units include census
blocks, batches that advance linear or segmented attribution, and selected paths
(including hits) or completed tips. When a peer is due the worker releases its claim and
makes the unfinished pass eligible again in one second. This is not a wall-clock timeout: a
source operation, restoration of saved blocks, final publication or ordinary attribution
can take longer. A worker alone does not interrupt a file just to poll the queue.

On the same worker, an unchanged head listing resumes at the unfinished target, with
failed files still due for retry after this pass. A changed listing discards unfinished
calculations and starts a fresh pass. Within the same repository, principal and storage
epoch, the worker starts near the unfinished tip and path and wraps around to cover
earlier branches and newly eligible paths. If a file calculation was interrupted, the
new pass tries other targets before retrying that file. Every attempt uses the current claim.
Scheduling positions, partial census walks and admitted local prefixes share the existing
512 MiB retention allowance. A prefix retains its remaining work time and segment count,
not a source hold or a decoder. Eviction, restart or delivery to another worker can
require replay from authenticated records or recomputing a local segmented prefix.
Adaptive `GIT_RS_WARM_INITIAL_SEGMENTS` still defaults to 2,048 and accepts up to
65,536 windows; raising it does not raise graph,
memory or time limits. Other modes keep the 4,096 maximum.

For regular files present under one literal path through a linear ancestry,
`blame-transition-v1` records complete signed Myers edits. Inside a physical window
the worker keeps one controlled line dictionary and reuses the already prepared
side of the next comparison. A position hint requires exact line bytes including
the terminator. Myers and line sliders use Git's zero-context shared-tail view;
the next comparison still has the full prepared sequence. Per-lane
scratch reserves pages against the job before use and returns the charge on
cleanup; no dictionary or token ID is persisted. Each completed physical
span reduces to a dictionary of surviving origins and ordered source ranges.
`blame-span-v1` shortcuts can accelerate recovery. `blame-lineage-v1` is the ready
tip index. Its independently authenticated records link the endpoint commit, blob
and line count to the next record. In persistent mode a new tip can reference an
older index; after eight layers publication copies existing certificates inline
to bound manifest reads. No imported data is signed again. Interrupted work may
require restoring many transition records. Neither a census block nor an isolated
transition proves that the complete result is ready. Merge, rename and missing
path cases retain the ordinary segmented/native Rust attribution path.

Reader readiness does not wait for warming. A new process reads the shared
index from the configured cache (including all-PostgreSQL deployments) on
demand. A [foreground extension](blame.md) can join an unpublished tip's
physical suffix to an indexed ancestor. Only the worker publishes the new
lineage. A cold first read may take longer than subsequent range selections.

`git rblame -L` sends only intersecting group headers. On the first request a
reader verifies the complete signed chain and the physical blob. A signed,
persistent reader may keep a local table of group boundaries, headers and the
v1 digest computed from the entire verified blob. The table is private to the
signer, full artifact key and source generation. Every hit still acquires a
fresh source hold and checks authorization, reachability and producer validity.
`git_rs_blame_group_reuses_total` counts these selections. The LRU retains at
most 16 tables within a quarter of the derived memory budget. Construction and
evicted response pins also consume that budget. If admission fails, the ordinary
selection still works. Historical warmed tips retain independent
keys. Arbitrary interior commits without their own completed index may require
ordinary attribution. Producer changes and signing key rotation require rewarming.

Dense readers can admit a catalog of at most 128 packs totaling at most 3/4 of
the source cache. Each complete pack is checked against its catalog digest.
Other catalogs retain sparse reads. A shared physical decoder rechecks the ordered
pack and index identities for every new lane. `GIT_RS_DEBUG_TIMINGS=1` enables
`warm_dense_pack`, `lineage_decoder` and `lineage_quantum` diagnostics. The
`lineage_ready` record reports logical index bytes for that publication only,
excluding transition records, older layers, manifests and storage overhead.

Run `tests/warm_lineage_runtime.py` with the same fresh, owned loopback fixture
arguments as the repository test below, with `git-rblame` next to `git-rs`.
It uses separate database roles, tests the additive migration on a populated
schema, kills a worker and advances its expired scheduling lease, compares native
full and range output, and exercises two consumers. With one worker it makes three
stable peers due during a long file, checks that they finish before that file, pushes a
new peer tip, and refuses one target until a later path has completed. With the worker stopped it
checks fresh readers at +1, +100 and +101 from a layered index, watches for
provider requests for the base's parent commit, and exercises wrong-signer
fallback, native clone/fetch and a separate generated merge and type-change
history. Use a fresh fixture for each run.

### Retention and compatibility

A gitlink is not a blob. When a regular file replaces it, the old submodule
commit cannot supply lines. The generated history tests foreground attribution
and warmed reads against native Git. The worker test also refuses publication
of one body, checks progress on the other path and verifies recovery on retry.

With `GIT_RS_CACHE_PERSISTENT=1`, completed results are retained across branch changes,
including deletion of the file. Historical commits remain queryable. There is no
automatic reachability-based deletion: a force push, epoch change or producer upgrade
can leave unused results. Corruption invalidation, temporary workset expiry, build
and reader leases and orphan cleanup still apply. A live manifest protects its
children even after their temporary directory entries expire. See [retention](../OPERATIONS.md#persistent-history).

The derived namespace counts logical bytes **before** compression. For live payloads,
compare `sum(size)` with `sum(coalesce(stored_size,size))` in `git_rs_cache.payloads`,
filtering on `namespace` and `state='live'`. Physical storage also includes SQL metadata,
indexes and any replicas; expired or retired rows are not a list of warm responses.

To run the repository-wide contract, use the **fresh owned loopback fixtures** described above.
For two PostgreSQL servers, create the cache owner and marked cache database on the second
server and set `cache_pg_port` in the JSON (defaults to `pg_port`). Only the source server needs
the read-only worker login. Cache S3 is unused. This contract prepares independent Git answers
before the push, suspends the worker, reads the new SHA, its repeat and the old SHA to EOF,
then resumes the same worker and verifies its incremental census and newly signed base.
Fresh workers verify replay, a merge after a push and recovery from a corrupted block
with repaired plain digests. A separate native clone checks local changed-path filters,
fetch, log and blame, comparing with Git run with the commit-graph disabled.
The multi-repository phase uses the shared application login and source key in the same
disposable fixture. It checks grants, revocation, different counts at identical commits,
candidate pruning, failed-target isolation, file restoration and branch removal.
Instead of the slot harness run:

```sh
python3 -B tests/warm_repository_runtime.py --owned-loopback synthetic-only \
  --config "$HOME/warm-fixture.json" --workdir "$HOME/warm-run" \
  --git /absolute/native-git-2.56.0/bin/git --binary /absolute/git-rs \
  --observer /absolute/examples/blame-http-fixture
```
