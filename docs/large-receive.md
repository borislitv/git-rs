# Opt-in native HTTP bootstrap receive

`baseline-v1` (the default) keeps normal Smart HTTP and SSH receive limits and
normalization. For the initial Smart HTTP push into an authorized snapshot with
**no refs and no packs**, set `GIT_RS_RECEIVE_RESOURCE_PROFILE` on a dedicated
`git-rs serve` process to `large-bootstrap-v1` (RAM) or `multipart-bootstrap-v1`
(private S3 staging).
`serve` requires a Smart HTTP listener and rejects a source cache over 64 MiB
with this setting. Set `GIT_RS_BLAME_CONCURRENCY=1` and
`GIT_RS_BLAME_WAITERS=0`; the constructor rejects other values for the large
profile. Blame can keep its baseline resource profile. Use a 64-bit runtime.

The native client needs no custom protocol or catalog loader. For example, from
a synthetic repository with the desired refs:

```sh
git -c http.postBuffer=65536 push https://git.example.invalid/team/project.git \
  refs/heads/main:refs/heads/main
```

The small client buffer allows streaming HTTP/1.1 chunks. The service accepts
identity bodies framed by either Content-Length or chunked transfer. The gateway
must admit the body size and timeouts without buffering the whole upload. Select
an appropriate finite `GIT_RS_OPERATION_SECONDS` (at most 3600); framing, indexing,
graph validation, S3, SQL and status share the original absolute deadline. The
RAM profile's single PUT may use the remainder of that deadline rather than the
baseline 110-second per-request cap. Use an S3 endpoint that accepts a signed
single PUT at that profile's limit. Return the listener to baseline after bootstrap for
normal updates. Packed bootstrap does not support gzip, `REF_DELTA`, thin packs,
duplicate object IDs, or extending existing history; it supports native full
objects and backward `OFS_DELTA` entries only. Normal updates use the same
baseline admission and incoming-pack validation, including SSH.

## Private S3 staging

`multipart-bootstrap-v1` streams the compressed pack during HTTP intake. There
is no fixed HTTP length ceiling, but the pack itself is limited to **12 GiB**
(1,536 parts of 8 MiB, with a possibly shorter last part). The **13 GiB** job
budget covers live backing, including validation, the index and range buffers.
The other default inventory and graph bounds in the table below apply to both
profiles. To adjust the object and graph counts, see
[catalog capacity](../OPERATIONS.md#catalog-capacity). The input size, physical
decoder and live memory limits remain independent.

1. Before initiating multipart upload, the receiver checks the command batch,
   creations against the empty snapshot, the live write prefix and the pack
   header. It commits two `planned` intents under unique operation keys. No
   database transaction stays open while waiting for the client or S3.
2. The receiver records SHA-256 digests for each part and the whole stream.
   Only terminal HTTP framing allows completion of the private pack. Readers
   cannot discover it through the catalog. Inventory and the typed walk use a
   four-page cache of 8 MiB ranges, verifying every page fill against the
   original digest, including reloads. Full objects and delta instructions can
   cross page boundaries. The receiver never buffers the whole pack in RAM.
3. After validation it checks write access again, uploads the index by multipart,
   and re-reads both objects in bounded ranges, comparing their sizes and full
   digests. A multipart ETag is not a content digest. Only then can it mark both
   intents uploaded. The final SQL transaction still checks the current ACL,
   live lease, storage epoch and old OIDs before publishing the complete batch,
   catalog and any closure proof. The keys become authoritative without a copy.

Allow signed initiation, part PUTs, completion, abort and range GETs. Incomplete
uploads with a known ID get a bounded best-effort abort. Unpublished intents
survive errors, including lost initiation/completion replies. The elected
maintenance worker needs permission to list and abort outstanding uploads and
reclaim retired keys. Never delete objects just because a client lost its reply.

| Resource | `large-bootstrap-v1` bound |
| --- | ---: |
| Framed HTTP body including commands | 4,608 MiB |
| Simultaneous receive/job/result owners on the shared pool | 1 |
| Live charged capacity, including old/new buffer growth overlap | 10 GiB |
| Physical incoming entries / complete graph objects | 600,000 / 600,000 |
| Aggregate inspected edges / physical object reads | 64,000,000 / 64,000,000 |
| Aggregate reconstructed bytes / semantic re-read bytes | 8 TiB / 8 TiB |
| Decoder work | 2,000,000,000 controlled decoder checkpoints across both passes |
| Inventory resolution | At most 4 scoped lanes under the one job permit |
| Retained branched ancestors | At most 96 MiB per lane, with all transient buffers separately admitted |
| Physical object / per-chain decode workspace / depth | 128 MiB / 256 MiB / 64 |
| Commit or tag headers | 64 KiB |

The 256 MiB receive decoder limit is not the blame source's cumulative
expanded-chain limit. The admitted pack decoder charges the instruction sum
and bounds its planned working buffer (two maximum intermediate bodies plus
the instruction sum). Intermediate outputs may reuse that buffer. The 8 TiB
inventory counter sums the **final** result of each physical entry, not every
intermediate reconstruction across entries. Controlled decoder checkpoints and
the operation deadline independently bound that repeated work. The default
operation deadline stays 120 seconds; a planned large transfer must explicitly
select an appropriate finite deadline.

The budgets describe charged live Rust backing, not RSS. In the 10 GiB RAM profile, at the final
chunked growth, up to 4 GiB old plus 4.5 GiB new pack backing can coexist; the
old buffer is gone before decode/index/graph storage is created. On a 16 GiB
host budget the other 6 GiB independently for allocator retention, transport,
shared caches, kernel, and colocated services. Keep shared caches small (for
example `GIT_RS_CACHE_BYTES=67108864`) and do not run other heavy jobs or a
second server on that host. Measure host/cgroup peak, not just the job budget.

Commands and pack header are checked before bulk allocation. Terminal HTTP
framing is required before starting CPU validation. The same compressed bytes
are used for validation and publication in either profile. The server
checks the collision-detecting SHA-1 checksum and object IDs, inflates all
physical entries with bounded maintained zlib/pack decoding, checks that each
OFS base is an earlier physical entry start, and computes a v2 index from the
exact entry bytes and offsets. For a delta, the framing cursor comes from exact
zlib consumption of its physical instructions, not a decoder outcome summarizing
the delta chain. The semantic pass visits every physical record, including
unreachable objects, checks every typed edge and root, and checks `.gitmodules`
in filename context. Ordinary blob bodies are not decoded a second time; each
distinct non-blob is inspected on its first typed visit. Inventory first frames
the original pack and proves each chain plan, then resolves the resulting
backward-OFS forest, largest independent roots first. A child borrows its
verified parent, including when their physical ordinals are far apart. A linear
edge hands off the body without keeping its ancestors; branch retention is
limited to 96 MiB per lane and otherwise rematerializes using two bodies. The
chain plan still bounds depth, instructions, largest intermediate body, and
workspace, including fallback. All lane stacks, codec workspaces, metadata,
and buffers share the same job budget and all lanes join before graph validation.
The public Gitoxide tree traversal was not used because its traversal does not
give the application this aggregate admission, full-chain policy and shared
checkpoint control; framing and reconstruction still use Gitoxide public
entry/zlib/delta APIs. The full ordered command projection is compared before
the final upload checks and one authoritative SQL commit. No scratch pack, native
server fallback, SQL import, or partial publication is used.

## Later ordinary pushes

A successful warning-free bootstrap can record a typed-closure marker in the
same PostgreSQL transaction as its ref batch and exact pack catalog row. On a
subsequent ordinary push, the held source must match that publication and
storage epoch. The range provider authenticates the exact index and complete
immutable pack before the graph walker can stop below an object in that pack.
The walker still verifies the boundary object's type and filename-dependent
rules. This proves closure only, not fast-forward ancestry or authorization.
All incoming physical entries, including duplicate or unreachable entries,
remain subject to the existing checks.

Other packs and older imports have no marker by default. They retain the
ordinary bounded walk; schema migration alone does not certify an existing pack.
Retirement removes the marker. A stale epoch or validator never proves closure.
Under an exclusive barrier, orphan cleanup and compaction carry forward only
the exact, still-live publication into the new epoch. Compaction retains that
immutable bootstrap pack and combines eligible groups; the replacement receives
no proof. Its journal covers the entire resulting catalog. Objects already
present in the retained pack are omitted from the replacement. If losing a
cheaper duplicate can raise a descendant's decode cost, compaction checks the
affected packs using only surviving bases. An over-budget chain blocks the swap.
Serving and compaction look up duplicates in the database's native hash order.
The bytewise sort for manifest comparison leaves that lookup order intact.
Keep the baseline guards unchanged even when published closure can reduce the
amount of work. This is source metadata, not a derived cache or a
dependency on a blame warmer.

An ordinary receive records each distinct new target whose reachable graph
passed validation without warnings. For example, a historical tag without
a tagger leaves a clean branch in the same push eligible. Warnings in shared
history apply to every root that reaches them. A `.gitmodules` parse warning
applies to the naming tree and its ancestors. The server keeps proven targets
of live refs plus the 4096 most recent targets (OID breaks ties), at most
14,096 distinct IDs.
Removing a ref leaves its proof eligible for eviction on the next ordinary
publication with new targets. Proofs bind to journal entries, validator version,
storage epoch and the exact ordered catalog manifest. The receive session reads
them with the refs and packs in one repeatable-read snapshot. An independent
append during upload cannot displace that snapshot's proofs. If the metadata
budget leaves too little room for some proofs, those targets use the bounded walk.

The receiver authenticates the pack containing the boundary object before
pruning descendants. Blobs, empty trees and trees containing only gitlinks have
no local descendants. The receiver checks the object and its context directly.
A proven leaf present in the held index is exempt from the graph count, while
reads and decoded bytes remain charged. A delete-only push acquires the same
initial snapshot, skips the graph proof checks and leaves the manifest unchanged.
Reuse relies on continued availability
of immutable objects in the rest of the catalog;
it does not re-read every ancestor pack or serve as a storage integrity scan.
Continue independent pack and index verification. The original fast-forward
walk, incoming entry validation, ACL and expected-ref checks still apply.
If the evidence is absent the bounded graph walk must complete. A tree with
many live objects or a long interval since a known tip can still hit that limit.

Layout evidence is separate: ordinary normalized packs contain full entries,
even when their commits depend on earlier packs. Maintenance can keep such a
pack unchanged while writing a disjoint replacement for a different group.
The SQL swap checks the exact input and output manifests and retains only
validated bootstrap, full-object or self-contained truncate layouts outside
the selected hashes.
Only object-preserving transitions can carry tip evidence forward. Truncation
removes the original journal entries and their tip evidence. Verified replacement
packs containing only full entries remain eligible for grouping. A replacement
with internal delta bases stays pinned independently of receive proofs.

### Re-importing older repositories

An older repository that exceeds the ordinary walk limit has no in-place
backfill. Do not insert a marker by hand, change the storage epoch to match an
old marker, or raise the ordinary limits to get one push through. The supported
building block is a verified import into a **new, empty** repository:

1. Before planning cutover, capture the current full ref map and permissions
   with writes stopped. Keep the original repository and its verified backup.
   Verify that the native source to be re-imported has every intended ref at
   that exact object ID and passes `git fsck --strict`. An older mirror is not
   sufficient if refs have advanced or changed.
2. Provision a separate empty target under the bounded bootstrap profile. Push
   the verified refs in one native Smart HTTP transaction, using explicit
   refspecs and `--atomic`. Verify the entire ref map and exact catalog/closure
   publication from fresh connections. Missing proof is not a successful
   migration for a repository that exceeds the baseline graph budget.
3. Return to the baseline profile and verify a real ordinary update on a
   separate rehearsal copy. Restore and verify the intended permissions on the
   target independently: Git transfers objects and refs, not ACLs or caches.
   Cutover and rollback must preserve any writes made after the snapshot and are
   separate operator actions. Do not change the serving target during rehearsal.

## Closed telemetry and source inventory

`/metrics` exposes `git_rs_receive_bootstrap_stage_total` with the fixed stages
`admission`, `source`, `body`, `inventory`, `graph`, `index`, `upload`, `publish`,
and `status`, and outcomes `completed`/`failed`. The matching `stage_active`
gauge shows work still in progress. Stage durations accumulate in
`git_rs_receive_bootstrap_stage_seconds_sum`. For multipart, `body` includes
pack staging, `inventory` and `graph` include range reads, and `upload` covers
the index and final readback. `publish/completed` means SQL
confirmed publication; `publish/failed` means it was not confirmed and does not
by itself distinguish rollback from an unknown result. `status/completed` means
status framing and flush succeeded, even if the protocol response was negative.
Git's empty HTTP probe can complete intake and status without publishing. The
`pack_bytes`, `objects`, `logical_bytes`, and `decoder_checkpoints` totals cover
requests that finished physical inventory. No identifiers, body material,
credentials, or formatted dependency errors are emitted by these metrics.
Physical inventory additionally exposes closed stages `inventory_checksum`,
`inventory_entries`, and `inventory_sort`. Numeric
`git_rs_receive_bootstrap_inventory_progress_total` counters report finalized
entry batches. Forest resolution reports approximately every 100 ms and at
join, including actual charged checkpoints on failure. Verified object counts
follow resolution, not physical ordinal; durable index offsets and the core
physical inventory remain in original pack order.
The inventory API also returns typed limit errors and counts reuse hits and
avoided ancestor bytes. Avoided bytes are derived from the proven chain
plans; compare actual decoder checkpoints with reuse off and on to measure
the work reduction. The inventory API also reports independent root count,
lane count, largest root by logical bytes, and peak retained branch bytes per
lane for synthetic measurement. One dominant root is not subdivided, so
intra-job parallelism is not proof of a fourfold speedup. Graph traversal and
framing remain serial. Measure representative root skew, actual checkpoints,
wall/CPU, and RSS before attempting another full push.

The application composition is in `src/receive/{profile,bootstrap}.rs`. The exact
inventory/index adapter is `crates/git-core/src/receive/packed.rs`; graph semantics
stay in `crates/git-core/src/receive/{walk,semantics}.rs`. The existing pinned
source inventory in `docs/gitoxide-source.json` already covers the admitted pack
decoder, pack memory seam, maintained index writer, and controlled zlib hook.

The receive integration fixture pauses before HTTP EOF, interrupts a partial
upload, changes authority during validation, and injects lost responses, short
reads and changed data after page eviction. It checks retained intents, exact
pack and index bytes, a native clone and an independent bundle restore.
The regular fixture also takes an ordinary branch past 100,000 objects,
checks failure with a mismatched catalog manifest, publishes 4096 unrelated
tag targets and verifies the next fast-forward while a second writer tags
the previous tip without adding a pack. The second writer also appends a
pack during a mixed branch and tag push. The fixture checks the resulting
proofs, another native push and a cold mirror clone.
The optional
`GIT_RS_TEST_LARGE_RECEIVE=1` lane of the existing receive integration fixture
generates a synthetic native repack above the baseline count cap, pushes it to
an empty repository, checks the exact published ref and pack object inventory,
and compares the uploaded v2 index to native `git index-pack --strict`. A
second repository crosses one million distinct objects through ordinary
pushes, then exercises full clone, strict fsck and bundle backup. For a
multigigabyte or private-history resource qualification,
use an actual push into an empty target, record the emitted body bytes, physical
count, successful complete ref batch and repository inventory, phase durations,
and host peak memory. A pack can still fail an object/chain/edge/decoder limit,
strict semantic validation, deadline, or a gateway/S3 bound even when its
compressed bytes and object count fit. A catalog ref or index hit alone is not
proof that a proposed history passed the same validation policy. Use an ordinary
native push (not a staged ref transition) when qualifying reuse.
Several TiB of logical output can still make the single worker and one-hour
absolute operation deadline the binding limit. For each logical TiB, hashing
once within an hour requires about 291 MiB/s of sustained throughput, before
delta reconstruction, graph validation, and transfer. Raising the logical byte
counter does not demonstrate that throughput.
