# Development contract

- Application code is safe Rust: `#![forbid(unsafe_code)]`. SQL uses Tokio,
  tokio-postgres and a bounded connection pool; never execute a SQL subprocess.
- Prefer established, maintained Rust crates for standard functionality over
  custom implementations. This is not a restriction to the Rust standard library.
- Prefer unmodified maintained upstream libraries. The owned, revision-pinned
  Gitoxide fork is the approved implementation of `NativeRootV1` blame. Keep
  changes there focused on blame parity, bounded computation and measured reuse;
  qualify each new pin against native Git. Other forked callers and dependency
  sources remain migration debt, including Gitoxide crates coupled to the current
  workspace pin outside the blame path.
- Missing library functionality first challenges our own requirement. Simplify
  unnecessary internal policy, choose another maintained implementation, or add a
  narrow application abstraction over public APIs. Do not copy library internals,
  vendor patches, hide forks behind packages/services, or recreate private APIs
  with application FFI. Upstream patch acceptance is not a migration prerequisite.
- Prefer complete-result caching and coarse job/resource boundaries over hooks
  into a dependency's allocator, diff interner or traversal frontier. An optional
  optimization may be unavailable without making the standard path invalid.
  Preserve observable product requirements, or document their explicit revision;
  never claim unchanged compatibility by weakening failing tests. See
  docs/dependency-sources.md for the selected forks and their qualification criteria.
- Existing tuning, checkpoint and allocation-hook descriptions below document
  the current implementation, not mandatory APIs of its fork-free replacement.
  Requalify the observable boundaries and update obsolete mechanism-specific rules
  when migrating each caller.
- The target server data plane uses maintained Rust libraries for protocols, packs,
  deltas, graph validation and blame. Native Git is an external compatibility client
  and test oracle, never a server implementation or fallback. Preserve the strict
  validation, byte-oriented protocol and ownership contracts in docs/rust-data-plane.md;
  a source implementation is not its successful runtime qualification.
- Never execute a shell with client input, check out client trees, or load client
  hooks/configuration. Open application-owned repositories with isolated library options.
- PostgreSQL owns refs and the pack catalog; immutable S3 objects own pack/idx bytes.
- A successful push requires uploads followed by one confirmed SQL transaction.
  Seal and compare the complete immutable command batch before SQL/status. Never fall through.
- All pushes are all-or-nothing, including pushes without `--atomic`.
- Local caches are RAM-only by default. Optional derived artifacts use an independently
  migrated PostgreSQL schema/pool and explicitly separate cache S3 credentials/namespace.
  They never authorize source access or participate in authoritative publication.
  Cache claims do not replace source holds. Serving uses bounded immutable ranges/RAM,
  without a request bare repository or pack-file scratch bridge.
- Serving never deletes objects. Explicit owner-only history truncation requires a verified
  native bundle backup, reader/writer fencing and durable retirement before object cleanup.
- Test native Git behavior, concurrent publications, dependency failures and cold restarts.
- Blame path/ancestry/metadata, attribution and complete porcelain use the pinned Rust core;
  never reintroduce a native fallback. GIT_RS_BLAME_WORKER and GIT_RS_PACK_THREADS are obsolete
  and rejected. Receive/upload/history/backup share bounded Rust source and CPU ownership.
- BlameOptions::default selects the performance-qualified NativeRootV1 profile with all five
  BlameTuning switches on. Keep the vendor tuning default all-off and the explicit conservative
  core profile available. Production exposes no tuning/producer override; test-fixture selectors
  are not a serving API. Profile changes require fresh native, resource and performance qualification.
- Shared blame bodies, signed replacement seeds and WorkSet objects/mappings are optional derivations.
  Preserve request-local source authority and generation/epoch fences. Immutable complete-body
  and replacement-seed keys omit ref generation; WorkSet keys and source identity still bind it.
  Preserve complete line partitions and all other producer/key scope. Persist completed units
  only, never vendor interner IDs or a suspended traversal frontier.
  Keep SQL/network I/O out of memory callbacks. Do not weaken protected signing-file checks.
- Signing mode must authenticate complete bodies as well as checkpoints. Bind the full expected
  artifact scope and ordered chunk descriptor; repaired ordinary digests cannot authorize a body.
  Never sign cache-loaded results or fall back to unsigned bodies when a signing key is configured.
- Commit/tag headers are bounded at 64 KiB, including continuation lines and separator; their
  complete physical payloads, including messages, are separately bounded at 128 MiB. Preserve
  tighter session limits, shared capacity admission and controlled parsing/encoding.
- Actual jobs retain finite lifetime, source holds and admission through cleanup; each waiter
  owns its cancellation/deadline. Post-confirmed opt-in warming uses the same CPU pool and work
  admission, fresh authorized source and its own finite deadline; it cannot fail a confirmed push.
- Physical cache compression preserves logical keys, digests, signed descriptors and byte quotas.
  Select raw-v1/zstd-v1 from explicit metadata, never payload magic. Bound stored/decoded bytes
  independently, admit native workspace before creation, and retain owners through codec cleanup.
  Old raw readers must reject compressed rows before acquiring read holds.
- Install cache layout 4 directly; upgrades from layouts 1–3 are atomic and preserve raw data.
  Old migrators reject v4; rollback
  requires caching disabled or a separate compatible cache schema/database and fresh owned prefix.
  Never infer old-writer quiescence from schema rejection or reuse retired payload identities.
- Keep the retained-child helper and retirement's expanded predicates semantically aligned.
  Preserve DB-clock evaluation, live readers/build pins and namespace isolation when changing
  access paths. Transactional index migration can block writers and must roll back safely.
- Ordinary workspace tests skip ignored contracts. Split blame CI wires the explicit compiled
  contracts, artifact/migration harness and focused serving/runtime gates. Runtime verification
  consumes prebuilt actual-image inputs and real owned Kubernetes/PG/S3 fixtures. Preserve exact
  revision-bound evidence and finite budgets; workflow wiring is not an executed verdict.
  Report native parity, measured performance and production HA separately.
- Public artifacts use synthetic data, reserved example domains and public sources only.
- Keep unverified operational claims explicit. A local development test is not an HA proof.
