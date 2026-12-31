use crate::protocol::{Oid, Update, hex, unhex};
use crate::{
    Result, auth, database, invalid,
    metrics::{self, Dependency, Metric, Stage},
    process, scratch,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::time::{Duration, Instant};

#[path = "metadata_warm.rs"]
pub(crate) mod warm;

// Bump when the semantics of bootstrap or ordinary receive closure change.
const RECEIVE_CLOSURE_VALIDATOR: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pack {
    pub hash: String,
    pub pack_key: String,
    pub idx_key: String,
    pub pack_digest: String,
    pub idx_digest: String,
    pub pack_size: u64,
    pub idx_size: u64,
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub id: String,
    pub generation: u64,
    pub storage_epoch: u64,
    pub default_ref: Vec<u8>,
    pub refs: BTreeMap<Vec<u8>, Oid>,
    pub packs: Vec<Pack>,
}

// No SQL value is interpolated as SQL syntax. Even non-UTF-8 ref names are
// encoded as bytea literals. tokio-postgres owns protocol and authentication;
// native-tls verifies the server chain and hostname.
pub fn bytes(value: &[u8]) -> String {
    format!("decode('{}','hex')", hex(value))
}
pub fn text(value: &str) -> String {
    format!("convert_from({},'UTF8')", bytes(value.as_bytes()))
}

pub fn sql(query: &str) -> Result<String> {
    sql_before(query, None)
}

pub(crate) fn sql_before(query: &str, deadline: Option<Instant>) -> Result<String> {
    metrics::measure(Metric::Dependency(Dependency::Sql), || {
        let mut output = String::new();
        database::session_rows(&[(query, None)], deadline, |row| {
            if output.len().saturating_add(row.len()).saturating_add(1) > 16 * 1024 * 1024 {
                return Err(invalid("SQL output limit exceeded"));
            }
            output.push_str(row);
            output.push('\n');
            Ok(())
        })?;
        Ok(output)
    })
}

// Keep one connection/transaction for snapshot consistency, but decode each row
// as it arrives. Hex-encoded legal refs alone can exceed sql()'s 16 MiB capture
// limit; pack catalogs also grow independently of the number of refs. The only
// retained allocation is the decoded Snapshot, not a second full wire image.
fn snapshot_rows(
    queries: &[(&str, Option<Stage>)],
    row: impl FnMut(&str) -> Result<()>,
) -> Result<()> {
    metrics::measure(Metric::Dependency(Dependency::Sql), || {
        database::session_rows(queries, None, row)
    })
}

fn lease_seconds(remaining: Duration) -> Result<u64> {
    if remaining > Duration::from_secs(process::MAX_OPERATION_SECONDS) {
        return Err(invalid("operation exceeds repository lease budget"));
    }
    // Round up the remaining request budget and retain the existing 30-second
    // stop/cleanup margin, including after connection loss.
    Ok(remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0) + 30)
}

/// A committed lease covers the remaining bounded operation and cleanup margin.
/// A crash delays maintenance until expiry rather than releasing a live reader.
pub struct Barrier {
    pub(crate) id: String,
    repo: String,
    scoped_warm: bool,
}

impl Barrier {
    pub fn acquire(id: &str, exclusive: bool) -> Result<Self> {
        let started = Instant::now();
        let remaining = process::remaining()?;
        let lifetime = lease_seconds(remaining)?;
        let lease = scratch::identifier()?;
        let deadline = started + remaining.min(Duration::from_secs(5));
        let query = format!(
            "BEGIN; DO $body$ BEGIN PERFORM 1 FROM repositories WHERE id={}::uuid FOR UPDATE; IF NOT FOUND THEN RAISE EXCEPTION 'repository unavailable'; END IF; DELETE FROM repository_leases WHERE repo_id={}::uuid AND expires_at <= clock_timestamp(); END $body$; INSERT INTO repository_leases SELECT {}::uuid,{}::uuid,{},clock_timestamp()+interval '{lifetime} seconds' WHERE NOT EXISTS(SELECT 1 FROM repository_leases WHERE repo_id={}::uuid AND (exclusive OR {})) RETURNING 1; COMMIT;",
            text(id),
            text(id),
            text(&lease),
            text(id),
            exclusive,
            text(id),
            exclusive
        );
        while Instant::now() < deadline {
            // Own a streamed RETURNING row through COMMIT and pool reset.
            // A late or failed acknowledgment must still run bounded cleanup.
            let mut acquired = None;
            let result = metrics::measure(Metric::Dependency(Dependency::Sql), || {
                database::session_rows(&[(&query, None)], Some(deadline), |row| {
                    if row != "1" || acquired.is_some() {
                        return Err(invalid("invalid repository lease receipt"));
                    }
                    acquired = Some(Self {
                        id: lease.clone(),
                        repo: id.into(),
                        scoped_warm: false,
                    });
                    Ok(())
                })
            });
            if Instant::now() >= deadline {
                break;
            }
            result?;
            process::check_operation()?;
            if let Some(barrier) = acquired {
                return Ok(barrier);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            std::thread::sleep(left.min(Duration::from_millis(100)));
        }
        Err(invalid(
            "repository busy; retry after active requests or crashed leases expire",
        ))
    }

    /// Only for a combined lease + source authority query. Scoped warm holds
    /// must always go through their role-bound metadata functions instead.
    pub(crate) fn ordinary_id(&self, repo: &str) -> Result<&str> {
        if self.scoped_warm || repo != self.repo {
            return Err(invalid("repository lease scope mismatch"));
        }
        Ok(&self.id)
    }

    pub fn check(&self) -> Result<()> {
        if self.scoped_warm {
            return Err(invalid("warm hold requires scoped source check"));
        }
        if sql(&format!("SELECT 1 FROM repository_leases WHERE id={}::uuid AND repo_id={}::uuid AND expires_at > clock_timestamp();",text(&self.id),text(&self.repo)))?.trim() != "1" {
            return Err(invalid("repository lease expired"));
        }
        Ok(())
    }
}

impl Drop for Barrier {
    fn drop(&mut self) {
        if self.id.is_empty() {
            return;
        }
        // Releasing a hold must still work after request cancellation. This is a
        // separate, bounded metadata-only cleanup; failure leaves a safe expiry.
        let released = process::Operation::new(5).enter(|| {
            metrics::measure(Metric::Stage(Stage::LeaseRelease), || {
                if self.scoped_warm {
                    return warm::release(&self.id);
                }
                sql(&format!(
                    "DELETE FROM repository_leases WHERE id={}::uuid AND repo_id={}::uuid;",
                    text(&self.id),
                    text(&self.repo)
                ))
            })
        });
        if released.is_err() {
            metrics::service_event(metrics::ServiceEvent::LeaseReleaseFailed);
        }
    }
}

pub fn migrate() -> Result<()> {
    sql(&format!(
        "BEGIN; SELECT pg_advisory_xact_lock(hashtextextended('git-rs-schema',0)); {} {} {} {} {} {} COMMIT;",
        include_str!("../migrations/001.sql"),
        include_str!("../migrations/002_maintenance.sql"),
        include_str!("../migrations/003_access.sql"),
        include_str!("../migrations/current_functions.sql"),
        include_str!("../migrations/warm_reads.sql"),
        include_str!("../migrations/receive_closure.sql")
    ))?;
    Ok(())
}

/// First installation. An existing older schema needs an explicit upgrade;
/// normal startup and repository scans never perform DDL.
pub fn initialize_repository_warmer(role: Option<&str>, slug: &str, principal: &str) -> Result<()> {
    if let Some(role) = role
        && (role.is_empty()
            || role.len() > 63
            || !role
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'))
    {
        return Err(invalid("invalid repository warm role"));
    }
    if slug != "*" {
        auth::repository(slug)?;
    }
    auth::principal(principal)?;
    if sql("SELECT to_regnamespace('git_rs') IS NULL;")?.trim() == "t" {
        migrate()?;
    }
    require_repository_warmer()?;
    // Sharing the application login is explicit and needs no grants. Discovery
    // still requires repository access for the configured Git principal.
    let Some(role) = role else {
        sql(&format!(
            "INSERT INTO git_rs.warm_repositories(worker,slug,principal) VALUES(session_user,{},{})
             ON CONFLICT(worker) DO UPDATE SET slug=EXCLUDED.slug,principal=EXCLUDED.principal;",
            text(slug),
            text(principal)
        ))?;
        return Ok(());
    };
    let worker = text(role);
    sql(&format!("BEGIN;
        DO $guard$ BEGIN
          IF NOT EXISTS (SELECT FROM pg_roles r WHERE rolname={worker} AND rolcanlogin AND NOT rolsuper
            AND NOT rolinherit AND NOT rolcreaterole AND NOT rolcreatedb AND NOT rolreplication
            AND NOT rolbypassrls AND rolname<>current_user
            AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member=r.oid))
          THEN RAISE EXCEPTION 'expected dedicated non-inheriting warm login'; END IF;
          EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I',current_database(),{worker});
        END $guard$;
        INSERT INTO git_rs.warm_repositories(worker,slug,principal) VALUES({worker},{},{})
        ON CONFLICT(worker) DO UPDATE SET slug=EXCLUDED.slug,principal=EXCLUDED.principal;
        GRANT USAGE ON SCHEMA git_rs TO \"{role}\";
        GRANT EXECUTE ON FUNCTION git_rs.warm_heads(),git_rs.warm_acquire_head(uuid,text,bigint,bytea,bytea,bytea,uuid,integer),
          git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer),
          git_rs.warm_repository_page(uuid),git_rs.warm_heads_for(uuid),
          git_rs.warm_claim(uuid),git_rs.warm_renew(uuid,uuid),git_rs.warm_finish(uuid,uuid,integer),git_rs.warm_pending(),
          git_rs.warm_identity(uuid),git_rs.warm_snapshot(uuid),git_rs.warm_release(uuid),
          git_rs.warm_check(uuid,uuid,bigint,bigint,bytea) TO \"{role}\"; COMMIT;", text(slug), text(principal)))?;
    Ok(())
}

// Layout 3 predates receive proofs and partial compaction. Check the singleton
// and exact catalog names/signatures, never scan repository data or execute a
// mutating function to determine readiness. Warming and derived storage are
// independent of the ability to serve and maintain the source.
pub const SOURCE_READY_SQL: &str = "
    SELECT NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean
       AND (SELECT count(*)=1 AND min(version)=3 FROM git_rs.schema_version)
       AND EXISTS (
           SELECT FROM pg_catalog.pg_constraint
           WHERE conrelid=to_regclass('git_rs.receive_closed_packs')
             AND conname='receive_closed_entries_bound' AND contype='c' AND convalidated
       )
       AND NOT EXISTS (
           SELECT FROM unnest(ARRAY[
               'repositories','repository_leases','permissions','refs','packs',
               'operations','ref_updates','staged_objects','retired_objects',
               'maintenance_leadership','maintenance_jobs','maintenance_job_results',
               'maintenance_operations','maintenance_scanner','maintenance_upload_scans',
               'receive_closed_packs','receive_closed_catalog','receive_tip_catalog','receive_tips',
               'full_object_packs','full_object_catalog',
               'self_contained_delta_packs','self_contained_delta_catalog'
           ]) AS required(name) WHERE to_regclass('git_rs.' || name) IS NULL
       )
       AND NOT EXISTS (
           SELECT FROM unnest(ARRAY[
               'ref_write_levels(uuid,text,bytea[])',
               'publish(uuid,uuid,text,bytea,bigint,uuid,bytea[],bytea[],bytea[],boolean[])',
               'receive_prepare_tips(uuid,bigint)',
               'receive_record_tips(uuid,uuid,bigint,integer,boolean[])',
               'receive_carry_tips(uuid,bigint,bytea,bytea)',
               'record_full_pack(uuid,uuid,text)',
               'maintenance_manifest_entry(text,text,text,text,text,bigint,bigint)',
               'maintenance_catalog_manifest(uuid)',
               'maintenance_swap_group(text,uuid,bigint,uuid,uuid,bigint,uuid,bigint,bigint,bytea,bytea,text,text,text,text,text,bigint,bigint,text[],boolean)',
               'maintenance_inspect(text,uuid,bigint,uuid,uuid,bigint,uuid,bigint,bigint,bytea,integer)',
               'maintenance_confirm(uuid,uuid,bigint,bigint,bigint,bigint,bytea,bytea)',
               'maintenance_enqueue(uuid,text,text,bytea,integer,integer)',
               'maintenance_scan(text,uuid,bigint,integer,integer,integer)',
               'maintenance_acquire(text,uuid,integer)',
               'maintenance_renew(text,uuid,bigint,integer)',
               'maintenance_release(text,uuid,bigint)',
               'maintenance_assert_leader(text,uuid,bigint)',
               'maintenance_claim(text,uuid,bigint,uuid,integer)',
               'maintenance_assert_job(text,uuid,bigint,uuid,uuid,bigint)',
               'maintenance_heartbeat(text,uuid,bigint,uuid,uuid,bigint,integer)',
               'maintenance_finish(text,uuid,bigint,uuid,uuid,bigint,text,text,text,integer)',
               'maintenance_confirm_finish(uuid,uuid,bigint,bigint,text,text,text)',
               'maintenance_leadership_identity()','maintenance_protect_key()',
               'maintenance_retirement()','maintenance_compact_enqueue()','maintenance_journal_identity()'
           ]) AS required(signature) WHERE to_regprocedure('git_rs.' || signature) IS NULL
       )";

pub fn source_initialized() -> Result<bool> {
    Ok(sql(SOURCE_READY_SQL)?.trim() == "t")
}

pub fn require_repository_warmer() -> Result<()> {
    const DISCOVERY_SQL: &str = "
        SELECT to_regclass('git_rs.warm_repositories') IS NOT NULL
           AND to_regclass('git_rs.warm_progress') IS NOT NULL
           AND to_regprocedure('git_rs.warm_repository_page(uuid)') IS NOT NULL
           AND to_regprocedure('git_rs.warm_heads_for(uuid)') IS NOT NULL
           AND to_regprocedure('git_rs.warm_claim(uuid)') IS NOT NULL
           AND to_regprocedure('git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer)') IS NOT NULL";
    if !source_initialized()? || sql(DISCOVERY_SQL)?.trim() != "t" {
        return Err(invalid(
            "run git-rs migrate on the writable primary before configuring repository discovery",
        ));
    }
    Ok(())
}

pub fn create(slug: &str, owner: &str) -> Result<()> {
    auth::repository(slug)?;
    auth::principal(owner)?;
    let id = text(&scratch::identifier()?);
    let slug = text(slug);
    let owner = text(owner);
    sql(&format!(
        "BEGIN; SET LOCAL synchronous_commit=on;
         UPDATE acl_state SET revision=revision+1;
         INSERT INTO acl_subjects(id,kind) VALUES({owner},'legacy') ON CONFLICT DO NOTHING;
         INSERT INTO repositories(id,slug) VALUES({id}::uuid,{slug});
         INSERT INTO acl_grants(repo_id,principal,role) VALUES({id}::uuid,
           (SELECT id FROM acl_subjects WHERE id={owner} AND enabled),'owner'); COMMIT;"
    ))?;
    Ok(())
}

pub fn grant(slug: &str, actor: &str, subject: &str, role: &str, prefix: &[u8]) -> Result<()> {
    crate::access::replace(slug, actor, subject, role, prefix)
}

pub fn snapshot(slug: &str, principal: &str, write: bool) -> Result<Snapshot> {
    auth::repository(slug)?;
    auth::principal(principal)?;
    read_snapshot(
        &[(
            &snapshot_query(slug, principal, write, None, false),
            Some(Stage::CatalogRead),
        )],
        None,
        &mut None,
        None,
    )?
    .ok_or_else(|| invalid("repository unavailable"))
}

fn snapshot_query(
    slug: &str,
    principal: &str,
    write: bool,
    lease: Option<&str>,
    receive: bool,
) -> String {
    let guard = lease.map(|id| format!(" AND EXISTS(SELECT 1 FROM repository_leases WHERE id={}::uuid AND repo_id=r.id AND NOT exclusive AND expires_at > clock_timestamp())", text(id))).unwrap_or_default();
    let authorized = authorized_repository(slug, principal, write);
    let repo = format!("(SELECT id FROM repositories r WHERE {authorized}{guard})");
    let mut contents = snapshot_contents(&repo);
    if receive {
        // A concurrent append can legitimately advance both generation and
        // manifest while the client is still sending its pack. Capture the
        // proof rows with their exact source, before releasing the snapshot.
        contents.push_str(&format!(
            "SELECT 'tip',encode(c.manifest,'hex'),encode(t.oid,'hex') FROM receive_tips t \
             JOIN repositories r ON r.id=t.repo_id AND t.generation<=r.generation \
             JOIN receive_tip_catalog c ON c.repo_id=t.repo_id AND c.storage_epoch=r.storage_epoch \
             JOIN operations o ON o.id=t.operation_id AND o.repo_id=t.repo_id AND o.generation=t.generation \
             JOIN ref_updates u ON u.operation_id=o.id AND u.ordinal=t.ordinal AND u.new_oid=t.oid \
             WHERE t.repo_id={repo} AND t.validator={RECEIVE_CLOSURE_VALIDATOR} \
             ORDER BY t.generation DESC,t.oid LIMIT {};",
            git_rs_core::MAX_REFS + 4096
        ));
    }
    format!(
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT 'repo',r.id,r.generation,encode(r.default_ref,'hex'),r.storage_epoch FROM repositories r WHERE {authorized}{guard}; {contents} COMMIT;"
    )
}

// Lookup takes the first physical copy of an object. Preserve the database's
// original order for serving and use that same order to plan replacements.
fn snapshot_contents(repo: &str) -> String {
    format!(
        "SELECT 'ref',encode(name,'hex'),encode(oid,'hex') FROM refs WHERE repo_id={repo} ORDER BY name; SELECT 'pack',native_hash,pack_key,idx_key,pack_digest,idx_digest,pack_size,idx_size FROM packs WHERE repo_id={repo} ORDER BY native_hash;"
    )
}

fn authorized_repository(slug: &str, principal: &str, write: bool) -> String {
    let role = if write { "AND p.role <> 'reader'" } else { "" };
    format!(
        "r.slug={} AND EXISTS (SELECT FROM permissions p WHERE p.repo_id=r.id AND p.principal={} {role})",
        text(slug),
        text(principal)
    )
}

fn read_snapshot(
    queries: &[(&str, Option<Stage>)],
    lease_id: Option<&str>,
    lease: &mut Option<Barrier>,
    mut tips: Option<&mut BTreeSet<Oid>>,
) -> Result<Option<Snapshot>> {
    // Charge encoded row bytes plus conservative per-entry allocation overhead
    // (owned strings, Vec growth, BTree nodes). Reserve fixed header/root space.
    // This is a snapshot allocation budget, not a bound on the whole process RSS.
    const MAX_METADATA: usize = 128 * 1024 * 1024;
    let limit = match std::env::var("GIT_RS_METADATA_BYTES") {
        Ok(value) => value.parse::<usize>()?,
        Err(std::env::VarError::NotPresent) => MAX_METADATA,
        Err(error) => return Err(error.into()),
    };
    if !(4096..=MAX_METADATA).contains(&limit) {
        return Err(invalid(
            "metadata snapshot budget must be 4096..134217728 bytes",
        ));
    }
    let mut allocated = 4096usize;
    let mut snapshot = None;
    let mut manifest = None;
    snapshot_rows(queries, |line| {
        if let Some(repo) = line.strip_prefix("lease\t") {
            let id = lease_id.ok_or_else(|| invalid("unexpected repository lease"))?;
            if lease.is_some() || snapshot.is_some() || repo.contains('\t') {
                return Err(invalid("invalid repository lease framing"));
            }
            *lease = Some(Barrier {
                id: id.into(),
                repo: repo.into(),
                scoped_warm: false,
            });
            return Ok(());
        }
        if lease_id.is_some() && lease.is_none() {
            return Err(invalid("snapshot requires a repository lease"));
        }
        if line.starts_with("ref\t") || line.starts_with("pack\t") {
            allocated = allocated.saturating_add(line.len()).saturating_add(512);
            if allocated > limit {
                return Err(invalid("metadata snapshot budget exceeded"));
            }
        }
        let fields: Vec<_> = line.split('\t').collect();
        let Some(snapshot) = snapshot.as_mut() else {
            if let ["repo", id, generation, default_ref, storage_epoch] = fields.as_slice() {
                snapshot = Some(Snapshot {
                    id: (*id).into(),
                    generation: generation.parse()?,
                    default_ref: unhex(default_ref.as_bytes())?,
                    storage_epoch: storage_epoch.parse()?,
                    refs: BTreeMap::new(),
                    packs: Vec::new(),
                });
                return Ok(());
            }
            return Err(invalid("repository unavailable"));
        };
        match fields.as_slice() {
            ["tip", digest, oid] => {
                let tips = tips
                    .as_deref_mut()
                    .ok_or_else(|| invalid("unexpected receive tip"))?;
                // Optional evidence comes last. An unusually small metadata
                // allowance can force a bounded walk, never an unchecked hit.
                let next = allocated.saturating_add(line.len() + 128);
                if next <= limit && !snapshot.packs.is_empty() {
                    if manifest.is_none() {
                        manifest = Some(catalog_manifest(&snapshot.packs)?);
                    }
                    if manifest.as_deref() == Some(*digest) {
                        allocated = next;
                        tips.insert(Oid::parse(oid.as_bytes())?);
                    }
                }
            }
            ["ref", name, oid] => {
                snapshot
                    .refs
                    .insert(unhex(name.as_bytes())?, Oid::parse(oid.as_bytes())?);
            }
            [
                "pack",
                hash,
                pack_key,
                idx_key,
                pack_digest,
                idx_digest,
                pack_size,
                idx_size,
            ] => snapshot.packs.push(Pack {
                hash: (*hash).into(),
                pack_key: (*pack_key).into(),
                idx_key: (*idx_key).into(),
                pack_digest: (*pack_digest).into(),
                idx_digest: (*idx_digest).into(),
                pack_size: pack_size.parse()?,
                idx_size: idx_size.parse()?,
            }),
            _ => return Err(invalid("invalid metadata snapshot")),
        }
        Ok(())
    })?;
    Ok(snapshot)
}

/// Commit an authorized hold before reading one consistent catalog. Reuse one
/// native client connection without retaining the repository row lock during a
/// large snapshot. A streamed hold is cleaned up if the later read/COMMIT fails.
pub fn leased_snapshot(slug: &str, principal: &str, write: bool) -> Result<(Snapshot, Barrier)> {
    auth::principal(principal)?;
    acquire_lease(slug, principal, write, None)
}

pub(crate) fn receive_snapshot(
    slug: &str,
    principal: &str,
) -> Result<(Snapshot, Barrier, BTreeSet<Oid>)> {
    auth::principal(principal)?;
    let mut tips = BTreeSet::new();
    let (snapshot, lease) = acquire_lease(slug, principal, true, Some(&mut tips))?;
    Ok((snapshot, lease, tips))
}

pub(crate) fn anonymous_allowed(slug: &str) -> Result<bool> {
    let filter = authorized_repository(auth::repository(slug)?, crate::access::ANONYMOUS, false);
    let allowed = sql(&format!(
        "SELECT 1 FROM repositories r WHERE {filter} AND (SELECT version FROM schema_version)=3;"
    ))?;
    Ok(allowed.trim() == "1")
}

pub(crate) fn anonymous_snapshot(slug: &str) -> Result<(Snapshot, Barrier)> {
    acquire_lease(slug, crate::access::ANONYMOUS, false, None)
}

fn acquire_lease(
    slug: &str,
    principal: &str,
    write: bool,
    mut tips: Option<&mut BTreeSet<Oid>>,
) -> Result<(Snapshot, Barrier)> {
    auth::repository(slug)?;
    let remaining = process::remaining()?;
    let lifetime = lease_seconds(remaining)?;
    let deadline = Instant::now() + remaining.min(Duration::from_secs(5));
    let id = scratch::identifier()?;
    let authorized = authorized_repository(slug, principal, write);
    // Direct clients can bypass /readyz. Check the same source contract in
    // the lease transaction, after authentication and without another round trip.
    let query = format!(
        "BEGIN; DO $body$ DECLARE repo uuid; BEGIN SELECT r.id INTO STRICT repo FROM repositories r WHERE {authorized} AND ({SOURCE_READY_SQL}) FOR UPDATE; DELETE FROM repository_leases WHERE repo_id=repo AND expires_at <= clock_timestamp(); END $body$; INSERT INTO repository_leases SELECT {}::uuid,r.id,false,clock_timestamp()+interval '{lifetime} seconds' FROM repositories r WHERE r.slug={} AND NOT EXISTS(SELECT 1 FROM repository_leases WHERE repo_id=r.id AND exclusive); SELECT 'lease',repo_id FROM repository_leases WHERE id={}::uuid; COMMIT;",
        text(&id),
        text(slug),
        text(&id)
    );
    // A separate protocol message confirms/flushes the lease before a later
    // catalog read can block. Both messages use the same checked-out connection.
    let catalog = snapshot_query(slug, principal, write, Some(&id), tips.is_some());
    loop {
        let mut lease = None;
        let snapshot = read_snapshot(
            &[
                (&query, Some(Stage::LeaseCommit)),
                (&catalog, Some(Stage::CatalogRead)),
            ],
            Some(&id),
            &mut lease,
            tips.as_deref_mut(),
        )?;
        if let Some(lease) = lease {
            let snapshot = snapshot.ok_or_else(|| invalid("repository unavailable"))?;
            if snapshot.id != lease.repo {
                return Err(invalid("repository lease mismatch"));
            }
            return Ok((snapshot, lease));
        }
        if Instant::now() >= deadline {
            return Err(invalid(
                "repository busy; retry after active requests or crashed leases expire",
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A maintenance caller already owns the fenced job and this committed source
/// hold. Do not manufacture an ACL principal or a new, unfenced serving route.
pub fn held_snapshot(repo_id: &str, lease: &Barrier) -> Result<Snapshot> {
    let repo = format!(
        "(SELECT r.id FROM repositories r WHERE r.id={}::uuid AND EXISTS(SELECT 1 FROM repository_leases l WHERE l.id={}::uuid AND l.repo_id=r.id AND NOT l.exclusive AND l.expires_at>clock_timestamp()))",
        text(repo_id),
        text(lease.ordinary_id(repo_id)?)
    );
    let query = format!(
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT 'repo',r.id,r.generation,encode(r.default_ref,'hex'),r.storage_epoch FROM repositories r WHERE r.id={repo}; {} COMMIT;",
        snapshot_contents(&repo)
    );
    read_snapshot(&[(&query, Some(Stage::CatalogRead))], None, &mut None, None)?
        .ok_or_else(|| invalid("held maintenance source unavailable"))
}

#[allow(clippy::too_many_arguments)]
pub fn publish(
    snapshot: &Snapshot,
    lease: &Barrier,
    operation: &str,
    principal: &str,
    commands: &[Update],
    fast_forward: &[bool],
    packs: &[Pack],
) -> Result<u64> {
    publish_receive(
        snapshot,
        lease,
        operation,
        principal,
        commands,
        fast_forward,
        packs,
        &ReceiveEvidence::None,
    )
}

/// Only the receive validator supplies evidence. An ordinary pack contains
/// full entries, but its typed closure can span multiple immutable packs.
pub(crate) enum ReceiveEvidence {
    None,
    Normalized {
        targets: Box<git_rs_core::receive::TargetProofs>,
    },
    Bootstrap {
        entries: usize,
    },
}

pub(crate) fn set_catalog_limit(transaction: &mut String) -> Result<()> {
    // The trigger counts actual inserts under the repository lock. Scope the
    // operator's bound to this transaction, never to a pooled connection.
    write!(
        transaction,
        "SET LOCAL git_rs.catalog_index_bytes = '{}'; ",
        crate::capacity_limits::get().index_bytes
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn publish_receive(
    snapshot: &Snapshot,
    lease: &Barrier,
    operation: &str,
    principal: &str,
    commands: &[Update],
    fast_forward: &[bool],
    packs: &[Pack],
    evidence: &ReceiveEvidence,
) -> Result<u64> {
    if matches!(evidence, ReceiveEvidence::Bootstrap { .. }) && packs.len() != 1 {
        return Err(invalid(
            "receive closure requires exactly one validated pack",
        ));
    }
    let mut manifest = Vec::with_capacity(commands.iter().map(|c| c.name.len() + 83).sum());
    for command in commands {
        manifest.extend_from_slice(&command.line());
        manifest.push(b'\n');
    }
    // Build one query buffer, without retaining a second complete publish call
    // or independently encoded/joined arrays of long ref names. The immutable
    // call range below is also the exact retry witness after an unknown COMMIT.
    let mut transaction = String::with_capacity(manifest.len() * 4 + 4096);
    transaction.push_str("BEGIN; SET LOCAL synchronous_commit=on; ");
    set_catalog_limit(&mut transaction)?;
    let call_start = transaction.len();
    write!(
        transaction,
        "SELECT publish({}::uuid,{}::uuid,{},",
        text(&snapshot.id),
        text(operation),
        text(principal)
    )?;
    append_bytes(&mut transaction, &manifest)?;
    write!(
        transaction,
        ",{},{}::uuid,",
        snapshot.storage_epoch,
        text(&lease.id)
    )?;
    append_bytea_array(&mut transaction, commands.iter().map(|c| c.name.as_slice()))?;
    transaction.push(',');
    append_bytea_array(
        &mut transaction,
        commands.iter().map(|c| c.old.0.as_slice()),
    )?;
    transaction.push(',');
    append_bytea_array(
        &mut transaction,
        commands.iter().map(|c| c.new.0.as_slice()),
    )?;
    transaction.push(',');
    append_bool_array(&mut transaction, fast_forward);
    transaction.push_str(");");
    let call_end = transaction.len();
    if matches!(evidence, ReceiveEvidence::Normalized { .. }) {
        write!(
            transaction,
            "SELECT receive_prepare_tips({}::uuid,{});",
            text(&snapshot.id),
            snapshot.storage_epoch
        )?;
    }
    for pack in packs {
        transaction.push_str(&format!(
            "INSERT INTO packs(repo_id,operation_id,native_hash,pack_key,idx_key,pack_digest,idx_digest,pack_size,idx_size,generation) VALUES({}::uuid,{}::uuid,{},{},{},{},{},{},{},(SELECT generation FROM repositories WHERE id={}::uuid)) ON CONFLICT(repo_id,native_hash) DO NOTHING;",
             text(&snapshot.id), text(operation), text(&pack.hash), text(&pack.pack_key), text(&pack.idx_key), text(&pack.pack_digest), text(&pack.idx_digest), pack.pack_size, pack.idx_size, text(&snapshot.id)));
        if matches!(evidence, ReceiveEvidence::Normalized { .. }) {
            write!(
                transaction,
                "SELECT record_full_pack({}::uuid,{}::uuid,{});",
                text(&snapshot.id),
                text(operation),
                text(&pack.pack_key)
            )?;
        }
        if let ReceiveEvidence::Bootstrap { entries } = evidence {
            // Never certify a different catalog row that won a native-hash
            // conflict, even if this request fully validated its own input.
            write!(
                transaction,
                "INSERT INTO receive_closed_packs \
                 SELECT p.pack_key,p.operation_id,{},{RECEIVE_CLOSURE_VALIDATOR},{entries},\
                        p.native_hash,p.idx_key,p.pack_digest,p.idx_digest,p.pack_size,p.idx_size \
                 FROM packs p JOIN operations o ON o.id=p.operation_id AND o.repo_id=p.repo_id \
                     AND o.generation=p.generation \
                 WHERE p.repo_id={}::uuid AND p.operation_id={}::uuid AND p.pack_key={} \
                   AND (p.native_hash,p.idx_key,p.pack_digest,p.idx_digest,p.pack_size,p.idx_size) \
                     = ({},{},{},{},{},{});",
                snapshot.storage_epoch,
                text(&snapshot.id),
                text(operation),
                text(&pack.pack_key),
                text(&pack.hash),
                text(&pack.idx_key),
                text(&pack.pack_digest),
                text(&pack.idx_digest),
                pack.pack_size,
                pack.idx_size,
            )?;
        }
    }
    if let ReceiveEvidence::Normalized { targets } = evidence {
        if targets.warning_free().len() != commands.len() {
            return Err(invalid("receive target evidence length mismatch"));
        }
        write!(
            transaction,
            "SELECT receive_record_tips({}::uuid,{}::uuid,{},{RECEIVE_CLOSURE_VALIDATOR},",
            text(&snapshot.id),
            text(operation),
            snapshot.storage_epoch
        )?;
        append_bool_array(&mut transaction, targets.warning_free());
        transaction.push_str(");");
    }
    transaction.push_str(&format!(
        "DELETE FROM staged_objects s USING packs p WHERE s.repo_id=p.repo_id AND s.repo_id={}::uuid AND (s.object_key=p.pack_key OR s.object_key=p.idx_key); \
         DO $lease$ BEGIN IF NOT EXISTS(SELECT 1 FROM repositories r JOIN repository_leases l ON l.repo_id=r.id WHERE r.id={}::uuid AND r.storage_epoch={} AND l.id={}::uuid AND NOT l.exclusive AND l.expires_at>clock_timestamp()) THEN RAISE EXCEPTION 'publication source lease unavailable'; END IF; END $lease$; COMMIT;",
        text(&snapshot.id), text(&snapshot.id), snapshot.storage_epoch, text(&lease.id)));
    let call = &transaction[call_start..call_end];
    match sql(&transaction) {
        Ok(result) => Ok(result.trim().parse()?),
        Err(_) => {
            // A failed COMMIT transport has an unknown outcome. The same operation
            // and exact manifest can be confirmed by a fresh WAL-producing tx.
            let found = sql(&format!(
                "SELECT 1 FROM operations WHERE id={}::uuid AND repo_id={}::uuid AND principal={} AND commands={};",
                text(operation),
                text(&snapshot.id),
                text(principal),
                bytes(&manifest)
            ))?;
            if found.trim() != "1" {
                return Err(invalid("publication rejected or outcome unknown"));
            }
            let confirmed = sql(&format!(
                "BEGIN; SET LOCAL synchronous_commit=on; {call} COMMIT;"
            ))?;
            Ok(confirmed.trim().parse()?)
        }
    }
}

/// Match maintenance_catalog_manifest's bytewise order without changing
/// the physical ordinals used for reads and duplicate selection.
pub(crate) fn catalog_manifest<'a>(packs: impl IntoIterator<Item = &'a Pack>) -> Result<String> {
    let mut packs: Vec<_> = packs.into_iter().collect();
    packs.sort_unstable_by_key(|p| &p.hash);
    if packs.windows(2).any(|pair| pair[0].hash == pair[1].hash) {
        return Err(invalid("duplicate native hash in catalog manifest"));
    }
    let mut hash = openssl::sha::Sha256::new();
    hash.update(b"git-rs/catalog/v1\0");
    hash.update(&(packs.len() as u64).to_be_bytes());
    for pack in packs {
        for field in [
            &pack.hash,
            &pack.pack_key,
            &pack.idx_key,
            &pack.pack_digest,
            &pack.idx_digest,
        ] {
            hash.update(&(field.len() as u64).to_be_bytes());
            hash.update(field.as_bytes());
        }
        hash.update(&pack.pack_size.to_be_bytes());
        hash.update(&pack.idx_size.to_be_bytes());
    }
    Ok(hex(&hash.finish()))
}

/// The marker and exact current pack/operation tuple must match; identity is
/// checked again against the caller's held snapshot before returning ordinals.
pub(crate) fn receive_closed_packs(snapshot: &Snapshot) -> Result<BTreeSet<usize>> {
    if snapshot.packs.is_empty() {
        return Ok(BTreeSet::new());
    }
    let by_key: BTreeMap<_, _> = snapshot
        .packs
        .iter()
        .enumerate()
        .map(|(ordinal, pack)| (pack.pack_key.as_str(), ordinal))
        .collect();
    let rows = sql(&format!(
        "SELECT pack_key,native_hash,idx_key,pack_digest,idx_digest,pack_size,idx_size \
         FROM receive_closed_catalog WHERE repo_id={}::uuid AND storage_epoch={} \
           AND validator={RECEIVE_CLOSURE_VALIDATOR};",
        text(&snapshot.id),
        snapshot.storage_epoch,
    ))?;
    let mut complete = BTreeSet::new();
    for row in rows.lines() {
        process::check_operation()?;
        let mut fields = row.split('\t');
        let Some(ordinal) = fields.next().and_then(|key| by_key.get(key)).copied() else {
            continue;
        };
        let pack = &snapshot.packs[ordinal];
        if fields.next() == Some(&pack.hash)
            && fields.next() == Some(&pack.idx_key)
            && fields.next() == Some(&pack.pack_digest)
            && fields.next() == Some(&pack.idx_digest)
            && fields.next().and_then(|size| size.parse().ok()) == Some(pack.pack_size)
            && fields.next().and_then(|size| size.parse().ok()) == Some(pack.idx_size)
            && fields.next().is_none()
        {
            complete.insert(ordinal);
        }
    }
    Ok(complete)
}

fn append_bool_array(output: &mut String, values: &[bool]) {
    output.push_str("ARRAY[");
    for (index, value) in values.iter().enumerate() {
        if index != 0 {
            output.push(',');
        }
        output.push_str(if *value { "true" } else { "false" });
    }
    output.push_str("]::boolean[]");
}

fn append_bytes(output: &mut String, value: &[u8]) -> std::fmt::Result {
    write!(output, "decode('{}','hex')", hex(value))
}

pub(crate) fn append_bytea_array<'a>(
    output: &mut String,
    values: impl Iterator<Item = &'a [u8]>,
) -> std::fmt::Result {
    output.push_str("ARRAY[");
    for (index, value) in values.enumerate() {
        if index != 0 {
            output.push(',');
        }
        append_bytes(output, value)?;
    }
    output.push_str("]::bytea[]");
    Ok(())
}
