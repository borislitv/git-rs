#![forbid(unsafe_code)]
#[path = "support/blame_cache_support.rs"]
mod support;
use git_rs::{
    derived_cache::{
        ArtifactKey, ArtifactKind, BlameArtifacts, BlameBuilds, BuildLease, BuildLimits,
        BuildLookup, CacheConfig, DerivedCache, KeyParts, Lookup,
    },
    process::Operation,
};
use std::{sync::mpsc, time::Duration};
use support::*;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// Test against the real input layouts, independently pinned from the current installer.
fn install_old_layout(admin: &Admin, version: usize) {
    let dir = std::path::PathBuf::from(
        std::env::var_os("GIT_RS_TEST_LEGACY_SQL").expect("directory with pinned cache fixtures"),
    );
    let mut sql = String::from("SET ROLE git_rs_cache;\n");
    for (index, expected) in [
        "db928c8e51494599998c4ded184c6d7f5e1aadeda972f0de25ab1ae0b4c22e6e",
        "65fbbbff22f8fc84226305c3ab781c446ede9cea072d9fe1fd76142adeed3a61",
        "ee901bf3457c23cf7e5c872611441650be90cdba299ce57f1e4a2dc06864fde0",
    ]
    .into_iter()
    .take(version)
    .enumerate()
    {
        let path = dir.join(format!("{:03}.sql", index + 1));
        let fixture = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            hex(&openssl::sha::sha256(fixture.as_bytes())),
            expected,
            "{}",
            path.display()
        );
        sql.push_str(&fixture);
    }
    sql.push_str("RESET ROLE;");
    admin.sql(&sql);
}

// Frozen raw SQL APIs, not the new runtime's v4 lookup/prepare on a v1/v2/v3 DB.
fn seed_frozen_raw(admin: &Admin, config: &CacheConfig, name: &[u8], bytes: &[u8]) -> ArtifactKey {
    let key = key(name);
    let mut canonical = b"git-rs-artifact-key\0\x01".to_vec();
    for field in [
        b"synthetic/blame-cache".as_slice(),
        b"fixture-readers-v1",
        b"opaque",
        b"complete-body",
        b"complete-v1",
        b"fixture-v1",
        b"native-root-v1",
    ] {
        canonical.extend_from_slice(&(field.len() as u32).to_be_bytes());
        canonical.extend_from_slice(field);
    }
    canonical.extend_from_slice(&1u32.to_be_bytes());
    canonical.extend_from_slice(&(name.len() as u32).to_be_bytes());
    canonical.extend_from_slice(name);
    assert_eq!(
        &openssl::sha::sha256(&canonical),
        key.digest(),
        "sealed key wire fixture"
    );
    let (ns, owner, token, payload) = (&config.namespace, &config.owner, id(), id());
    let hash = format!("decode('{}','hex')", hex(key.digest()));
    let digest = format!("decode('{}','hex')", hex(&openssl::sha::sha256(bytes)));
    admin.sql("SET ROLE git_rs_cache; SET search_path=git_rs_cache,pg_catalog");
    assert_eq!(admin.scalar(&format!("SELECT owned::text FROM git_rs_cache.claim('{ns}','{owner}',{hash},decode('{}','hex'),'{token}',60,120)", hex(&canonical))), "true");
    assert_eq!(admin.scalar(&format!("SELECT git_rs_cache.prepare_payload('{ns}','{owner}',{hash},'{token}',1,'{payload}',{digest},{},false)::text", bytes.len())), "true");
    assert_eq!(admin.scalar(&format!("SELECT git_rs_cache.publish('{ns}','{owner}',{hash},'{token}',1,'{payload}',decode('{}','hex'),3600)::text", hex(bytes))), "true");
    admin.sql("RESET ROLE; RESET search_path");
    key
}

fn claim(
    builds: &BlameBuilds,
    key: &git_rs::derived_cache::ArtifactKey,
    limits: BuildLimits,
) -> BuildLease {
    match builds.claim(key, authority(), limits).unwrap() {
        BuildLookup::Claimed(lease) => lease,
        BuildLookup::Pending => panic!("fresh build must be claimable"),
    }
}

#[test]
fn finite_build_profile_does_not_lift_opaque_limits() {
    assert_eq!(BuildLimits::default().hard_seconds, 3600);
    BuildLimits::default().validate().unwrap();
    for limits in [
        BuildLimits {
            hard_seconds: 3601,
            lease_seconds: 15,
        },
        BuildLimits {
            hard_seconds: 0,
            lease_seconds: 1,
        },
        BuildLimits {
            hard_seconds: 5,
            lease_seconds: 6,
        },
    ] {
        assert!(limits.validate().is_err());
    }
    let mut opaque = CacheConfig::new(id(), id());
    assert_eq!(opaque.max_payload_bytes, 8 * 1024 * 1024);
    opaque.job_seconds = 121;
    assert!(opaque.validate().is_err());
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn build_takeover_fences_old_owner_and_renewal_preserves_hard_deadline() {
    Operation::new(30).enter(|| {
        let (cache, namespace) = cache();
        let builds = BlameBuilds::new(&cache);
        let key = key(b"generation");
        let old = claim(&builds, &key, BuildLimits::default());
        assert!(matches!(builds.claim(&key, authority(), BuildLimits::default()).unwrap(), BuildLookup::Pending));
        let admin = Admin::new();
        let sql = format!("SELECT hard_until::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'");
        let hard = admin.scalar(&sql);
        let local = old.deadline();
        assert!(old.renew().unwrap());
        assert_eq!(admin.scalar(&sql), hard, "renewal must never reset the hard deadline");
        assert_eq!(old.deadline(), local);
        admin.sql(&format!("UPDATE git_rs_cache.blame_builds SET lease_until=clock_timestamp()-interval '1 second' WHERE namespace='{namespace}'"));
        let fresh = claim(&builds, &key, BuildLimits::default());
        assert!(!old.renew().unwrap());
        assert!(old.check_authority().is_err());
        fresh.check_authority().unwrap();
    });
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn build_renewal_checks_database_time_after_its_row_lock_wait() {
    let (cache, namespace) = cache();
    let builds = BlameBuilds::new(&cache);
    let lease = Operation::new(15).enter(|| claim(&builds, &key(b"lock"), BuildLimits::default()));
    let locker = Admin::new();
    let observer = Admin::new();
    locker.sql(&format!("UPDATE git_rs_cache.blame_builds SET lease_until=clock_timestamp()+interval '500 milliseconds' WHERE namespace='{namespace}'"));
    locker.sql(&format!("BEGIN; SELECT key_hash FROM git_rs_cache.blame_builds WHERE namespace='{namespace}' FOR UPDATE;"));
    let renew = std::thread::spawn(move || Operation::new(5).enter(|| lease.renew()));
    observer.until("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='git-rs-cache' AND wait_event_type='Lock' AND query LIKE '%renew_blame_build%')::text");
    observer.until(&format!("SELECT (lease_until<=clock_timestamp())::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"));
    locker.sql("ROLLBACK");
    assert!(
        !renew.join().unwrap().unwrap(),
        "expiry during a real lock wait must reject renewal"
    );
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn scoped_build_heartbeat_covers_owned_work_without_moving_hard_deadline() {
    let (cache, namespace) = cache();
    let builds = BlameBuilds::new(&cache);
    let lease = Operation::new(15).enter(|| {
        claim(
            &builds,
            &key(b"heartbeat"),
            BuildLimits {
                hard_seconds: 4,
                lease_seconds: 1,
            },
        )
    });
    let observer = Admin::new();
    let initial = observer.scalar(&format!(
        "SELECT lease_until::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"
    ));
    let hard = observer.scalar(&format!(
        "SELECT hard_until::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"
    ));
    let (finish, finished) = mpsc::channel();
    let work = std::thread::spawn(move || {
        lease.run_with_renewal(|context| {
            loop {
                context.check_local()?;
                match finished.recv_timeout(Duration::from_millis(10)) {
                    Ok(()) => return Ok(b"complete reusable mapping".to_vec()),
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(_) => return Err(git_rs::invalid("fixture gate closed")),
                }
            }
        })
    });
    observer.until(&format!("SELECT (clock_timestamp()>'{initial}'::timestamptz AND lease_until>clock_timestamp())::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"));
    assert_eq!(
        observer.scalar(&format!(
            "SELECT hard_until::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"
        )),
        hard
    );
    finish.send(()).unwrap();
    assert_eq!(work.join().unwrap().unwrap(), b"complete reusable mapping");
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn nested_renewal_keeps_the_executing_deadline_and_observes_cancellation() {
    let (cache, namespace) = cache();
    let builds = BlameBuilds::new(&cache);
    let lease = Operation::new(15)
        .enter(|| claim(&builds, &key(b"nested-renewal"), BuildLimits::default()));
    let parent = Operation::new(5);
    let mut observed = None;
    let result = parent.enter(|| {
        lease.run_with_renewal(|context| {
            let deadline = Operation::current().unwrap().deadline();
            parent.cancel();
            let stopped = context.check_local().is_err();
            let denied = BlameArtifacts::new(&cache)
                .stage_chunk(context, b"denied")
                .is_err();
            observed = Some((deadline, stopped, denied));
            Ok(())
        })
    });
    assert_eq!(observed, Some((parent.deadline(), true, true)));
    assert!(result.is_err());
    assert_eq!(
        Admin::new().scalar(&format!(
            "SELECT count(*)::text FROM git_rs_cache.jobs WHERE namespace='{namespace}'"
        )),
        "0"
    );
    let deadline = lease
        .run_with_renewal(|_| Ok(Operation::current().unwrap().deadline()))
        .unwrap();
    assert_eq!(deadline, lease.deadline());
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn nested_renewal_times_out_at_the_caller_deadline_during_authority_check() {
    let (cache, namespace) = cache();
    let builds = BlameBuilds::new(&cache);
    let lease = Operation::new(15)
        .enter(|| claim(&builds, &key(b"nested-deadline"), BuildLimits::default()));
    let locker = Admin::new();
    locker.sql(&format!(
        "BEGIN; SELECT key_hash FROM git_rs_cache.blame_builds WHERE namespace='{namespace}' FOR UPDATE"
    ));
    // Shorter than the cache connection's one-second PostgreSQL lock timeout.
    let parent = Operation::until(std::time::Instant::now() + Duration::from_millis(250));
    let mut entered = false;
    let result = parent.enter(|| {
        lease.run_with_renewal(|_| {
            entered = true;
            Ok(())
        })
    });
    locker.sql("ROLLBACK");
    assert!(!entered);
    assert!(result.unwrap_err().to_string().contains("deadline"));
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn rejected_chunk_does_not_claim_and_pinned_chunks_do_not_retain_payload_ram() {
    Operation::new(15).enter(|| {
        let mut config = CacheConfig::new(id(), id());
        config.max_payload_bytes = 1024;
        config.inline_bytes = 1024;
        let namespace = config.namespace.clone();
        let cache = DerivedCache::open(config).unwrap();
        cache.migrate().unwrap();
        let key = key(b"small-cache");
        let build = claim(&BlameBuilds::new(&cache), &key, BuildLimits::default());
        let artifacts = BlameArtifacts::new(&cache);
        assert!(artifacts.stage_chunk(&build, &[7; 1025]).is_err());
        let admin = Admin::new();
        assert_eq!(
            admin.scalar(&format!(
                "SELECT count(*)::text FROM git_rs_cache.jobs WHERE namespace='{namespace}'"
            )),
            "0"
        );
        let input = [7; 1024];
        let chunk = artifacts.stage_chunk(&build, &input).unwrap().unwrap();
        assert_eq!(cache.allocated(), 0);
        assert_eq!(chunk.len(), input.len());
        let kind = ArtifactKind::CompleteBody;
        assert!(artifacts.publish(&build, kind, &[chunk]).unwrap());
        let body = artifacts
            .get_verified(&key, kind, authority())
            .unwrap()
            .unwrap();
        body.with_chunks(|chunks| {
            assert_eq!(chunks, [input.as_slice()]);
            Ok(())
        })
        .unwrap();
    });
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn unreadable_manifest_never_claims_the_root_or_replaces_a_readable_checkpoint() {
    Operation::new(30).enter(|| {
        let mut config = CacheConfig::new(id(), id());
        config.max_payload_bytes = 4 << 20;
        config.memory_bytes = 25 << 20;
        let namespace = config.namespace.clone();
        let cache = DerivedCache::open(config).unwrap();
        cache.migrate().unwrap();
        let key = key(b"readback-peak");
        let build = claim(&BlameBuilds::new(&cache), &key, BuildLimits::default());
        let artifacts = BlameArtifacts::new(&cache);
        let input = vec![0; 4 << 20];
        let chunks: Vec<_> = (0..6)
            .map(|_| artifacts.stage_chunk(&build, &input).unwrap().unwrap())
            .collect();
        assert_eq!(cache.allocated(), 0, "pins must not retain payload RAM");
        assert!(
            artifacts
                .publish(&build, ArtifactKind::CompleteBody, &chunks)
                .is_err()
        );
        let admin = Admin::new();
        let hash = hex(key.digest());
        let root_jobs = format!(
            "SELECT count(*)::text FROM git_rs_cache.jobs WHERE namespace='{namespace}' AND key_hash=decode('{hash}','hex')"
        );
        assert_eq!(admin.scalar(&root_jobs), "0");

        let previous = artifacts
            .replace_checkpoint(&build, None, &chunks[..5])
            .unwrap()
            .unwrap();
        // Committing the five ordinals consumed the shared pin.
        let _pin = artifacts.stage_chunk(&build, &input).unwrap().unwrap();
        assert!(
            artifacts
                .replace_checkpoint(&build, Some(&previous), &chunks)
                .is_err()
        );
        let current = artifacts
            .get_checkpoint_verified(&key, authority())
            .unwrap()
            .unwrap();
        assert_eq!(current.version(), &previous);
        current
            .with_chunks(|actual| {
                assert_eq!(actual.len(), 5);
                assert!(actual.iter().all(|bytes| *bytes == input.as_slice()));
                Ok(())
            })
            .unwrap();
    });
}

#[test]
#[ignore = "requires an owned PostgreSQL fixture; also run against a fresh v1 schema"]
fn migration_preserves_existing_opaque_bytes_and_is_idempotent() {
    Operation::new(30).enter(|| {
        let admin = Admin::new();
        let before = admin.scalar("SELECT version::text FROM git_rs_cache.schema_version WHERE singleton");
        if let Ok(expected) = std::env::var("GIT_RS_TEST_CACHE_SCHEMA_EXPECTED") { assert_eq!(before,expected); }
        println!("cache schema before upgrade: {before}");
        let config = CacheConfig::new(id(),id());
        admin.sql(&format!("SET ROLE git_rs_cache; SET search_path=git_rs_cache,pg_catalog; SELECT git_rs_cache.register_namespace('{}','{}',{},{}); RESET ROLE;",config.namespace,config.owner,config.namespace_rows,config.namespace_bytes));
        let key = seed_frozen_raw(&admin, &config, b"v1-opaque", b"opaque bytes before upgrade");
        let magic = seed_frozen_raw(&admin, &config, b"raw-zstd-magic", b"\x28\xb5\x2f\xfdlegacy literal, not compressed");
        let cache = DerivedCache::open(config).unwrap();
        cache.migrate().unwrap();
        cache.migrate().unwrap();
        assert_eq!(admin.scalar("SELECT version::text FROM git_rs_cache.schema_version WHERE singleton"),"5");
        assert_eq!(admin.scalar("SELECT (i.indisvalid AND i.indisready AND pg_get_indexdef(i.indexrelid) LIKE '%(namespace, staged_payload)%' AND pg_get_expr(i.indpred,i.indrelid) = '((state = ''computing''::text) AND (staged_payload IS NOT NULL))')::text FROM pg_index i WHERE i.indexrelid='git_rs_cache.jobs_staged_payload'::regclass"),"true");
        cache.get_verified(&key,authority()).unwrap().unwrap().with_bytes(|bytes| {assert_eq!(bytes,b"opaque bytes before upgrade");Ok(())}).unwrap();
        cache.get_verified(&magic,authority()).unwrap().unwrap().with_bytes(|bytes| {assert_eq!(bytes,b"\x28\xb5\x2f\xfdlegacy literal, not compressed");Ok(())}).unwrap();
        if std::env::var("GIT_RS_TEST_LEGACY_COMPRESSED_PROBE").as_deref() == Ok("1") {
            // Same documented process-fixture key as the pinned old runtime.
            // Python then asks that real old runtime for this newly encoded row.
            let legacy = DerivedCache::from_env().unwrap();
            let probe = ArtifactKey::new(KeyParts {
                repository: b"synthetic/process", security: b"fixture-readers-v1",
                object_format: "opaque", kind: "fixture", inputs: &[b"new-compressed"],
                options: b"", representation: "raw-v1", producer: "fixture-v1",
            }).unwrap();
            let owner = match legacy.get_or_claim(&probe, authority()).unwrap() {
                Lookup::Claimed(owner) => owner,
                _ => panic!("fresh legacy compatibility probe"),
            };
            assert!(legacy.publish(&owner, authority().as_ref(), &vec![173; 65536]).unwrap());
            legacy.get_verified(&probe, authority()).unwrap().unwrap().with_bytes(|bytes| { assert_eq!(bytes, vec![173; 65536]); Ok(()) }).unwrap();
        }
        claim_build_after_upgrade(&cache);
    });
}

#[test]
#[ignore = "requires a dedicated v2 PostgreSQL cache fixture"]
fn v2_index_migration_cancellation_and_failure_preserve_retryable_state() {
    let admin = Admin::new();
    assert_eq!(
        admin.scalar("SELECT (to_regnamespace('git_rs_cache') IS NULL)::text"),
        "true",
        "dedicated migration fixture requires a fresh cache schema"
    );
    install_old_layout(&admin, 2);
    assert_eq!(
        admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"),
        "2"
    );
    let config = CacheConfig::new(id(), id());
    admin.sql(&format!("SET ROLE git_rs_cache; SET search_path=git_rs_cache,pg_catalog; SELECT git_rs_cache.register_namespace('{}','{}',{},{}); RESET ROLE;", config.namespace, config.owner, config.namespace_rows, config.namespace_bytes));
    let cache = DerivedCache::open(config.clone()).unwrap();
    let key = seed_frozen_raw(&admin, &config, b"v2-before-upgrade", b"preserved v2 bytes");
    let locker = Admin::new();
    locker.sql("BEGIN; LOCK TABLE git_rs_cache.jobs IN ROW EXCLUSIVE MODE");
    let operation = Operation::new(15);
    let interrupted = operation.clone();
    let worker = std::thread::spawn(move || interrupted.enter(|| cache.migrate()));
    admin.until("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='git-rs-cache' AND wait_event_type='Lock' AND query LIKE '%CREATE INDEX jobs_staged_payload%')::text");
    operation.cancel();
    assert!(worker.join().unwrap().is_err());
    locker.sql("ROLLBACK");
    admin.until("SELECT (NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='git-rs-cache' AND query LIKE '%CREATE INDEX jobs_staged_payload%' AND state<>'idle'))::text");
    assert_eq!(
        admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"),
        "2"
    );
    assert_eq!(
        admin.scalar("SELECT (to_regclass('git_rs_cache.jobs_staged_payload') IS NULL)::text"),
        "true"
    );

    // A real DDL failure, not an invented transport mock: leave a conflicting
    // relation, verify rollback, remove only that fixture, then retry publicly.
    admin.sql("CREATE TABLE git_rs_cache.jobs_staged_payload (fixture integer)");
    let cache = DerivedCache::open(CacheConfig::new(id(), id())).unwrap();
    assert!(Operation::new(15).enter(|| cache.migrate()).is_err());
    assert_eq!(
        admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"),
        "2"
    );
    admin.sql("DROP TABLE git_rs_cache.jobs_staged_payload");
    Operation::new(15).enter(|| {
        cache.migrate().unwrap();
        cache.migrate().unwrap();
    });
    assert_eq!(
        admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"),
        "5"
    );
    // Source authority and the pre-upgrade cache namespace are unchanged.
    let cache = DerivedCache::open(config).unwrap();
    Operation::new(15).enter(|| {
        cache
            .get_verified(&key, authority())
            .unwrap()
            .unwrap()
            .with_bytes(|bytes| {
                assert_eq!(bytes, b"preserved v2 bytes");
                Ok(())
            })
            .unwrap()
    });
}

fn claim_build_after_upgrade(cache: &DerivedCache) {
    let builds = BlameBuilds::new(cache);
    let lease = claim(&builds, &key(b"post-upgrade-build"), BuildLimits::default());
    lease.check_authority().unwrap();
}

#[test]
#[ignore = "requires a dedicated fresh v3 PostgreSQL cache fixture"]
fn v3_encoding_migration_cancel_ddl_failure_and_concurrent_retry_preserve_raw_bytes() {
    let admin = Admin::new();
    assert_eq!(
        admin.scalar("SELECT (to_regnamespace('git_rs_cache') IS NULL)::text"),
        "true",
        "dedicated empty cache DB only"
    );
    install_old_layout(&admin, 3);
    let config = CacheConfig::new(id(), id());
    admin.sql(&format!("SET ROLE git_rs_cache; SET search_path=git_rs_cache,pg_catalog; SELECT git_rs_cache.register_namespace('{}','{}',{},{}); RESET ROLE", config.namespace, config.owner, config.namespace_rows, config.namespace_bytes));
    let bytes = b"\x28\xb5\x2f\xfdv3 raw magic must never be sniffed";
    let key = seed_frozen_raw(&admin, &config, b"v3-magic", bytes);
    let before = admin.scalar("SELECT md5(string_agg(id::text||encode(body,'hex')||encode(digest,'hex')||size::text,'' ORDER BY id)) FROM git_rs_cache.payloads");
    let locker = Admin::new();
    locker.sql("BEGIN; LOCK TABLE git_rs_cache.payloads IN ROW EXCLUSIVE MODE");
    let operation = Operation::new(15);
    let cancelled = operation.clone();
    let cache = DerivedCache::open(config.clone()).unwrap();
    let worker = std::thread::spawn(move || cancelled.enter(|| cache.migrate()));
    admin.until("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='git-rs-cache' AND wait_event_type='Lock' AND query LIKE '%ADD COLUMN encoding%')::text");
    operation.cancel();
    assert!(worker.join().unwrap().is_err());
    locker.sql("ROLLBACK");
    admin.until("SELECT (NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='git-rs-cache' AND state<>'idle' AND query LIKE '%ADD COLUMN encoding%'))::text");
    assert_eq!(
        admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"),
        "3"
    );
    assert_eq!(admin.scalar("SELECT count(*)::text FROM information_schema.columns WHERE table_schema='git_rs_cache' AND table_name='payloads' AND column_name='encoding'"), "0");

    admin.sql("ALTER TABLE git_rs_cache.payloads ADD COLUMN encoding integer");
    let cache = DerivedCache::open(config.clone()).unwrap();
    assert!(
        Operation::new(15).enter(|| cache.migrate()).is_err(),
        "real duplicate-column DDL failure must roll back v4"
    );
    assert_eq!(
        admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"),
        "3"
    );
    admin.sql("ALTER TABLE git_rs_cache.payloads DROP COLUMN encoding");
    let barrier = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let config = config.clone();
                let barrier = &barrier;
                scope.spawn(move || {
                    Operation::new(15).enter(|| {
                        barrier.wait();
                        DerivedCache::open(config).unwrap().migrate()
                    })
                })
            })
            .collect();
        barrier.wait();
        for worker in workers {
            worker.join().unwrap().unwrap();
        }
    });
    Operation::new(15).enter(|| {
        let cache = DerivedCache::open(config.clone()).unwrap();
        cache.migrate().unwrap();
        assert_eq!(admin.scalar("SELECT version::text FROM git_rs_cache.schema_version"), "5");
        assert_eq!(admin.scalar("SELECT md5(string_agg(id::text||encode(body,'hex')||encode(digest,'hex')||size::text,'' ORDER BY id)) FROM git_rs_cache.payloads"), before);
        assert_eq!(admin.scalar("SELECT bool_and(encoding='raw-v1' AND stored_size IS NULL AND stored_digest IS NULL)::text FROM git_rs_cache.payloads"), "true");
        cache.get_verified(&key, authority()).unwrap().unwrap().with_bytes(|actual| { assert_eq!(actual, bytes); Ok(()) }).unwrap();
    });
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn cache_lease_loss_does_not_discard_a_source_authorized_complete_local_result() {
    let (cache, namespace) = cache();
    let builds = BlameBuilds::new(&cache);
    let lease = Operation::new(15)
        .enter(|| claim(&builds, &key(b"local-fallback"), BuildLimits::default()));
    let result = lease.run_with_renewal(|context| {
        Admin::new().sql(&format!("UPDATE git_rs_cache.blame_builds SET lease_until=clock_timestamp()-interval '1 second' WHERE namespace='{namespace}'"));
        assert!(context.check_authority().is_err(),"lost cache ownership must fence durable publication");
        Ok(b"complete local result remains usable".to_vec())
    }).unwrap();
    assert_eq!(result, b"complete local result remains usable");
}

#[test]
#[ignore = "requires an owned PostgreSQL cache fixture"]
fn competing_claim_samples_database_time_after_the_build_row_lock_wait() {
    let (cache, namespace) = cache();
    let builds = BlameBuilds::new(&cache);
    let key = key(b"claim-lock-wait");
    let old = Operation::new(15).enter(|| claim(&builds, &key, BuildLimits::default()));
    let locker = Admin::new();
    let observer = Admin::new();
    locker.sql(&format!("UPDATE git_rs_cache.blame_builds SET lease_until=clock_timestamp()+interval '500 milliseconds' WHERE namespace='{namespace}'"));
    locker.sql(&format!("BEGIN; SELECT key_hash FROM git_rs_cache.blame_builds WHERE namespace='{namespace}' FOR UPDATE;"));
    let competitor = std::thread::spawn(move || {
        Operation::new(5).enter(|| builds.claim(&key, authority(), BuildLimits::default()))
    });
    observer.until("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='git-rs-cache' AND wait_event_type='Lock' AND query LIKE '%claim_blame_build%')::text");
    observer.until(&format!("SELECT (lease_until<=clock_timestamp())::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"));
    locker.sql("ROLLBACK");
    let answer = competitor.join().unwrap().unwrap();
    let fresh = match answer {
        BuildLookup::Claimed(lease) => lease,
        BuildLookup::Pending => panic!("claim must sample DB time after its actual row-lock wait"),
    };
    Operation::new(5).enter(|| {
        assert!(!old.renew().unwrap());
        fresh.check_authority().unwrap();
    });
    assert_eq!(
        observer.scalar(&format!(
            "SELECT generation::text FROM git_rs_cache.blame_builds WHERE namespace='{namespace}'"
        )),
        "2"
    );
}
