#![forbid(unsafe_code)]
//! Source-schema and DB-clock contracts through public migration/SQL/queue APIs.
//! Each exact invocation requires its own disposable PostgreSQL database.

use git_rs::{
    Result,
    maintenance::queue,
    metadata::{self, text},
    process::Operation,
};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, Command, Stdio},
    sync::{Arc, Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};

fn initialize_v1() -> Result<()> {
    metadata::sql(&format!(
        "BEGIN; {} COMMIT;",
        include_str!("../migrations/001.sql")
    ))?;
    Ok(())
}

fn legacy_owner(slug: &str) -> Result<()> {
    metadata::sql(&format!(
        "WITH created AS (INSERT INTO repositories(id,slug) VALUES(gen_random_uuid(),{}) RETURNING id)
         INSERT INTO permissions(repo_id,principal,role) SELECT id,'alice','owner' FROM created;",
        text(slug)
    ))?;
    Ok(())
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn old_v3_requires_source_refresh_even_when_repository_warming_is_installed() -> Result<()> {
    Operation::new(30).enter(|| {
        // The layout and discovery API were already current before receive
        // proofs were installed. Neither one alone makes the source writable.
        metadata::sql(&format!(
            "BEGIN; {} {} {} {} {} COMMIT;",
            include_str!("../migrations/001.sql"),
            include_str!("../migrations/002_maintenance.sql"),
            include_str!("../migrations/003_access.sql"),
            include_str!("../migrations/current_functions.sql"),
            include_str!("../migrations/warm_reads.sql")
        ))?;
        let slug = "migration/old-v3";
        metadata::create(slug, "alice")?;
        let before = metadata::snapshot(slug, "alice", true)?;
        assert_eq!(
            metadata::sql(
                "SELECT version FROM schema_version
                 WHERE to_regclass('git_rs.warm_repositories') IS NOT NULL;"
            )?
            .trim(),
            "3"
        );
        assert!(!metadata::source_initialized()?);
        assert!(metadata::initialize_repository_warmer(None, slug, "alice").is_err());
        assert!(metadata::leased_snapshot(slug, "alice", true).is_err());
        assert_eq!(
            metadata::sql("SELECT count(*) FROM repository_leases;")?.trim(),
            "0"
        );

        for _ in 0..2 {
            metadata::migrate()?;
            assert!(metadata::source_initialized()?);
            metadata::require_repository_warmer()?;
            let (after, _hold) = metadata::leased_snapshot(slug, "alice", true)?;
            assert_eq!(after.id, before.id);
            assert_eq!(after.generation, before.generation);
            assert_eq!(after.storage_epoch, before.storage_epoch);
            assert_eq!(after.refs, before.refs);
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn partial_source_refresh_cannot_admit_direct_clients_or_workers() -> Result<()> {
    Operation::new(30).enter(|| {
        metadata::migrate()?;
        let slug = "migration/partial";
        metadata::create(slug, "alice")?;
        for (kind, name) in [
            ("TABLE", "receive_tips"),
            ("VIEW", "receive_closed_catalog"),
            ("VIEW", "full_object_catalog"),
            ("VIEW", "self_contained_delta_catalog"),
            ("FUNCTION", "receive_record_tips"),
            ("FUNCTION", "maintenance_swap_group"),
        ] {
            metadata::sql(&format!("ALTER {kind} {name} RENAME TO unavailable;"))?;
            assert!(!metadata::source_initialized()?, "{name}");
            assert!(
                metadata::leased_snapshot(slug, "alice", true).is_err(),
                "{name}"
            );
            metadata::sql(&format!("ALTER {kind} unavailable RENAME TO {name};"))?;
            assert!(metadata::source_initialized()?, "{name}");
        }
        // Simulate the last fixed-size layout 3. Readers must not start
        // before publication and admission agree on the catalog policy.
        metadata::sql(
            "ALTER TABLE receive_closed_packs DROP CONSTRAINT receive_closed_entries_bound,
             ADD CONSTRAINT receive_closed_packs_entries_check CHECK (entries BETWEEN 1 AND 600000);",
        )?;
        assert!(!metadata::source_initialized()?);
        assert!(metadata::leased_snapshot(slug, "alice", true).is_err());
        metadata::migrate()?;
        assert!(metadata::source_initialized()?);
        // The early v3 journal accepted a single all-or-nothing decision.
        // Its old signature must neither admit a new writer nor survive refresh.
        metadata::sql(
            "DROP FUNCTION receive_record_tips(uuid,uuid,bigint,integer,boolean[]);
             CREATE FUNCTION receive_record_tips(uuid,uuid,bigint,integer) RETURNS void
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'obsolete receive API'; END $$;",
        )?;
        assert!(!metadata::source_initialized()?);
        assert!(metadata::leased_snapshot(slug, "alice", true).is_err());
        metadata::migrate()?;
        assert!(metadata::source_initialized()?);
        assert_eq!(
            metadata::sql(
                "SELECT to_regprocedure('git_rs.receive_record_tips(uuid,uuid,bigint,integer)') IS NULL;"
            )?
            .trim(),
            "t"
        );
        metadata::sql("DROP FUNCTION warm_claim(uuid);")?;
        assert!(metadata::source_initialized()?);
        assert!(metadata::require_repository_warmer().is_err());
        metadata::leased_snapshot(slug, "alice", true)?;
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn concurrent_v2_upgrade_and_v3_refresh_preserve_source_state() -> Result<()> {
    Operation::new(30).enter(|| {
        initialize_v1()?;
        metadata::sql(&format!(
            "BEGIN; {} COMMIT;",
            include_str!("../migrations/002_maintenance.sql")
        ))?;
        legacy_owner("migration/source")?;
        metadata::sql(
            "INSERT INTO permissions SELECT id,'old','writer',convert_to('refs/' || repeat('x',5000) || '/','UTF8') FROM repositories;
             INSERT INTO permissions SELECT id,'raw','writer',decode('726566732fff2f','hex') FROM repositories;",
        )?;
        assert_eq!(
            metadata::sql("SELECT version FROM schema_version;")?.trim(),
            "2"
        );
        let before = metadata::snapshot("migration/source", "alice", true)?;
        let ready = Arc::new(Barrier::new(2));
        let mut upgrades = Vec::new();
        for _ in 0..2 {
            let ready = ready.clone();
            upgrades.push(thread::spawn(move || {
                Operation::new(10).enter(|| {
                    ready.wait();
                    metadata::migrate()
                })
            }));
        }
        for upgrade in upgrades {
            upgrade.join().expect("migration worker panicked")?;
        }
        metadata::migrate()?;
        assert_eq!(
            metadata::sql("SELECT kind,octet_length(write_prefix) FROM permissions JOIN acl_subjects ON principal=id WHERE principal='old';")?.trim(),
            "legacy\t5006"
        );
        assert_eq!(
            metadata::sql("SELECT version FROM schema_version;")?.trim(),
            "3"
        );
        assert_eq!(
            metadata::sql("SELECT count(*),min(fence) FROM maintenance_leadership;")?.trim(),
            "1\t0"
        );
        let campaign = git_rs::scratch::identifier()?;
        assert_eq!(
            metadata::sql(&format!(
                "SELECT maintenance_acquire('refresh-owner',{}::uuid,30);",
                text(&campaign)
            ))?
            .trim(),
            "1"
        );
        let leadership =
            metadata::sql("SELECT row_to_json(l)::text FROM maintenance_leadership l;")?;
        metadata::migrate()?;
        assert_eq!(
            metadata::sql("SELECT row_to_json(l)::text FROM maintenance_leadership l;")?,
            leadership,
            "refresh must not reset the durable fence or an active campaign"
        );
        let after = metadata::snapshot("migration/source", "alice", true)?;
        assert_eq!(
            (after.id, after.generation, after.storage_epoch, after.refs),
            (
                before.id,
                before.generation,
                before.storage_epoch,
                before.refs
            )
        );
        let cli = |args: &[&str], input: &[u8]| -> Result<serde_json::Value> {
            let args = args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>();
            let mut out = Vec::new();
            git_rs::access::run_with_io(&args, input, &mut out)?;
            Ok(serde_json::from_slice(&out)?)
        };
        let repo = "migration/source";
        let prefix = format!("refs/{}/", "x".repeat(5000));
        let stored = cli(&["list", repo], &[])?;
        for id in ["old", "raw"] {
            let effective = cli(&["explain", repo, id], &[])?;
            let grant = &effective["grants"][0];
            assert!(stored["grants"].as_array().unwrap().contains(grant));
            if id == "old" {
                assert_eq!(grant["prefix"], prefix);
                assert_eq!(grant["prefix_hex"], git_rs::protocol::hex(prefix.as_bytes()));
            } else {
                assert!(grant.get("prefix").is_none());
                assert_eq!(grant["prefix_hex"], "726566732fff2f");
            }
        }
        cli(&["revoke", repo, "alice", "old", &prefix], &[])?;
        assert!(metadata::snapshot("migration/source", "old", false).is_err());
        let changed = cli(&["grant", repo, "alice", "raw", "reader", "refs/"], &[])?;
        let patch = serde_json::json!({"version":1,"revision":changed["revision"],"changes":[
            {"op":"revoke","subject":"raw","prefix_hex":"726566732fff2f"}
        ]});
        cli(&["apply", repo, "alice"], &serde_json::to_vec(&patch)?)?;
        let remaining = cli(&["explain", repo, "raw"], &[])?;
        assert_eq!(remaining["grants"].as_array().unwrap().len(), 1);
        assert_eq!(remaining["grants"][0]["role"], "reader");
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn access_catalog_larger_than_sql_capture_preserves_every_grant() -> Result<()> {
    Operation::new(60).enter(|| {
        metadata::migrate()?;
        metadata::create("catalog", "owner")?;
        metadata::sql(
            "INSERT INTO acl_subjects(id,kind) VALUES ('builder','service');
            INSERT INTO acl_grants SELECT id,'builder','writer',convert_to(
              'refs/heads/' || repeat(repeat('x',240)||'/',4) || i || '/','UTF8')
            FROM repositories,generate_series(1,9000) i WHERE slug='catalog';",
        )?;
        for args in [
            vec!["list", "catalog"],
            vec!["explain", "catalog", "builder"],
        ] {
            let expected = if args[0] == "list" { 9001 } else { 9000 };
            let mut out = Vec::new();
            git_rs::access::run_with_io(
                &args.into_iter().map(String::from).collect::<Vec<_>>(),
                std::io::empty(),
                &mut out,
            )?;
            assert!(out.len() > 16 * 1024 * 1024);
            let result: serde_json::Value = serde_json::from_slice(&out)?;
            let rows = result["grants"].as_array().unwrap();
            assert_eq!(rows.len(), expected);
            let prefixes = rows
                .iter()
                .filter(|row| row["subject"] == "builder")
                .map(|row| row["prefix"].as_str().unwrap())
                .collect::<std::collections::BTreeSet<_>>();
            let base = format!("refs/heads/{}", format!("{}/", "x".repeat(240)).repeat(4));
            for n in 1..=9000 {
                assert!(prefixes.contains(format!("{base}{n}/").as_str()));
            }
        }

        // Do not drain stdout until the child exits. This result is much
        // larger than a pipe, so it must stop during the SQL row stream.
        // The prebuilt suite runs in a different filesystem from Cargo.
        let server = std::env::var_os("CARGO_BIN_EXE_git-rs")
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_git-rs").into());
        let mut child = Command::new(server)
            .args(["access", "list", "catalog"])
            .env("GIT_RS_OPERATION_SECONDS", "2")
            .env_remove("GIT_RS_DEBUG_TIMINGS")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(6);
        while child.try_wait()?.is_none() {
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("undrained access output held the SQL checkout past its deadline");
            }
            thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output()?;
        assert!(!output.status.success());
        assert!(output.stdout.starts_with(b"{\"version\":1,\"revision\":"));
        assert!(serde_json::from_slice::<serde_json::Value>(&output.stdout).is_err());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("cancelled") || error.contains("deadline"),
            "{error}"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn both_v1_upgrade_and_v3_refresh_replace_an_obsolete_publish_implementation() -> Result<()> {
    Operation::new(30).enter(|| {
        initialize_v1()?;
        legacy_owner("migration/publish")?;
        let before = metadata::snapshot("migration/publish", "alice", true)?;
        let _lease = metadata::Barrier::acquire(&before.id, false)?;
        let lease_id = metadata::sql(&format!("SELECT id FROM repository_leases WHERE repo_id={}::uuid;", text(&before.id)))?;
        let operation = git_rs::scratch::identifier()?;
        let query = format!(
            "SELECT publish({}::uuid,{}::uuid,'alice','commands'::bytea,{},{}::uuid,ARRAY[convert_to('refs/heads/main','UTF8')],ARRAY[decode(repeat('00',20),'hex')],ARRAY[decode(repeat('01',20),'hex')],ARRAY[NULL::boolean]);",
            text(&before.id), text(&operation), before.storage_epoch, text(lease_id.trim())
        );
        for previous_version in ["1", "3"] {
            assert_eq!(metadata::sql("SELECT version FROM schema_version;")?.trim(), previous_version);
            metadata::sql("CREATE OR REPLACE FUNCTION publish(p_repo uuid,p_operation uuid,p_principal text,p_commands bytea,p_epoch bigint,p_lease uuid,p_names bytea[],p_old bytea[],p_new bytea[],p_fast_forward boolean[]) RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RETURN 777; END $$;")?;
            metadata::migrate()?;
            let error = metadata::sql(&query).expect_err("refresh must replace the obsolete permissive body");
            assert_eq!(error.to_string(), "PostgreSQL operation failed (SQLSTATE P0001)", "SQL diagnostics must not disclose statement data");
            assert_eq!(metadata::sql("SELECT (SELECT count(*) FROM operations),(SELECT count(*) FROM ref_updates),(SELECT count(*) FROM refs);")?.trim(), "0\t0\t0");
            let after = metadata::snapshot("migration/publish", "alice", true)?;
            assert_eq!((after.generation, after.storage_epoch, after.refs),
                (before.generation, before.storage_epoch, before.refs.clone()));
        }
        assert_eq!(metadata::sql(&query.replace("ARRAY[NULL::boolean]", "ARRAY[true]"))?.trim(), "1", "the refreshed implementation must accept the otherwise identical valid publication");
        assert_eq!(metadata::sql("SELECT (SELECT count(*) FROM operations),(SELECT count(*) FROM ref_updates),(SELECT count(*) FROM refs);")?.trim(), "1\t1\t1");
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn failed_upgrade_rolls_back_every_ddl_change_and_can_be_retried() -> Result<()> {
    Operation::new(30).enter(|| {
        initialize_v1()?;
        metadata::sql("CREATE TABLE git_rs.maintenance_jobs(marker text); INSERT INTO git_rs.maintenance_jobs VALUES('preserve');")?;
        let constraint = metadata::sql("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='git_rs.schema_version'::regclass;")?;
        let error = metadata::migrate().expect_err("an incompatible existing relation must reject migration");
        assert!(error.to_string().contains("SQLSTATE 42P07"), "{error}");
        assert_eq!(metadata::sql("SELECT version FROM schema_version;")?.trim(), "1");
        assert_eq!(metadata::sql("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='git_rs.schema_version'::regclass;")?, constraint);
        assert_eq!(metadata::sql("SELECT to_regclass('git_rs.maintenance_leadership') IS NULL;")?.trim(), "t");
        assert_eq!(metadata::sql("SELECT marker FROM git_rs.maintenance_jobs;")?.trim(), "preserve");
        metadata::sql("DROP TABLE git_rs.maintenance_jobs;")?;
        metadata::migrate()?;
        assert_eq!(metadata::sql("SELECT version FROM schema_version;")?.trim(), "3");
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn unknown_schema_is_rejected_without_creating_source_or_queue_tables() -> Result<()> {
    Operation::new(30).enter(|| {
        metadata::sql("CREATE SCHEMA git_rs; CREATE TABLE git_rs.schema_version(version integer PRIMARY KEY); INSERT INTO git_rs.schema_version VALUES(99);")?;
        let error = metadata::migrate().expect_err("unknown schema must remain untouched");
        assert!(error.to_string().contains("SQLSTATE P0001"), "{error}");
        assert_eq!(metadata::sql("SELECT version FROM git_rs.schema_version;")?.trim(), "99");
        assert_eq!(metadata::sql("SELECT count(*) FROM pg_tables WHERE schemaname='git_rs';")?.trim(), "1");
        Ok(())
    })
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database"]
fn owner_enqueue_and_cancelled_wait_are_independent_of_worker_authority() -> Result<()> {
    Operation::new(30).enter(|| {
        metadata::migrate()?;
        metadata::create("queue/source", "alice")?;
        metadata::grant("queue/source", "alice", "bob", "reader", b"refs/")?;
        assert!(queue::request_cleanup("queue/source", "bob").is_err());
        assert_eq!(metadata::sql("SELECT count(*) FROM maintenance_jobs;")?.trim(), "0");
        let request = Operation::new(10);
        let queued = request.enter(|| queue::request_cleanup("queue/source", "alice"))?;
        assert_eq!(queued.state, "queued");
        request.cancel();
        assert!(request.enter(|| queue::wait(&queued.id, 300)).is_err());
        assert_eq!(queue::status(&queued.id)?.state, "queued");
        assert_eq!(queue::wait(&queued.id, 0)?.state, "queued");
        assert_eq!(metadata::sql("SELECT fence,owner_identity IS NULL,active_job_id IS NULL FROM maintenance_leadership;")?.trim(), "0\tt\tt");
        assert_eq!(metadata::sql("SELECT count(*) FROM retired_objects;")?.trim(), "0");
        Ok(())
    })
}

struct LockedRepository {
    child: Child,
    reader: Option<thread::JoinHandle<()>>,
}

impl LockedRepository {
    fn acquire(repo: &str) -> Result<Self> {
        let child = Command::new("psql")
            .args(["-X", "-qAt", "-v", "ON_ERROR_STOP=1"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut lock = Self {
            child,
            reader: None,
        };
        let output = lock.child.stdout.take().expect("piped output");
        let (sent, ready) = mpsc::sync_channel(1);
        lock.reader = Some(thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(output).read_line(&mut line).map(|_| line);
            let _sent = sent.send(result);
        }));
        let input = lock.child.stdin.as_mut().expect("piped input");
        writeln!(
            input,
            "BEGIN; DO $$ BEGIN PERFORM 1 FROM git_rs.repositories WHERE id={}::uuid FOR UPDATE; END $$; SELECT 'locked';",
            text(repo)
        )?;
        input.flush()?;
        assert_eq!(
            ready.recv_timeout(Duration::from_secs(5))??.trim(),
            "locked"
        );
        Ok(lock)
    }
}

impl Drop for LockedRepository {
    fn drop(&mut self) {
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _joined = reader.join();
        }
    }
}

#[test]
#[ignore = "requires a fresh exclusively owned PostgreSQL database and external psql"]
fn leadership_expiry_while_waiting_for_repository_lock_cannot_finish_a_live_job() -> Result<()> {
    Operation::new(30).enter(|| {
        metadata::migrate()?;
        metadata::create("fencing/source", "alice")?;
        let repo = metadata::snapshot("fencing/source", "alice", true)?.id;
        let campaign = git_rs::scratch::identifier()?;
        let token = git_rs::scratch::identifier()?;
        let fence = metadata::sql(&format!("SELECT maintenance_acquire('synthetic-owner',{}::uuid,30);", text(&campaign)))?;
        let job = metadata::sql(&format!("SELECT maintenance_enqueue({}::uuid,'retire_gc','lock-wait',''::bytea);", text(&repo)))?;
        let args = format!("'synthetic-owner',{}::uuid,{}", text(&campaign), fence.trim());
        metadata::sql(&format!("SELECT id FROM maintenance_claim({args},{}::uuid,20);", text(&token)))?;
        let lock = LockedRepository::acquire(&repo)?;
        metadata::sql("UPDATE maintenance_leadership SET lease_until=clock_timestamp()+interval '2 seconds';")?;
        let query = format!("BEGIN; SET LOCAL synchronous_commit=on; /* late-finish-contract */ SELECT maintenance_finish({args},{}::uuid,{}::uuid,1,'succeeded',NULL,NULL,0); COMMIT;", text(job.trim()), text(&token));
        let finish = thread::spawn(move || Operation::new(10).enter(|| metadata::sql(&query)));
        let waiting = (|| -> Result<()> {
            let until = Instant::now() + Duration::from_secs(4);
            while metadata::sql("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE '%late-finish-contract%';")?.trim() != "1" {
                assert!(Instant::now() < until, "finish did not reach the actual repository lock");
                thread::sleep(Duration::from_millis(10));
            }
            assert_eq!(metadata::sql("SELECT lease_until>clock_timestamp() FROM maintenance_leadership;")?.trim(), "t");
            while metadata::sql("SELECT lease_until<=clock_timestamp() FROM maintenance_leadership;")?.trim() != "t" {
                assert!(Instant::now() < until, "DB-clock authority expiry was not observed");
                thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        })();
        drop(lock);
        let result = finish.join().expect("finish worker panicked");
        waiting?;
        let error = result.expect_err("a formerly valid leader must recheck expiry after the lock wait");
        assert!(error.to_string().contains("SQLSTATE P0001"), "{error}");
        assert_eq!(metadata::sql("SELECT state FROM maintenance_jobs;")?.trim(), "running");
        assert_eq!(metadata::sql("SELECT count(*) FROM maintenance_job_results;")?.trim(), "0");
        Ok(())
    })
}
