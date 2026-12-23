#!/usr/bin/env python3
"""Real elected source-worker faults over prebuilt Git-free containers.

The external supervisor owns aggregate limits and independent cleanup. Workers
contend for the PostgreSQL fence in a disposable source database.
"""
import argparse
from contextlib import closing, nullcontext
import json
import os
from pathlib import Path
import random
import re
import subprocess
import sys
import time
import uuid
from urllib.parse import quote
from xml.etree import ElementTree

from failures import CommitGateway, FaultGateway
from integration import Fixture, ROOT, command, metric_value, raw_push


def until(check, description, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("timed out: " + description)


def worker(f, name, **overrides):
    environment = {**f.env, "GIT_RS_POD_UID": "fixture-" + uuid.uuid4().hex, **overrides}
    path = f.base / (name + ".log")
    log = path.open("xb")
    f.logs.append(log)
    process = f.spawn(["maintenance", "--scratch", str(f.server / name),
                       "--health", "127.0.0.1:0"], env=environment, log=log)

    def listening():
        assert process.poll() is None, path.read_text()
        return re.search(r"health 127.0.0.1:(\d+)", path.read_text())

    f.health_ports[name] = int(until(listening, "maintenance health listener", 20).group(1))
    return process, environment["GIT_RS_POD_UID"]


def stop(process):
    if process.poll() is None:
        process.terminate()
    try:
        assert process.wait(timeout=35) == 0, "maintenance worker did not exit gracefully"
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)
        raise AssertionError("elected worker did not drain within the fixture stop bound")


def live_leader(f, pod):
    row = f.sql("SELECT fence,owner_identity,campaign_id FROM git_rs.maintenance_leadership "
                "WHERE name='source' AND lease_until>clock_timestamp()")
    if row:
        fence, owner, campaign = row.split("|")
        uid, _, instance = owner.partition("/")
        assert instance and campaign, "PostgreSQL owner must identify a specific process and campaign"
        if uid == pod:
            return int(fence), owner, campaign


def leadership_lifecycle(f):
    """An unconfirmed renewal must revoke local authority even if PostgreSQL committed it."""
    with closing(CommitGateway(int(f.env["PGPORT"]))) as proxy:
        process, pod = worker(f, "uncertain-renewal", PGPORT=str(proxy.server_address[1]),
                              GIT_RS_MAINTENANCE_SCAN_SECONDS="1")
        try:
            until(lambda: f.health("uncertain-renewal", "/leaderz")[0] == 200, "first local authority", 20)
            initial = live_leader(f, pod)
            assert initial
            proxy.arm("after", operation=b"SELECT maintenance_renew(")
            assert proxy.dropped.wait(15), "renewal COMMIT was not intercepted"
            until(lambda: f.health("uncertain-renewal", "/leaderz")[0] == 503
                  and f.health("uncertain-renewal", "/readyz")[0] == 200,
                  "lost authority followed by healthy standby", 12)
            assert live_leader(f, pod) == initial, "local loss must precede committed PostgreSQL expiry"
        finally:
            stop(process)

    # A restarted process in the very same pod must not inherit its authority.
    process, _ = worker(f, "restarted", GIT_RS_POD_UID=pod, GIT_RS_MAINTENANCE_SCAN_SECONDS="1")
    try:
        until(lambda: f.health("restarted", "/leaderz")[0] == 200, "same-pod restart takeover", 40)
        fence, owner, campaign = live_leader(f, pod)
        assert fence > initial[0] and owner != initial[1] and campaign != initial[2]
    finally:
        stop(process)
    # No repositories or jobs exist yet. Idle shutdown must actually release
    # the row, not just wait out its TTL, and the fence must never be reset.
    assert f.sql("SELECT fence FROM git_rs.maintenance_leadership WHERE name='source' "
                 "AND owner_identity IS NULL AND campaign_id IS NULL AND lease_until IS NULL") == str(fence)
    f.results["maintenance_leadership"] = {"unknown_renewal_revoked": True, "restart_fence": fence,
                                           "idle_shutdown_released": True}


def catalog_objects(f, label, slug="maintenance/source"):
    directory = f.base / label
    directory.mkdir(mode=0o700)
    rows = f.sql("SELECT native_hash,pack_key,idx_key FROM git_rs.packs WHERE repo_id="
                 f"(SELECT id FROM git_rs.repositories WHERE slug='{slug}') ORDER BY native_hash")
    objects = set()
    for row in rows.splitlines():
        identity, pack, index = row.split("|")
        for key, extension in ((pack, ".pack"), (index, ".idx")):
            body = f.s3("GET", key).stdout
            assert len(body) < 1024 * 1024, "keep the external physical-object oracle small"
            path = directory / ("pack-" + identity + extension)
            path.write_bytes(body)
            path.chmod(0o600)
        result = f.git(directory, "verify-pack", "-v", directory / ("pack-" + identity + ".idx")).stdout
        for line in result.splitlines():
            fields = line.split()
            if fields and len(fields[0]) == 40 and all(byte in b"0123456789abcdef" for byte in fields[0]):
                objects.add(fields[0])
    return objects


def pending_uploads(f, repo, *, prefix=None):
    prefix = prefix or f"repos/{repo}/operations/"
    assert prefix.startswith(f"repos/{repo}/operations/")
    response = f.s3("GET", "?uploads&max-uploads=4&prefix=" +
                    quote(prefix, safe="/")).stdout
    assert len(response) <= 16384, "synthetic multipart listing exceeded its bound"
    listing = ElementTree.fromstring(response)
    assert listing.findtext("{*}IsTruncated") == "false", "multipart oracle must observe the complete small inventory"
    return {(item.findtext("{*}Key"), item.findtext("{*}UploadId"))
            for item in listing.findall("{*}Upload")}


def multipart_faults(f):
    print("multipart crash outcomes, embedded errors and retired-upload reconciliation", flush=True)
    slug = "maintenance/multipart"
    f.cli("create", slug, "alice")
    source = f.base / "multipart-source"
    f.git(f.base, "init", "--initial-branch=main", source)
    f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"] = "large-bootstrap-v1"
    try:
        _, port = f.start("multipart-bootstrap")
    finally:
        del f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"]
    url = f"http://127.0.0.1:{port}/{slug}.git"
    for ordinal in range(8):
        if ordinal == 1:
            f.stop("multipart-bootstrap")
            _, port = f.start("multipart-publisher")
            url = f"http://127.0.0.1:{port}/{slug}.git"
        (source / "data.txt").write_text(f"multipart synthetic generation {ordinal}\n")
        f.git(source, "add", ".")
        f.git(source, "commit", "-qm", f"Multipart generation {ordinal}")
        f.git(source, "push", url, "main")
    repo = f.sql("SELECT id FROM git_rs.repositories WHERE slug='maintenance/multipart'")
    # Independent of the application's lookup view: the same original proof
    # must remain usable in the new epoch, never move to the replacement pack.
    def proof():
        return f.sql(f"""
            SELECT c.pack_key,c.operation_id,c.pack_digest,c.idx_digest
            FROM git_rs.receive_closed_packs c JOIN git_rs.packs p USING(pack_key)
            JOIN git_rs.operations o ON (o.id,o.repo_id,o.generation)=(p.operation_id,p.repo_id,p.generation)
            JOIN git_rs.repositories r ON r.id=p.repo_id
            WHERE r.id='{repo}' AND c.storage_epoch=r.storage_epoch AND c.validator=1 AND c.entries=3
              AND (c.operation_id,c.native_hash,c.idx_key,c.pack_digest,c.idx_digest,c.pack_size,c.idx_size)
                = (p.operation_id,p.native_hash,p.idx_key,p.pack_digest,p.idx_digest,p.pack_size,p.idx_size)
        """)
    original = proof()
    assert len(original.splitlines()) == 1
    job = f.sql(f"SELECT id FROM git_rs.maintenance_jobs WHERE repo_id='{repo}' AND kind='compact'")
    assert len(job.splitlines()) == 1
    f.sql(f"UPDATE git_rs.maintenance_jobs SET priority=100 WHERE id='{job}'")
    catalog = f.sql(f"SELECT native_hash,pack_key,idx_key FROM git_rs.packs WHERE repo_id='{repo}' ORDER BY native_hash")
    advertised = f.git(source, "ls-remote", url).stdout
    physical = catalog_objects(f, "multipart-before", slug)
    foreign_key = f"repos/{repo}/operations/{uuid.uuid4()}/unretired.pack"
    gateway = None
    foreign_upload = None
    foreign_started = False
    try:
        gateway = FaultGateway(f.env["GIT_RS_S3_ENDPOINT"])
        foreign_started = True
        initiated = f.s3("POST", foreign_key + "?uploads").stdout
        assert len(initiated) <= 16384
        foreign_upload = ElementTree.fromstring(initiated).findtext("{*}UploadId")
        assert foreign_upload

        output_keys = []
        unknown_uploads = set()
        for generation, mode in enumerate(("unknown-multipart-init", "multipart-complete-error", "unknown-idx-complete"), 1):
            until(lambda: f.sql(f"SELECT available_at<=clock_timestamp() FROM git_rs.maintenance_jobs WHERE id='{job}'") == "t",
                  "actual multipart retry backoff", 30)
            gateway.arm(mode)
            f.maintenance_once("multipart-fault-" + str(generation), GIT_RS_S3_ENDPOINT=gateway.endpoint)
            assert gateway.reached.is_set(), (mode, "actual multipart boundary was not reached")
            state = f.sql(f"SELECT state,attempts,claim_generation,error_code FROM git_rs.maintenance_jobs WHERE id='{job}'")
            assert state == f"retry|{generation}|{generation}|worker_failed", (mode, state)
            token = f.sql(f"SELECT owner_token FROM git_rs.maintenance_job_results WHERE job_id='{job}' AND claim_generation={generation} AND outcome='retry'")
            keys = f.sql(f"SELECT object_key FROM git_rs.staged_objects WHERE repo_id='{repo}' AND operation_id='{token}' AND state='planned' ORDER BY object_key").splitlines()
            assert len(keys) == 2, (mode, keys)
            output_keys.extend(keys)
            assert f.sql(f"SELECT count(*) FROM git_rs.maintenance_operations WHERE job_id='{job}'") == "0"
            assert f.sql(f"SELECT native_hash,pack_key,idx_key FROM git_rs.packs WHERE repo_id='{repo}' ORDER BY native_hash") == catalog
            assert f.git(source, "ls-remote", url).stdout == advertised
            if mode == "unknown-multipart-init":
                unknown_uploads = pending_uploads(f, repo) - {(foreign_key, foreign_upload)}
                assert len(unknown_uploads) == 1 and next(iter(unknown_uploads))[0] in keys
            elif mode == "unknown-idx-complete":
                assert all(f.s3("HEAD", key).stdout == b"200" for key in keys), "unknown Complete must retain both actual object intents"
        gateway.reset()
        until(lambda: f.sql(f"SELECT available_at<=clock_timestamp() FROM git_rs.maintenance_jobs WHERE id='{job}'") == "t",
              "final multipart retry backoff", 30)
        f.maintenance_once("multipart-recovery", GIT_RS_S3_ENDPOINT=gateway.endpoint)
        assert f.sql(f"SELECT state,attempts,claim_generation FROM git_rs.maintenance_jobs WHERE id='{job}'") == "succeeded|4|4"
        assert f.sql(f"SELECT count(*) FROM git_rs.maintenance_operations WHERE job_id='{job}'") == "1"
        assert f.sql(f"SELECT count(*) FROM git_rs.packs WHERE repo_id='{repo}'") == "2"
        assert proof() == original
        assert catalog_objects(f, "multipart-after", slug) == physical
        f.git(source, "clone", "--mirror", url, f.base / "multipart-restored.git")
        f.git(f.base / "multipart-restored.git", "fsck", "--strict", "--full")
        f.cleanup(slug)
        assert pending_uploads(f, repo) == {(foreign_key, foreign_upload)}, "GC must abort retired unknown uploads and preserve unretired identities"
        assert all(f.s3("HEAD", key, ok=False).stdout == b"404" for key in output_keys)
        assert int(f.sql(f"SELECT count(*) FROM git_rs.retired_objects WHERE repo_id='{repo}' AND reason='orphan-intent'")) == len(output_keys)
        assert int(f.sql(f"SELECT storage_epoch FROM git_rs.repositories WHERE id='{repo}'")) >= 2
        assert proof() == original
        f.git(source, "commit", "--allow-empty", "-qm", "ordinary update after maintenance")
        f.git(source, "push", url, "main")
        f.results["multipart_crash_reconciliation"] = {"faults": 3, "durable_planned_keys": len(output_keys),
            "unknown_uploads_reclaimed": len(unknown_uploads), "unretired_upload_preserved": True,
            "successful_exact_attempt": 4, "all_catalog_objects_preserved": len(physical)}
    finally:
        original, failures = sys.exception(), []
        try:
            if foreign_started:
                # A lost Init response still leaves an upload owned by this
                # exact synthetic key. Discover its identity before cleanup.
                uploads = {(foreign_key, foreign_upload)} if foreign_upload else pending_uploads(
                    f, repo, prefix=foreign_key)
                for key, upload in uploads:
                    assert key == foreign_key and upload, "multipart cleanup escaped its owned key"
                    f.s3("DELETE", key + "?uploadId=" + quote(upload, safe=""))
        except BaseException as error:
            failures.append(error)
        if gateway is not None:
            try:
                gateway.close()
            except BaseException as error:
                failures.append(error)
        if failures:
            if original is not None:
                original.add_note("Multipart fixture cleanup also failed: " + "; ".join(
                    str(error)[:1024] for error in failures))
            elif len(failures) == 1:
                raise failures[0]
            else:
                raise BaseExceptionGroup("Multipart fixture cleanup failed", failures)


def partial_swap(f):
    """Keep the original large pack byte-for-byte, including through a cold clone."""
    slug = "maintenance/tiers"
    f.cli("create", slug, "alice")
    source = f.base / "tiers"
    f.git(f.base, "init", "--initial-branch=main", source)
    _, port = f.start("tiers-publisher")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    (source / "cold").write_bytes(random.Random(99).randbytes(5 << 20))
    (source / "shared").write_text("duplicate across selected and retained packs\n")
    f.git(source, "add", ".")
    f.git(source, "commit", "-qm", "Cold base")
    f.git(source, "push", url, "main")
    repo = f.sql(f"SELECT id FROM git_rs.repositories WHERE slug='{slug}'")
    cold = f"SELECT pack_key,idx_key,pack_digest,idx_digest FROM git_rs.packs WHERE repo_id='{repo}' AND pack_size>4194304"
    initial = f.sql(cold)
    assert initial and len(initial.splitlines()) == 1
    for ordinal in range(7):
        (source / "hot").write_text(f"small update {ordinal}\n")
        f.git(source, "add", ".")
        f.git(source, "commit", "-qm", f"Update {ordinal}")
        f.git(source, "push", url, "main")
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    hidden = command(["git", "-C", source, "hash-object", "-w", "--stdin"], env=f.env,
                     data=b"unreachable object in a selected pack\n").stdout.strip()
    shared = f.git(source, "rev-parse", "HEAD:shared").stdout.strip()
    pack = command(["git", "-C", source, "pack-objects", "--stdout"], env=f.env,
                   data=hidden + b"\n" + shared + b"\n").stdout
    assert b"ok refs/heads/carrier" in raw_push(port, tip, [b"refs/heads/carrier"], pack=pack, slug=slug)
    count = f"SELECT count(*) FROM git_rs.packs WHERE repo_id='{repo}'"
    assert f.sql(count) == "9"
    before = f.git(source, "ls-remote", url).stdout
    f.stop("tiers-publisher")
    f.sql(f"UPDATE git_rs.maintenance_jobs SET priority=100 WHERE repo_id='{repo}' AND kind='compact' "
          f"AND payload=convert_to((SELECT generation::text FROM git_rs.repositories WHERE id='{repo}'),'UTF8')")
    process, _ = worker(f, "tier-worker")
    try:
        until(lambda: f.sql(count) == "2", "partial compaction")
    finally:
        stop(process)
    assert f.sql(cold) == initial
    assert f.sql(f"SELECT count(*) FROM git_rs.full_object_catalog WHERE repo_id='{repo}'") == "2"
    assert f.sql(f"SELECT count(*) FROM git_rs.retired_objects WHERE repo_id='{repo}' AND reason='compaction'") == "16"
    assert f.sql(f"SET search_path=git_rs,pg_catalog; SELECT count(*) FROM git_rs.receive_tips t JOIN git_rs.receive_tip_catalog c USING(repo_id) "
                 f"JOIN git_rs.repositories r ON r.id=t.repo_id WHERE r.id='{repo}' AND r.storage_epoch=c.storage_epoch "
                 f"AND c.manifest=git_rs.maintenance_catalog_manifest(r.id)") == "8"
    hot = f.sql(f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id='{repo}' AND pack_size<=4194304")
    pack_key, idx_key = hot.split("|")
    for key, suffix in ((pack_key, "pack"), (idx_key, "idx")):
        (source / f"retained.{suffix}").write_bytes(f.s3("GET", key).stdout)
    inventory = f.git(source, "verify-pack", "-v", source / "retained.idx").stdout
    assert hidden in inventory and shared not in inventory
    _, port = f.start("tiers-reader")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    assert f.git(source, "ls-remote", url).stdout == before
    mirror = f.base / "tiers-mirror.git"
    f.git(source, "clone", "--mirror", url, mirror)
    f.git(mirror, "fsck", "--strict", "--full")
    f.git(source, "commit", "--allow-empty", "-qm", "After swap")
    f.git(source, "push", url, "main")
    f.stop("tiers-reader")
    f.results["partial_swap_cold_pack_and_unreachable_object"] = True


def duplicate_groups(f):
    """Two tiers covered by the same cold pack both produce the empty pack."""
    slug = "maintenance/duplicates"
    f.cli("create", slug, "alice")
    repo = f.sql(f"SELECT id FROM git_rs.repositories WHERE slug='{slug}'")
    source = f.base / "duplicates"
    f.git(f.base, "init", "-b", "main", source)
    for i in range(16):
        (source / f"file-{i}").write_bytes(random.Random(i).randbytes(64 if i < 8 else 600 << 10))
    f.git(source, "add", ".")
    f.git(source, "commit", "-qm", "Cold base")
    _, port = f.start("duplicates-publisher")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    f.git(source, "push", url, "main")
    cold = f"SELECT pack_key FROM git_rs.packs WHERE repo_id='{repo}' AND pack_size>4194304"
    original = f.sql(cold)
    assert original
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    for i in range(16):
        blob = f.git(source, "rev-parse", f"HEAD:file-{i}").stdout
        pack = command(["git", "-C", source, "pack-objects", "--stdout"], env=f.env, data=blob).stdout
        name = f"refs/heads/copy-{i}".encode()
        assert b"ok " + name in raw_push(port, tip, [name], pack=pack, slug=slug)
    before = f.git(source, "ls-remote", url).stdout
    f.stop("duplicates-publisher")
    count = f"SELECT count(*) FROM git_rs.packs WHERE repo_id='{repo}'"
    assert f.sql(count) == "17"
    f.sql(f"UPDATE git_rs.maintenance_jobs SET priority=100 WHERE repo_id='{repo}' AND kind='compact' "
          f"AND payload=convert_to((SELECT generation::text FROM git_rs.repositories WHERE id='{repo}'),'UTF8')")
    process, _ = worker(f, "duplicates-worker")
    try:
        until(lambda: int(f.sql(count)) <= 3, "two compactions of duplicate groups")
    finally:
        stop(process)
    assert f.sql(cold) == original
    assert f.sql(count + " AND pack_size=32") == "1"
    assert f.sql(f"SELECT count(*) FROM git_rs.staged_objects WHERE repo_id='{repo}'") == "0"
    _, port = f.start("duplicates-reader")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    assert f.git(source, "ls-remote", url).stdout == before
    mirror = f.base / "duplicates-mirror.git"
    f.git(source, "clone", "--mirror", url, mirror)
    f.git(mirror, "fsck", "--strict", "--full")
    f.stop("duplicates-reader")
    f.results["duplicate_compaction_groups"] = True


def exercise(f):
    f.cli("migrate")
    leadership_lifecycle(f)
    slug = "maintenance/source"
    f.cli("create", slug, "alice")
    source = f.base / "source"
    f.git(f.base, "init", "--initial-branch=main", source)
    _, port = f.start("publisher")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    for ordinal in range(7):
        (source / "data.txt").write_text(f"synthetic generation {ordinal}\n")
        f.git(source, "add", ".")
        f.git(source, "commit", "-qm", f"Synthetic generation {ordinal}")
        f.git(source, "push", url, "main")
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    hidden = command(["git", "-C", source, "hash-object", "-w", "--stdin"], env=f.env,
                     data=b"unreachable physical object retained through compaction\n").stdout.strip()
    pack = command(["git", "-C", source, "pack-objects", "--stdout"], env=f.env, data=hidden + b"\n").stdout
    assert b"ok refs/heads/carrier" in raw_push(port, tip, [b"refs/heads/carrier"], pack=pack, slug=slug)
    before = f.git(source, "ls-remote", url).stdout
    physical = catalog_objects(f, "before-compaction")
    assert hidden in physical
    job = f.sql("SELECT id FROM git_rs.maintenance_jobs WHERE kind='compact' AND state='queued'")
    assert job and len(job.splitlines()) == 1

    gateway = FaultGateway(f.env["GIT_RS_S3_ENDPOINT"])
    proxy = None
    old = successor = None
    paused = False
    try:
        proxy = CommitGateway(int(f.env["PGPORT"]))
        gateway.arm("pause-get")
        proxy.arm("after", operation=b"SELECT maintenance_acquire(")
        # A nonempty one-row page must commit its cursor even when just the
        # final scanner write costs more than the soft processing budget.
        f.cli("create", "maintenance/scan-tail", "alice")
        first = f.sql("SELECT id FROM git_rs.repositories ORDER BY id LIMIT 1")
        until(lambda: f.sql("SELECT next_scan_at<=clock_timestamp() FROM git_rs.maintenance_scanner "
                            "WHERE name='source'") == "t", "next source scan due", 5)
        f.sql("CREATE FUNCTION git_rs.delay_cursor() RETURNS trigger LANGUAGE plpgsql AS $$ "
              "BEGIN PERFORM pg_sleep(0.03); RETURN NEW; END $$; "
              "CREATE TRIGGER delay_cursor BEFORE UPDATE ON git_rs.maintenance_scanner "
              "FOR EACH ROW EXECUTE FUNCTION git_rs.delay_cursor()")
        try:
            old, old_pod = worker(f, "old-worker", GIT_RS_S3_ENDPOINT=gateway.endpoint,
                                  PGPORT=str(proxy.server_address[1]), GIT_RS_MAINTENANCE_SCAN_BATCH="1",
                                  GIT_RS_MAINTENANCE_SCAN_BUDGET_MILLIS="1")
            assert gateway.reached.wait(30), "compaction did not acquire its source and reach GET"
            assert f.sql("SELECT repository_cursor FROM git_rs.maintenance_scanner WHERE name='source'") == first
        finally:
            f.sql("DROP TRIGGER delay_cursor ON git_rs.maintenance_scanner; DROP FUNCTION git_rs.delay_cursor()")
        assert proxy.dropped.is_set(), "leadership acquisition COMMIT response was not intercepted"
        state = f.sql("SELECT claim_generation,leader_fence FROM git_rs.maintenance_jobs WHERE id='" + job + "'").split("|")
        generation, fence = map(int, state)
        assert generation == 1 and live_leader(f, old_pod)[0] == fence
        assert f.health("old-worker", "/leaderz")[0] == 200
        assert int(f.sql("SELECT confirmations FROM git_rs.maintenance_leadership WHERE name='source'")) >= 1
        assert f.sql("SELECT count(*) FROM git_rs.maintenance_jobs WHERE state='running'") == "1"
        old.state()  # Validate the exact immutable ID and owner before freezing.
        command(["docker", "pause", old.identifier])
        paused = True
        # The process is now stopped at the observed GET. Release the proxy so
        # takeover tests the expired process, not the proxy's 30-second gate.
        gateway.reset()
        successor, new_pod = worker(f, "successor-worker", GIT_RS_S3_ENDPOINT=gateway.endpoint)

        successor_fence, successor_owner, _ = until(lambda: live_leader(f, new_pod), "PostgreSQL takeover")
        assert successor_fence > fence
        until(lambda: f.health("successor-worker", "/leaderz")[0] == 200, "successor local authority")
        assert f.sql("SELECT count(*) FROM git_rs.maintenance_operations WHERE job_id='" + job + "' AND leader_fence=" + str(fence)) == "0"
        old.state()
        command(["docker", "unpause", old.identifier])
        paused = False
        gateway.reset()
        until(lambda: f.sql("SELECT state FROM git_rs.maintenance_jobs WHERE id='" + job + "'") == "succeeded",
              "successor compaction confirmation")
        until(lambda: f.health("old-worker", "/leaderz")[0] == 503
              and f.health("old-worker", "/readyz")[0] == 200
              and metric_value(f.health("old-worker", "/metrics")[1], "git_rs_maintenance_active_jobs") == 0,
              "expired worker drained and returned to standby")
        assert f.sql(f"SELECT leader_fence FROM git_rs.maintenance_operations WHERE job_id='{job}'") == str(successor_fence)
        assert int(f.sql("SELECT claim_generation FROM git_rs.maintenance_jobs WHERE id='" + job + "'")) > generation
        assert f.sql("SELECT count(*) FROM git_rs.packs WHERE repo_id=(SELECT id FROM git_rs.repositories WHERE slug='maintenance/source')") == "1"
        assert catalog_objects(f, "after-compaction") == physical, "compaction must preserve every physical catalog object"
        assert f.git(source, "ls-remote", url).stdout == before
        mirror = f.base / "mirror.git"
        f.git(source, "clone", "--mirror", url, mirror)
        f.git(mirror, "fsck", "--strict", "--full")
        assert f.cli("history", slug, "alice", "--ref", "refs/heads/main").stdout == f.git(source, "rev-list", "--topo-order", "main").stdout
        f.cli("grant", slug, "alice", "bob", "reader", "refs/")
        assert f.cli("cleanup", slug, "bob", ok=False).returncode
        holder = f"{successor_fence}|{successor_owner}"
        requested = f.cli("cleanup", slug, "alice").stdout.decode().rstrip("\n").split("\t")
        assert len(requested) == 3 and requested[1] == "queued"
        until(lambda: f.sql("SELECT state FROM git_rs.maintenance_jobs WHERE id='" + requested[0] + "'") == "succeeded",
              "owner enqueue while deployment leader is running")
        assert f.sql("SELECT fence,owner_identity FROM git_rs.maintenance_leadership WHERE name='source'") == holder
        f.results["source_worker_takeover"] = {"unknown_acquire_commit_confirmed": True,
            "paused_owner": old_pod, "successor": new_pod, "old_attempt_did_not_publish": True,
            "all_catalog_objects_preserved": len(physical), "native_clone_fsck": True,
            "owner_enqueue_without_election": True}
    finally:
        original, failures = sys.exception(), []
        try:
            if paused:
                old.state()
                command(["docker", "unpause", old.identifier])
        except BaseException as error:
            failures.append(error)
        gateway.reset()
        for process in (old, successor):
            if process is not None:
                try:
                    stop(process)
                except BaseException as error:
                    failures.append(error)
        for resource in (proxy, gateway):
            if resource is not None:
                try:
                    resource.close()
                except BaseException as error:
                    failures.append(error)
        if failures:
            if original is not None:
                original.add_note("Maintenance fixture cleanup also failed: " + "; ".join(
                    str(error)[:1024] for error in failures))
            elif len(failures) == 1:
                raise failures[0]
            else:
                raise BaseExceptionGroup("Maintenance fixture cleanup failed", failures)

    queued = f.cli("cleanup", slug, "alice", "--wait", "1").stdout.decode().rstrip("\n").split("\t")
    assert queued[1:] == ["queued", ""], "a disabled worker cannot report deletion success"
    assert f.sql("SELECT state FROM git_rs.maintenance_jobs WHERE id='" + queued[0] + "'") == "queued"
    jobs = "SELECT id FROM git_rs.maintenance_jobs ORDER BY id"
    before = set(f.sql(jobs).splitlines())
    for args in [("--wait", "0"), ("--wait", "301"), ("--wait", "abc"), ("--wait",)]:
        assert f.cli("cleanup", slug, "alice", *args, ok=False).returncode
    assert set(f.sql(jobs).splitlines()) == before, "invalid waits must not enqueue"
    short = dict(f.env, GIT_RS_OPERATION_SECONDS="2")
    receipt = f.cli("cleanup", slug, "alice", "--wait", "3", env=short).stdout.decode().rstrip("\n").split("\t")
    assert receipt[1:] == ["queued", ""] and receipt[0] not in before
    assert set(f.sql(jobs).splitlines()) == before | {receipt[0]}, "lost or duplicated durable receipt"
    f.results["requester_wait_does_not_cancel_durable_job"] = True
    multipart_faults(f)
    partial_swap(f)
    duplicate_groups(f)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provision", action="store_true")
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/git-rs")
    parser.add_argument("--runtime-image", default=os.environ.get("GIT_RS_TEST_RUNTIME_IMAGE"))
    parser.add_argument("--revision", default=os.environ.get("GIT_RS_TEST_REVISION"))
    parser.add_argument("--fixture-dir", type=Path)
    args = parser.parse_args()
    assert args.runtime_image and args.revision and args.provision
    local = ROOT / ".local"
    local.mkdir(mode=0o700, exist_ok=True)
    if args.fixture_dir:
        args.fixture_dir.mkdir(mode=0o700)
        context = nullcontext(str(args.fixture_dir))
    else:
        import tempfile
        context = tempfile.TemporaryDirectory(prefix="maintenance-", dir=local)
    with context as directory:
        fixture = Fixture(Path(directory), args.binary, runtime_image=args.runtime_image, revision=args.revision)
        try:
            fixture.setup(True)
            exercise(fixture)
            fixture.results["status"] = "passed"
        finally:
            try:
                fixture.close()
            finally:
                (Path(directory) / "report.json").write_text(json.dumps(fixture.results, indent=2) + "\n")


if __name__ == "__main__":
    main()
