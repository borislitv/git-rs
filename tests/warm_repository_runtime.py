#!/usr/bin/env python3
"""Real persistent worker, default >1000 threshold, two branches and real HTTP pushes."""
from contextlib import contextmanager
import os
import re
import signal
import subprocess
import time
from urllib.parse import quote_from_bytes

from warm_reconcile_runtime import (
    BODY_KIND, BRANCH, Fixture, MAP_KIND, SLUG, complete_http, eventually, fixture_parser, http, parse_key, require, run,
)

HOT = (b"hot", b"nested/file with spaces")
BORDER = b"border"


class Repository(Fixture):
    oracle_config = ()

    def __init__(self, args):
        super().__init__(args)
        self.slug = "/" if args.root_repository else SLUG
        self.path_prefix = "" if args.root_repository else f"/{SLUG}.git"

    def setup(self):
        marker = "SELECT shobj_description(oid,'pg_database') FROM pg_database WHERE datname=current_database()"
        require(all(self.sql(env, marker) == self.owner_tag for env in (self.source, self.cache)), "fixture markers")
        require(self.admin("SELECT to_regnamespace('git_rs') IS NULL") == "t"
                and self.cache_sql("SELECT to_regnamespace('git_rs_cache') IS NULL") == "t", "fresh schemas required")
        require(run([self.git, "--version"], self.base, "native version").strip() == b"git version 2.56.0",
                "expected independent Git 2.56.0")
        for _ in range(2):
            run([self.cli, "init-source", self.login, self.slug, "alice"], self.source, "initialize source")
            run([self.cli, "init-cache"], self.foreground, "initialize cache")
            run([self.cli, "schema-ready"], self.foreground, "read-only startup check")
        self.admin(f"INSERT INTO git_rs.repositories(id,slug) VALUES('{self.repo}','{self.slug}');"
                   "INSERT INTO git_rs.acl_subjects(id,kind) VALUES('writer','service');"
                   f"INSERT INTO git_rs.acl_grants(repo_id,principal,role) VALUES('{self.repo}','writer','owner');")
        self.grant("alice", "reader")
        require(self.admin("SELECT count(*) FROM git_rs.warm_targets") == "0", "no path slots")
        require(self.sql(self.reader, "SELECT NOT has_table_privilege('git_rs.refs','SELECT,UPDATE') "
                         "AND NOT has_table_privilege('git_rs.warm_repositories','UPDATE')") == "t",
                "unexpected direct source privileges")

    @contextmanager
    def worker(self, log_name="warmer.log", census_only=False, shared=False):
        env = dict(self.foreground if shared else self.warmer,
                   GIT_RS_BLAME_RESOURCE_PROFILE="large-v1", GIT_RS_WARM_INTERVAL_SECONDS="3",
                   GIT_RS_WARM_JOB_SECONDS="120", GIT_RS_WARM_INITIAL_SECONDS="300")
        if shared:
            env["GIT_RS_WARM_INITIAL_LANES"] = "2"
        if census_only:
            env["GIT_RS_WARM_MIN_COMMITS"] = "2000"
        with (self.directory / log_name).open("xb") as log, subprocess.Popen(
                [self.cli, "warm-repository"], env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log) as child:
            try:
                yield child
            finally:
                child.send_signal(signal.SIGCONT)
                child.terminate()
                child.wait(timeout=10)

    def stop_at(self, child, log_name, marker, seconds):
        # Both markers are synchronous stderr records. The shortest configured
        # pause is 1 s. Bound the age from *before* the previous EOF observation
        # through stop acknowledgement, not from when we noticed the line.
        deadline = time.monotonic() + seconds
        with (self.directory / log_name).open() as stream:
            since = time.monotonic()
            stream.seek(0, os.SEEK_END)
            while time.monotonic() < deadline:
                require(child.poll() is None, f"{log_name}: worker exited before stop")
                sampled = time.monotonic()
                for line in reversed(stream.readlines()):
                    match = re.match(marker, line)
                    if not match or not line.endswith("\n"):
                        continue
                    if time.monotonic() - since >= 0.8:
                        break  # Controller was delayed; wait for another boundary.
                    child.send_signal(signal.SIGSTOP)
                    stopped = eventually(lambda: os.waitid(os.P_PID, child.pid, os.WSTOPPED | os.WNOHANG),
                                         f"{log_name}: no stop acknowledgement", seconds=deadline - time.monotonic())
                    require(stopped.si_status == signal.SIGSTOP, "unexpected worker stop")
                    if time.monotonic() - since < 0.8 and self.holds_clear() and time.monotonic() < deadline:
                        return match
                    child.send_signal(signal.SIGCONT)
                    break
                since = sampled
                time.sleep(0.05)
        raise RuntimeError(f"{log_name}: no confirmed hold-free boundary")

    def history(self):
        self.checkout.mkdir()
        self.native("init", "--quiet", "--initial-branch=main")
        data = bytearray()
        for n in range(1, 1002):
            # All branches will share these commits. The nested file and a peer
            # change 1001 times; omitting the last edit leaves border at 1000.
            data += f"commit {BRANCH}\ncommitter Fixture <a@example.invalid> {946684800+n} +0000\ndata 1\nx\n".encode()
            for path in (*HOT, *((BORDER,) if n <= 1000 else ())):
                body = f"stable\n{n}\n".encode()
                data += b"M 100644 inline " + path + f"\ndata {len(body)}\n".encode() + body + b"\n"
            if n == 1:
                for i in range(32):
                    data += f"M 100644 inline nested-cold/{i}/cold\ndata 2\nx\n\n".encode()
            data += b"\n"
        run([self.git, "-C", self.checkout, "fast-import", "--quiet"], self.base, "synthetic history", data)
        self.native("reset", "--hard", "HEAD")

    def artifacts(self, tip, kind, scope=None):
        rows = self.cache_sql("SELECT encode(j.canonical,'hex'),d.payload FROM git_rs_cache.directory d "
                              "JOIN git_rs_cache.jobs j USING(namespace,key_hash) "
                              f"WHERE d.namespace='{self.namespace}' AND d.state='ready' AND "
                              "d.expires_at>clock_timestamp() AND "
                              f"position(convert_to('{kind}','UTF8') in j.canonical)>0")
        found = {}
        for line in rows.splitlines():
            wire, payload = line.split("|")
            _, fields, inputs = parse_key(wire, include_optional=True)
            start = inputs[1].hex()
            if fields[3] == kind.encode() and (tip is None or start == tip):
                if scope is None:
                    require(fields[0:2] == [self.repo.encode(), b"alice"], "wrong artifact scope")
                elif fields[0:2] != [scope.encode(), b"bob"]:
                    continue
                key = (start, inputs[2]) if tip is None else inputs[2]
                require(len(inputs[1]) == 20 and key not in found, "invalid or ambiguous artifact start/path")
                found[key] = payload
        return found

    def exact(self, listener, tip, path, expected):
        url = f"{self.path_prefix}/blame/{tip}?path={quote_from_bytes(path, safe='')}"
        require(complete_http(listener, url, 65536) == expected, "complete HTTP response != Git 2.56")

    def parity(self, listener, tip, paths):
        for path in paths:
            self.exact(listener, tip, path, self.oracle(tip, path))

    @staticmethod
    def revoked(metrics, listener, prefix, tip):
        def idle_hits():
            status, body = http(metrics, "/metrics")
            require(status == 200, "observer metrics unavailable during revocation")
            lines = body.splitlines()
            if b"git_rs_fixture_blame_admitted 0" not in lines:
                return None
            name = b"git_rs_fixture_body_hits_total "
            hits = [line.removeprefix(name) for line in lines if line.startswith(name)]
            require(len(hits) == 1 and hits[0].isdigit(), "missing or invalid body hit counter")
            return hits[0]

        before = eventually(idle_hits, "observer busy before revocation GET")
        require(complete_http(listener, f"{prefix}/blame/{tip}?path=hot", 0, denied=True) == b"",
                "revoked GET returned bytes")
        require(eventually(idle_hits, "revoked GET did not drain") == before, "revoked GET used a signed body")

    def pass_logged(self, expected):
        return expected in (self.directory / "warmer.log").read_text()

    def native_index(self, clone, expected):
        def git(*args):
            return run([self.git, "-C", clone, *args], self.base, "native indexed readback")

        git("config", "--local", "fetch.writeCommitGraph", "true")
        git("config", "--local", "commitGraph.changedPaths", "true")
        git("fetch", "--quiet", "origin")
        require(git("rev-parse", "origin/main").decode().strip() == expected, "wrong fetched tip")
        git("commit-graph", "write", "--reachable", "--changed-paths")
        git("commit-graph", "verify")
        graph = (clone / ".git/objects/info/commit-graph").read_bytes()
        chunks = {graph[n:n+4] for n in range(8, 8 + 12 * graph[6], 12)}
        require({b"BIDX", b"BDAT"} <= chunks, "Git did not write changed-path Bloom filters")
        for args in (("log", "--format=%H"), ("blame", "--root", "--line-porcelain")):
            command = (*args, expected, "--", os.fsdecode(HOT[1]))
            require(git(*command) == self.native("-c", "core.commitGraph=false", *command),
                    "native path result changed with local indexing")

    def cold_census(self, label, hits, total):
        log = f"{label}.log"
        expected = (f"index_hits={hits} tip_scans=0 commits={total} heads=2 "
                    f"selected=0 failures=0 census_new={total} candidates=0 tip_trees=0")
        with self.worker(log, census_only=True):
            eventually(lambda: expected in (self.directory / log).read_text(),
                       f"{label}: expected {expected}", seconds=90)
        self.drain()

    def restart_contract(self, remote, clone, base):
        self.cold_census("restart", 1003, 1003)
        # A merge and two new commits shift the stored boundary. The merge's
        # second parent must count exactly once across both live refs.
        self.native("checkout", "-q", "main")
        self.native("merge", "--no-ff", "-qm", "join topic", "topic")
        path = os.fsdecode(b"raw/\xff")
        (self.checkout / "raw").mkdir()
        (self.checkout / path).write_bytes(b"byte name\n")
        (self.checkout / "link").symlink_to("hot")
        self.native("add", "--", path, "link")
        self.native("update-index", "--add", "--cacheinfo", f"160000,{base},module")
        self.native("commit", "-qm", "add byte path, link and gitlink")
        self.native("update-index", "--chmod=+x", "--", path)
        self.native("commit", "-qm", "mode only")
        self.native("push", "--quiet", remote, f"HEAD:{BRANCH}")
        head = self.native("rev-parse", "HEAD").decode().strip()
        self.native_index(clone, head)
        self.cold_census("catchup", 1003, 1006)
        self.cold_census("merged", 1006, 1006)

        def history(name, env):
            return run([self.cli, "history", self.slug, "alice", "--path", name], env,
                       "authorized literal history", seconds=90)

        for name, revisions in ((path, ("HEAD", "HEAD^")), ("raw", ("HEAD", "HEAD^")),
                                ("module", ("HEAD^",)), ("link", ("HEAD^",)), ("absent", ())):
            expected = self.native("rev-parse", *revisions) if revisions else b""
            require(history(name, self.foreground) == expected, "wrong indexed byte or structural path")
        require(history("border", self.foreground) == history("border", self.writer), "merge path changed")

        # Only mutate this marked, disposable cache namespace. Corrupt the
        # new tip block, repairing ordinary digests to exercise authentication.
        key = ("FROM git_rs_cache.directory d JOIN git_rs_cache.jobs j USING(namespace,key_hash) "
               f"WHERE d.namespace='{self.namespace}' AND d.state='ready' "
               "AND position(convert_to('history-index-v1','UTF8') in j.canonical)>0 "
               f"AND right(encode(j.canonical,'hex'),40)='{head}'")
        payload = self.cache_sql("SELECT d.payload " + key)
        require(bool(payload), "missing tip block")
        bad = "set_byte(body,0,get_byte(body,0) # 1)"
        self.cache_sql(f"UPDATE git_rs_cache.payloads SET body={bad},digest=sha256({bad}),stored_digest=sha256({bad}) "
                       f"WHERE namespace='{self.namespace}' AND id='{payload}' AND encoding='raw-v1'")
        require(history(path, self.foreground) == self.native("rev-parse", "HEAD", "HEAD^"),
                "uncached result lost after corruption")
        require(not self.cache_sql("SELECT d.payload " + key), "bad authenticated block not invalidated")
        self.cold_census("repair", 1003, 1006)
        require(self.cache_sql("SELECT d.payload " + key) not in ("", payload), "corrupt payload identity reused")
        self.cold_census("repaired", 1006, 1006)

    def retain_history(self, base):
        # Switch a populated finite namespace, not just a fresh database.
        old = self.artifacts(base, BODY_KIND)
        require(old and set(HOT) <= old.keys(), "missing pre-migration bodies")
        persistent = dict(self.foreground, GIT_RS_CACHE_PERSISTENT="1")
        run([self.cli, "init-cache"], persistent, "bootstrap cannot uncap existing namespace", failure=b"")
        run([self.cli, "cache-migrate"], dict(persistent, GIT_RS_CACHE_TTL_SECONDS="1"),
            "conflicting retention policy", failure=b"conflicts")
        ns = f"FROM git_rs_cache.namespaces WHERE id='{self.namespace}'"
        used = self.cache_sql("SELECT used_rows,used_bytes " + ns)
        for _ in range(2):
            run([self.cli, "cache-migrate"], persistent, "opt in to history retention")
            run([self.cli, "schema-ready"], persistent, "persistent policy check")
        require(self.cache_sql("SELECT used_rows,used_bytes " + ns + " AND max_rows IS NULL AND max_bytes IS NULL")
                == used, "migration changed accounting or retained a quota")
        require(self.artifacts(base, BODY_KIND) == old, "migration replaced a body")
        run([self.cli, "schema-ready"], self.foreground, "bounded reader policy mismatch", failure=b"")
        self.foreground = persistent
        self.warmer["GIT_RS_CACHE_PERSISTENT"] = "1"
        self.check_retention()

    def check_retention(self):
        rows = ("FROM git_rs_cache.directory d JOIN git_rs_cache.jobs j USING(namespace,key_hash) "
                f"WHERE d.namespace='{self.namespace}' AND d.state='ready' "
                "AND d.expires_at>clock_timestamp() ")
        for kind in (BODY_KIND, MAP_KIND, "history-index-v1"):
            require(self.cache_sql("SELECT bool_and(d.expires_at='infinity') " + rows +
                                   f"AND position(convert_to('{kind}','UTF8') in j.canonical)>0") == "t",
                    f"expected permanent {kind}")
        chunks = "AND position(convert_to('git-rs-body-chunk','UTF8') in j.canonical)=1"
        require(self.cache_sql("SELECT bool_and(isfinite(d.expires_at)) " + rows + chunks) == "t",
                "staging keys must not pin orphan chunks forever")

    def discovery_contract(self, push, base, topic):
        # Use the explicitly shared mode in this disposable database: the
        # dedicated S3 reader is deliberately limited to the original prefix.
        run([self.cli, "migrate"], self.source, "repeat additive source migration")
        run([self.cli, "init-source", "--use-app-credentials", "*", "bob"], self.source,
            "discover readable repositories")
        page = "SELECT git_rs.warm_repository_page(NULL)"
        require(not self.admin(page), "discovery unexpectedly granted Git access")
        first = "/" if self.slug != "/" else "synthetic/other"
        second = "synthetic/second"

        def prefix(slug):
            return "" if slug == "/" else f"/{slug}.git"

        def publish(slug, *refs):
            self.native("push", "--quiet", f"http://127.0.0.1:{push}{prefix(slug) or '/'}", *refs)

        def create(slug, *refs):
            run([self.cli, "create", slug, "writer"], self.source, "create another repository")
            publish(slug, *refs)
            return self.admin(f"SELECT id FROM git_rs.repositories WHERE slug='{slug}'")

        def grant(slug, role="reader"):
            run([self.cli, "grant", slug, "writer", "bob", role, "refs/"], self.writer, "discovery ACL")

        def ready(repo, sha, paths):
            return all(set(self.artifacts(sha, k, repo)) == set(paths) for k in (BODY_KIND, MAP_KIND))

        def checked(port, slug, sha, paths):
            for path in paths:
                url = f"{prefix(slug)}/blame/{sha}?path={quote_from_bytes(path, safe='')}"
                require(complete_http(port, url, 65536) == self.oracle(sha, path), "cross-repo parity")

        def logged(record):
            return record in (self.directory / "discovery.log").read_text()

        a = create(first, f"{base}:{BRANCH}", f"{topic}:refs/heads/topic")
        grant(first)
        require(self.admin(page) == a and not self.admin("SELECT git_rs.warm_heads()"), "legacy discovery leak")
        with self.worker("discovery.log", shared=True):
            # Topic only changes the border path. Unchanged paths can use the
            # immediate parent's body without claiming a second signed copy.
            eventually(lambda: ready(a, base, (*HOT, BORDER)) and ready(a, topic, [BORDER]),
                       "union threshold on first repository", seconds=180)
            changes = "refs/heads/changes"
            b = create(second, f"{base}:{changes}")
            require(self.admin(page) == a and not self.admin(f"SELECT git_rs.warm_heads_for('{b}')"),
                    "repository exposed before ACL grant")
            require(not self.artifacts(base, BODY_KIND, b), "unexpected second repository artifact")
            grant(second)
            require(self.admin(page).splitlines() == sorted([a, b]), "discovery did not pick up a new repository")
            require(self.admin(f"SELECT git_rs.warm_repository_page('{min(a, b)}')") == max(a, b)
                    and not self.admin(f"SELECT git_rs.warm_repository_page('{max(a, b)}')"),
                    "discovery cursor repeated or skipped a repository")
            require(self.sql(self.reader, page) == self.repo, "dedicated binding widened")
            eventually(lambda: ready(b, base, HOT), "identical tip sharing counts across repositories", seconds=180)
            eventually(lambda: logged("tip_scans=0 commits=1001 heads=1 selected=2 failures=0 census_new=0"),
                       "second index not retained", seconds=45)
            self.check_retention()
            # Expire the temporary chunk lookups and wait for real leased GC.
            # Root manifests must still serve exact bytes without rebuilding.
            self.cache_sql(f"UPDATE git_rs_cache.directory SET expires_at=clock_timestamp()-interval '1 second' "
                           f"WHERE namespace='{self.namespace}' AND state='ready' AND isfinite(expires_at)")
            eventually(lambda: self.cache_sql(f"SELECT count(*) FROM git_rs_cache.directory WHERE "
                                              f"namespace='{self.namespace}' AND state='ready' AND isfinite(expires_at)")
                       == "0", "temporary chunk expiry", seconds=60)
            with self.service("shared-observer", self.observer_args("bob", 90),
                              dict(self.foreground, GIT_RS_BLAME_RESOURCE_PROFILE="large-v1")) as (metrics, port):
                checked(port, first, base, (*HOT, BORDER))
                checked(port, first, topic, (*HOT, BORDER))
                checked(port, second, base, HOT)
                require(b"git_rs_fixture_body_hits_total 6\n" in http(metrics, "/metrics")[1],
                        "missing scoped signed hits")
                grant(first, "none")
                require(self.admin(page) == b and not self.admin(f"SELECT git_rs.warm_heads_for('{a}')"),
                        "revoked repository still listed")
                self.revoked(metrics, port, prefix(first), base)
                checked(port, second, base, HOT)
                # The earlier mode-only fixture deliberately differs from the
                # worktree. Build these revisions in the disposable index.
                self.native("read-tree", base)
                self.native("update-index", "--force-remove", "--", *map(os.fsdecode, HOT))
                empty = self.native("write-tree").decode().strip()
                self.native("update-index", "--add", "--cacheinfo", f"160000,{base},hot")
                tree = self.native("write-tree").decode().strip()
                removed = self.native("commit-tree", tree, "-p", base, "-m", "drop and replace").decode().strip()
                publish(second, f"{removed}:{changes}")
                eventually(lambda: logged("commits=1002 heads=1 selected=0 failures=0 census_new=1 candidates=2"),
                           "deleted path or gitlink was selected", seconds=60)
                tree = self.native("rev-parse", f"{base}^{{tree}}").decode().strip()
                direct = self.native("commit-tree", tree, "-p", removed, "-m", "replace gitlink").decode().strip()
                self.native("read-tree", "HEAD")
                # Exercise retry independently of type-change support. Refuse
                # just this commit/path's body in the disposable cache.
                suffix = direct + len(HOT[0]).to_bytes(4, 'big').hex() + HOT[0].hex()
                self.cache_sql("CREATE FUNCTION git_rs_cache.refuse_one() RETURNS trigger LANGUAGE plpgsql AS $$ "
                               f"BEGIN IF NEW.namespace='{self.namespace}' AND EXISTS (SELECT FROM git_rs_cache.jobs j "
                               "WHERE j.namespace=NEW.namespace AND j.key_hash=NEW.key_hash "
                               f"AND position(convert_to('{BODY_KIND}','UTF8') in j.canonical)>0 "
                               f"AND right(encode(j.canonical,'hex'),{len(suffix)})='{suffix}') "
                               "THEN RAISE EXCEPTION 'fixture refuses one body'; END IF; RETURN NEW; END $$; "
                               "CREATE TRIGGER refuse_one BEFORE INSERT OR UPDATE ON git_rs_cache.directory "
                               "FOR EACH ROW EXECUTE FUNCTION git_rs_cache.refuse_one();")
                try:
                    publish(second, f"{direct}:{changes}")
                    eventually(lambda: logged("commits=1003 heads=1 selected=2 failures=1 census_new=0"),
                               "failed target not retried and accounted for", seconds=90)
                    require(set(self.artifacts(direct, BODY_KIND, b)) == {HOT[1]}, "wrong fallback publication")
                    checked(port, second, direct, [HOT[1]])
                finally:
                    self.cache_sql("DROP TRIGGER refuse_one ON git_rs_cache.directory; "
                                   "DROP FUNCTION git_rs_cache.refuse_one();")
                eventually(lambda: ready(b, direct, HOT) and logged("commits=1003 heads=1 selected=2 failures=0"),
                           "gitlink replacement was not warmed on retry", seconds=180)
                checked(port, second, direct, HOT)
                gone = self.native("commit-tree", empty, "-p", direct, "-m", "delete both files").decode().strip()
                restored = self.native("commit-tree", tree, "-p", gone, "-m", "restore files").decode().strip()
                publish(second, f"{restored}:{changes}")
                eventually(lambda: set(self.artifacts(restored, BODY_KIND, b)) == set(HOT),
                           "restored files not warmed", seconds=180)
                checked(port, second, restored, HOT)
                publish(second, f"{base}~1:{BRANCH}", f":{changes}")
                eventually(lambda: logged("commits=1000 heads=1 selected=0 failures=0 census_new=1000 candidates=0"),
                           "rewound branch retained unreachable contributions", seconds=90)

    def exercise(self):
        self.setup()
        self.history()
        observer = self.observer_args(seconds=90)
        with self.service("receive", self.receive_args(), dict(self.writer, GIT_RS_OPERATION_SECONDS="120")) as (_, push):
            remote = f"http://127.0.0.1:{push}{self.path_prefix or '/'}"
            self.native("push", "--quiet", remote, f"HEAD:{BRANCH}", "HEAD:refs/heads/topic")
            base = self.native("rev-parse", "HEAD").decode().strip()
            fetch = self.directory / "native-readback"
            run([self.git, "clone", "--quiet", "--no-tags", "--single-branch", "-b", "main", remote, fetch],
                self.base, "native clone")
            head = run([self.git, "-C", fetch, "rev-parse", "HEAD"], self.base, "readback tip")
            require(head.decode().strip() == base, "wrong tip after native clone")
            self.native_index(fetch, base)
            with self.worker() as worker:
                def ready(tip, paths):
                    for kind in (BODY_KIND, MAP_KIND):
                        rows = self.artifacts(tip, kind)
                        require(BORDER not in rows, "1000-commit path was selected")
                        if set(rows) != set(paths):
                            return False
                    return True

                eventually(lambda: self.pass_logged("tip_scans=1 commits=1001 heads=2 selected=2 failures=0 "
                                                    "census_new=1001 candidates=2 tip_trees=2"),
                           "first repository sweep did not finish", seconds=240)
                # Freeze between sweeps. The first GET has no help from the worker,
                # but the same in-memory census survives until the following pass.
                self.stop_at(worker, "warmer.log", r"repository_warm index_hits=\d+ tip_scans=0 commits=1001 "
                             r"heads=2 selected=2 failures=0 census_new=0 ", seconds=45)
                require(ready(base, HOT), "expected both paths on the shared branch tip")
                with self.service("observer", observer, dict(self.foreground, GIT_RS_BLAME_RESOURCE_PROFILE="large-v1")) as (metrics, get):
                    self.parity(get, base, HOT)
                    require(b"git_rs_fixture_body_hits_total 2\n" in http(metrics, "/metrics")[1], "expected exact hits")
                    with (self.checkout / os.fsdecode(HOT[0])).open("ab") as changed:
                        changed.write(b"after push\n")
                    self.native("commit", "--quiet", "-am", "append to one hot path")
                    tip = self.native("rev-parse", "HEAD").decode().strip()
                    sequence = [(sha, self.oracle(sha, HOT[0])) for sha in (tip, base)]
                    self.native("push", "--quiet", remote, f"HEAD:{BRANCH}")
                    # The independent byte oracles are complete before ACK. Issue
                    # the three GETs in order without polling PG, metrics or the worker.
                    for sha, expected in (sequence[0], sequence[0], sequence[1]):
                        self.exact(get, sha, HOT[0], expected)
                    observed = http(metrics, "/metrics")[1]
                    require(b'git_rs_fixture_work_last_completed_map_lines{kind="foreground"} 2\n' in observed,
                            "changed GET did not reuse the two existing lines")
                    require(b'git_rs_fixture_work_completions{kind="foreground"} 2\n' in observed
                            and b"git_rs_fixture_body_hits_total 3\n" in observed, "changed repeat or old-SHA path")
                    self.parity(get, tip, [HOT[1]])
                    require(b'git_rs_fixture_work_completions{kind="foreground"} 2\n' in http(metrics, "/metrics")[1],
                            "unchanged path required attribution")
                    require(not any(self.artifacts(tip, k) for k in (BODY_KIND, MAP_KIND)),
                            "foreground must not re-sign imported data")
                    worker.send_signal(signal.SIGCONT)
                    # The body can be visible before the remaining paths finish.
                    # Wait for the completed pass, then check its durable output.
                    eventually(lambda: self.pass_logged("tip_scans=1 commits=1002 heads=2 selected=4 failures=0 "
                                                        "census_new=1 candidates=2 tip_trees=2"),
                               "first incremental sweep did not complete successfully", seconds=240)
                    require(ready(tip, [HOT[0]]), "missing local body/map after foreground reuse")
                    self.parity(get, tip, HOT)
                    require(b"git_rs_fixture_body_hits_total 4\n" in http(metrics, "/metrics")[1], "new tip exact hit")
                    self.parity(get, base, HOT)
                    self.grant("alice", "none")
                    require(self.sql(self.reader, "SELECT git_rs.warm_heads()") == "", "revoked login sees heads")
                    self.revoked(metrics, get, self.path_prefix, tip)
                    self.evict()
                    eventually(lambda: self.pass_logged("heads=0 selected=0"),
                               "worker did not observe revocation")
                    require(not self.artifacts(tip, BODY_KIND), "revoked worker refilled cache")
                    self.grant("alice", "reader")
                    eventually(lambda: ready(base, HOT) and HOT[0] in self.artifacts(tip, MAP_KIND),
                               "expired targets not refilled", seconds=240)
                    # Only topic crosses the threshold; the count is over the union
                    # of reachable commits, and both live tips contain the path.
                    self.native("checkout", "-q", "-B", "topic", base)
                    (self.checkout / os.fsdecode(BORDER)).write_bytes(b"now hot on topic\n")
                    self.native("commit", "-qam", "1001st change on a different branch")
                    topic = self.native("rev-parse", "HEAD").decode().strip()
                    self.native("push", "--quiet", remote, "HEAD:refs/heads/topic")
                    eventually(lambda: self.pass_logged("tip_scans=2 commits=1003 heads=2 selected=6 failures=0 census_new=1"),
                               "topic-only contribution was not counted", seconds=240)
                    for head in (topic, tip):
                        require(BORDER in self.artifacts(head, BODY_KIND), "newly hot path missing on a live tip")
                        self.parity(get, head, [BORDER])
            self.restart_contract(remote, fetch, base)
            self.retain_history(base)
            self.discovery_contract(push, base, topic)
        print("Passed: empty bootstrap twice; 1000 excluded / 1001 included; distinct branch tips; "
              "incremental one-commit census; native-exact first GET via old map, unchanged parent, "
              "changed worker base, old-SHA hits, ACL revocation and expiry/refill; native log/blame, "
              "1003/1003 cold reuse, 1003/1006 merge catch-up, 1006/1006 replay and signed-block repair; "
              "readable repository discovery, independent counts and ACLs, delete/re-add and rewind.")


if __name__ == "__main__":
    parser = fixture_parser(__doc__)
    parser.add_argument("--root-repository", action="store_true")
    args = parser.parse_args()
    args.cache_placement = "all-pg"
    Repository(args).exercise()
