#!/usr/bin/env python3
"""Real persistent worker, default >1000 threshold, two branches and real HTTP pushes."""
from contextlib import contextmanager
import os
import signal
import subprocess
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
                   f"INSERT INTO git_rs.permissions(repo_id,principal,role) VALUES('{self.repo}','writer','owner');")
        self.grant("alice", "reader")
        require(self.admin("SELECT count(*) FROM git_rs.warm_targets") == "0", "no path slots")
        require(self.sql(self.reader, "SELECT NOT has_table_privilege('git_rs.refs','SELECT,UPDATE') "
                         "AND NOT has_table_privilege('git_rs.warm_repositories','UPDATE')") == "t",
                "unexpected direct source privileges")

    @contextmanager
    def worker(self, log_name="warmer.log", census_only=False):
        env = dict(self.warmer, GIT_RS_BLAME_RESOURCE_PROFILE="large-v1", GIT_RS_WARM_INTERVAL_SECONDS="3",
                   GIT_RS_WARM_JOB_SECONDS="120", GIT_RS_WARM_INITIAL_SECONDS="300")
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
            data += b"\n"
        run([self.git, "-C", self.checkout, "fast-import", "--quiet"], self.base, "synthetic history", data)
        self.native("reset", "--hard", "HEAD")

    def artifacts(self, tip, kind):
        rows = self.cache_sql("SELECT encode(j.canonical,'hex'),d.payload FROM git_rs_cache.directory d "
                              "JOIN git_rs_cache.jobs j USING(namespace,key_hash) "
                              f"WHERE d.namespace='{self.namespace}' AND d.state='ready' AND "
                              "d.expires_at>clock_timestamp() AND "
                              f"position(convert_to('{kind}','UTF8') in j.canonical)>0")
        found = {}
        for line in rows.splitlines():
            wire, payload = line.split("|")
            _, fields, inputs = parse_key(wire, include_optional=True)
            if fields[3] == kind.encode() and inputs[1].hex() == tip:
                require(fields[0:2] == [self.repo.encode(), b"alice"], "wrong artifact scope")
                found[inputs[2]] = payload
        return found

    def exact(self, listener, tip, path, expected):
        url = f"{self.path_prefix}/blame/{tip}?path={quote_from_bytes(path, safe='')}"
        require(complete_http(listener, url, 65536) == expected, "complete HTTP response != Git 2.56")

    def parity(self, listener, tip, paths):
        for path in paths:
            self.exact(listener, tip, path, self.oracle(tip, path))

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
        expected = (f"index_hits={hits} tip_scans=2 commits={total} heads=2 "
                    f"selected=0 failures=0 census_new={total}")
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

                eventually(lambda: self.pass_logged("tip_scans=1 commits=1001 heads=2 selected=2 failures=0 census_new=1001"),
                           "first repository sweep did not finish", seconds=240)
                eventually(lambda: self.pass_logged("tip_scans=0 commits=1001 heads=2 selected=2 failures=0 census_new=0"),
                           "stable sweep must revisit both targets without enumerating the tree", seconds=45)
                # Freeze between sweeps. The first GET has no help from the worker,
                # but the same in-memory census survives until the following pass.
                worker.send_signal(signal.SIGSTOP)
                _, status = os.waitpid(worker.pid, os.WUNTRACED)
                require(os.WIFSTOPPED(status), "worker did not stop between sweeps")
                self.drain()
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
                    eventually(lambda: self.pass_logged("tip_scans=2 commits=1002 heads=2 selected=4 failures=0 census_new=1"),
                               "first incremental sweep did not complete successfully", seconds=240)
                    require(ready(tip, [HOT[0]]), "missing local body/map after foreground reuse")
                    self.parity(get, tip, HOT)
                    require(b"git_rs_fixture_body_hits_total 4\n" in http(metrics, "/metrics")[1], "new tip exact hit")
                    self.parity(get, base, HOT)
                    self.grant("alice", "none")
                    require(self.sql(self.reader, "SELECT git_rs.warm_heads()") == "", "revoked login sees heads")
                    require(http(get, f"{self.path_prefix}/blame/{tip}?path=hot")[0] != 200, "revoked signed hit")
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
        print("Passed: empty bootstrap twice; 1000 excluded / 1001 included; distinct branch tips; "
              "incremental one-commit census; native-exact first GET via old map, unchanged parent, "
              "changed worker base, old-SHA hits, ACL revocation and expiry/refill; native log/blame, "
              "1003/1003 cold reuse, 1003/1006 merge catch-up, 1006/1006 replay and signed-block repair.")


if __name__ == "__main__":
    parser = fixture_parser(__doc__)
    parser.add_argument("--root-repository", action="store_true")
    args = parser.parse_args()
    args.cache_placement = "all-pg"
    Repository(args).exercise()
