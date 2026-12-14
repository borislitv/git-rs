#!/usr/bin/env python3
"""Real persistent worker, default >1000 threshold, two branches and real HTTP pushes."""
import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import subprocess
from urllib.parse import quote_from_bytes

from warm_reconcile_runtime import (
    BODY_KIND, BRANCH, Fixture, MAP_KIND, SLUG, complete_http, eventually, http, parse_key, require, run, stop,
)

HOT = (b"hot", b"nested/file with spaces")
BORDER = b"border"


class Repository(Fixture):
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
    def worker(self):
        env = dict(self.warmer, GIT_RS_BLAME_RESOURCE_PROFILE="large-v1", GIT_RS_WARM_INTERVAL_SECONDS="3",
                   GIT_RS_WARM_JOB_SECONDS="120", GIT_RS_WARM_INITIAL_SECONDS="300")
        with (self.directory / "warmer.log").open("xb") as log, subprocess.Popen(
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

    def oracle(self, tip, path):
        return self.native("--literal-pathspecs", "blame", "--root", "--line-porcelain", "--no-textconv",
                           "--no-progress", "--diff-algorithm=myers", tip, "--", os.fsdecode(path))

    def exact(self, listener, tip, path, expected):
        url = f"{self.path_prefix}/blame/{tip}?path={quote_from_bytes(path, safe='')}"
        require(complete_http(listener, url, 65536) == expected, "complete HTTP response != Git 2.56")

    def parity(self, listener, tip, paths):
        for path in paths:
            self.exact(listener, tip, path, self.oracle(tip, path))

    def pass_logged(self, expected):
        return expected in (self.directory / "warmer.log").read_text()

    def exercise(self):
        self.setup()
        self.history()
        args = [self.cli, "serve", "--socket", self.directory / "push.sock", "--health", "127.0.0.1:0",
                "--dev-http", "127.0.0.1:0", "--dev-principal", "writer"]
        observer = [self.observer, "--socket", self.directory / "observer.sock", "--principal", "alice",
                    "--seconds", "90", "--concurrency", "1", "--waiters", "0", "--cache",
                    "--checkpoint-key-file", self.foreground["GIT_RS_BLAME_CHECKPOINT_KEY_FILE"]]
        with self.service("receive", args, dict(self.writer, GIT_RS_OPERATION_SECONDS="120")) as (_, push):
            remote = f"http://127.0.0.1:{push}{self.path_prefix or '/'}"
            self.native("push", "--quiet", remote, f"HEAD:{BRANCH}", "HEAD:refs/heads/topic")
            base = self.native("rev-parse", "HEAD").decode().strip()
            if self.slug == "/":
                fetch = self.directory / "native-readback"
                run([self.git, "clone", "--quiet", "--no-tags", "--single-branch", "-b", "main", remote, fetch],
                    self.base, "native clone from the origin root")
                head = run([self.git, "-C", fetch, "rev-parse", "HEAD"], self.base, "readback tip")
                require(head.decode().strip() == base, "wrong origin-root tip after native clone")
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
                    eventually(lambda: ready(tip, [HOT[0]]), "missing local body/map after foreground claim expired",
                               seconds=240)
                    require(any("commits=1002 heads=2 selected=4 " in line and line.endswith("census_new=1")
                                for line in (self.directory / "warmer.log").read_text().splitlines()),
                            "worker did not extend its census by one commit")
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
        print("Passed: empty bootstrap twice; 1000 excluded / 1001 included; distinct branch tips; "
              "incremental one-commit census; native-exact first GET via old map, unchanged parent, "
              "changed worker base, old-SHA hits, ACL revocation and expiry/refill.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "workdir", "git", "binary", "observer"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--owned-loopback", required=True, choices=["synthetic-only"])
    parser.add_argument("--root-repository", action="store_true")
    args = parser.parse_args()
    args.cache_placement = "all-pg"
    os.umask(0o077)
    signal.signal(signal.SIGTERM, stop)
    Repository(args).exercise()
