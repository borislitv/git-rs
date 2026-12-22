#!/usr/bin/env python3
"""Opt-in multi-quantum loopback contract using the real scoped warm CLI."""
from contextlib import contextmanager
import hashlib
import os
import re
import signal
import subprocess
import sys
import time
from urllib.parse import quote_from_bytes

from warm_reconcile_runtime import PATH, SLUG, Fixture, complete_http, eventually, fixture_parser, http, require

CHUNK_BYTES = 4 * 1024**2
APPENDS = 16


class Initial(Fixture):
    def audit(self):
        # Fixture-only instrumentation: a committed deletion of a scoped hold
        # witnesses the boundary without adding a production test gate or lease.
        self.admin("CREATE TABLE git_rs.fixture_warm_quantum (released timestamptz NOT NULL);"
                   "CREATE FUNCTION git_rs.fixture_warm_release() RETURNS trigger LANGUAGE plpgsql AS $$ "
                   "BEGIN INSERT INTO git_rs.fixture_warm_quantum VALUES(clock_timestamp()); RETURN OLD; END $$;"
                   "CREATE TRIGGER fixture_warm_release AFTER DELETE ON git_rs.warm_reader_holds "
                   "FOR EACH ROW EXECUTE FUNCTION git_rs.fixture_warm_release();")

    def count(self):
        return int(self.admin("SELECT count(*) FROM git_rs.fixture_warm_quantum;"))

    @contextmanager
    def child(self, label):
        log = self.directory / f"initial-{label}.log"
        with log.open("xb") as output, subprocess.Popen(
                [self.cli, "warm-reconcile", "--once"], env=self.warmer, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=output, start_new_session=True) as child:
            try:
                yield child, log
            finally:
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait(timeout=5)

    @staticmethod
    def failed(child, log, timeout, reason):
        require(child.wait(timeout=timeout) == 1, f"{log.name}: expected CLI exit 1")
        lines = log.read_bytes().splitlines()
        failures = [line for line in lines if line.startswith(b"initial_warm_failed:")]
        require(failures == [b"initial_warm_failed: " + reason], f"{log.name}: wrong initial failure")
        return lines

    def between(self, child, expected):
        def released():
            require(child.poll() is None, "worker exited before the intended quantum boundary")
            return self.count() == expected

        eventually(released, "quantum did not release scoped hold")
        require(self.admin(f"SELECT count(*) FROM git_rs.repository_leases WHERE repo_id='{self.repo}'") == "0",
                "worker retained a source hold between quanta")
        require(not self.bodies() and not self.maps(), "a partial quantum published an artifact")

    def compressed_parts(self, body, expected):
        root = self.cache_sql("SELECT (p.state='live' AND p.object_key IS NULL AND p.body IS NOT NULL "
                              "AND octet_length(p.body)=COALESCE(p.stored_size,p.size) "
                              "AND sha256(p.body)=COALESCE(p.stored_digest,p.digest)) IS TRUE "
                              "FROM git_rs_cache.payloads p "
                              f"WHERE p.namespace='{self.namespace}' AND p.id='{body}';")
        require(root == "t", "signed body descriptor must be stored inline with its stored digest")
        rows = self.cache_sql("SELECT c.ordinal,c.size,encode(c.digest,'hex'),p.stored_size, "
                              "(p.state='live' AND p.object_key IS NULL AND p.body IS NOT NULL "
                              "AND p.encoding='zstd-v1' AND p.stored_size<p.size "
                              "AND octet_length(p.body)=p.stored_size AND sha256(p.body)=p.stored_digest "
                              "AND p.size=c.size AND p.digest=c.digest) IS TRUE "
                              "FROM git_rs_cache.manifest_children c LEFT JOIN git_rs_cache.payloads p "
                              "ON p.namespace=c.namespace AND p.id=c.child "
                              f"WHERE c.namespace='{self.namespace}' AND c.parent='{body}' ORDER BY c.ordinal;").splitlines()
        require(2 <= len(rows) == (len(expected) + CHUNK_BYTES - 1) // CHUNK_BYTES,
                "expected multipart body with the same logical length as Git")
        stored_bytes = 0
        for index, row in enumerate(rows):
            ordinal, size, digest, stored, valid = row.split("|")
            part = expected[index * CHUNK_BYTES:(index + 1) * CHUNK_BYTES]
            require(valid == "t" and int(ordinal) == index and int(size) == len(part)
                    and digest == hashlib.sha256(part).hexdigest(),
                    f"body part {index} must be smaller zstd inline with exact logical and stored digests")
            stored_bytes += int(stored)
        print(f"PostgreSQL cached {len(rows)} compressed body parts: {len(expected)} logical, {stored_bytes} stored bytes")

    def verify_append(self, receive_args, base, contents, maximum):
        bodies, maps = self.bodies(), self.maps()
        with self.service("append-push", receive_args, self.writer) as (health, listener):
            eventually(lambda: http(health, "/readyz")[0] == 200, "append receive not ready")
            appended = contents
            for index in range(APPENDS - 1):
                appended += f"append {index}\n".encode()
                (self.checkout / os.fsdecode(PATH)).write_bytes(appended)
                self.native("commit", "--quiet", "-am", f"append {index}")
            tip = self.push(listener, appended + b"append last\n", "append last")
            self.drain()
        require(self.bodies() == bodies and self.maps() == maps, "push warmed the appended tip")
        expected = self.oracle(tip)
        with self.service("initial-map-append", self.observer_args(), self.foreground) as (health, listener):
            request = f"/{SLUG}.git/blame/{tip}?path={quote_from_bytes(PATH, safe='')}"
            started = time.monotonic()
            response = complete_http(listener, request, maximum)
            seconds = time.monotonic() - started
            require(response == expected, "append blame differed from native bytes")
            status, data = http(health, "/metrics")
            require(status == 200, "append observer metrics unavailable")
            counters = dict(line.rsplit(b" ", 1) for line in data.splitlines() if line and not line.startswith(b"#"))
            prefix = b"git_rs_fixture_work_last_"
            suffix = b'{kind="foreground"}'
            map_lines = int(counters[prefix + b"completed_map_lines" + suffix])
            commits = int(counters[prefix + b"commits" + suffix])
            scanned = int(counters[b'git_rs_blame_segment_work_total{unit="scanned_edges"}'])
            require(counters[b"git_rs_fixture_work_completions" + suffix] == b"1"
                    and counters[b"git_rs_fixture_body_hits_total"] == b"0",
                    "append request bypassed foreground attribution")
            print(f"append GET: {seconds:.6f}s, {len(response)} bytes, ready_maps={len(maps)}, "
                  f"map_lines={map_lines}, commits={commits}, cold_scanned_edges={scanned}", flush=True)
            self.drain()
        require(maps == {("alice", base)} and map_lines == contents.count(b"\n")
                and 0 < commits <= APPENDS + 1 and scanned == 0,
                "initial warm map did not supply the unchanged lines after +16 commits")
        require(self.bodies() == bodies and self.maps() == maps,
                "append graft unexpectedly published a new signed artifact")

    def exercise(self, lanes):
        self.setup()
        self.prepare_client()
        args = self.receive_args()
        with self.service("push", args, self.writer) as (health, listener):
            eventually(lambda: http(health, "/readyz")[0] == 200, "receive metadata not ready")
            for index in range(7):
                # A changed line at each edge, plus one stable since root.
                contents = f"stable\nline {index}\nlast\n".encode()
                if self.all_pg:
                    # Repeated porcelain metadata makes this a multipart body.
                    contents += b"stable synthetic PostgreSQL cache line\n" * 32_768
                tip = self.push(listener, contents, f"change {index}")
            self.drain()

        self.audit()
        require(len(os.sched_getaffinity(0)) >= lanes, "initial runtime fixture lacks its allotted CPUs")
        self.warmer.update(GIT_RS_DEBUG_TIMINGS="1", GIT_RS_BLAME_RESOURCE_PROFILE="large-v1", GIT_RS_WARM_JOB_SECONDS="4",
                           GIT_RS_WARM_INITIAL_SECONDS="60", GIT_RS_WARM_SEGMENT_EDGES="2",
                           GIT_RS_WARM_INITIAL_SEGMENTS="8", GIT_RS_WARM_QUANTUM_PAUSE_MS="5000")
        if lanes != 1:
            self.warmer["GIT_RS_WARM_INITIAL_LANES"] = str(lanes)
        self.foreground.update(GIT_RS_BLAME_RESOURCE_PROFILE="large-v1")

        with self.child("revoke") as (child, log):
            self.between(child, 1)
            self.grant("alice", "none")
            self.failed(child, log, 12, b"initial warm source unavailable between quanta")
        self.drain()
        require(self.count() == 1 and not self.bodies(), "revocation continued or published a stale prefix")
        self.grant("alice", "reader")

        with self.child("cancel") as (child, _):
            self.between(child, 2)
            child.terminate()
            require(child.wait(timeout=6) == -signal.SIGTERM, "worker did not terminate between quanta")
        self.drain()
        require(not self.bodies(), "cancelled partial run published")

        self.warmer["GIT_RS_WARM_INITIAL_MIB"] = "64"
        with self.child("memory") as (child, log):
            self.failed(child, log, 10, b"capacity admission: Exhausted")
        require(self.count() == 2 and not self.bodies(), "admission failure acquired source or published")
        del self.warmer["GIT_RS_WARM_INITIAL_MIB"]

        self.warmer["GIT_RS_WARM_INITIAL_SEGMENTS"] = "1"
        with self.child("segments") as (child, log):
            lines = self.failed(child, log, 12, b"initial warm segment count exhausted")
            require(any(line.startswith(b"initial_warm_quantum index=1 ") and b" outcome=completed segments=1 " in line
                        for line in lines), "segment limit reached without completing the first window")
        self.drain()
        require(self.count() == 3 and not self.bodies(), "segment limit did not stop before publication")
        self.warmer["GIT_RS_WARM_INITIAL_SEGMENTS"] = "8"

        trace = self.directory / "initial-complete.log"
        started = time.monotonic()
        self.once(trace=trace)
        # Three 2-edge windows (the last reaches root), then finalization.
        # Each gap exceeds the producer deadline and owns no source lease.
        plans = [int(n) for n in re.findall(rb"(?m)^initial_warm_plan indexed=false windows=(\d+) ", trace.read_bytes())]
        require(plans, "missing initial warm plan; inspect initial-complete.log")
        require(plans[0] == lanes, f"requested {lanes} lanes, worker planned {plans[0]}; check CPU quota and affinity")
        expected_widths = [min(lanes, 3 - start) for start in range(0, 3, lanes)]
        require(plans == expected_widths, "unexpected initial window plan for six edges")
        quanta = len(expected_widths)
        require(self.count() == 3 + quanta + 1 and time.monotonic() - started >= 5 * quanta,
                "worker did not finish in independent renewed quanta")
        bodies = self.bodies()
        require(set(bodies) == {("alice", tip)}, "local run did not confirm the ordinary body")
        expected = self.oracle(tip)
        if self.all_pg:
            self.compressed_parts(bodies[("alice", tip)][0], expected)
        maximum = 16 * 1024**2 if self.all_pg else 256 * 1024
        self.verify("initial-exact-hit", "alice", tip, True, maximum=maximum, expected=expected)

        # The 4 s quanta above deliberately expire across 5 s pauses. The map
        # gets at most a quarter of the remaining quantum and needs a whole
        # second for its build lease. Test that optional publication in a
        # separate pass with the ordinary fixture budget.
        self.evict()
        del self.warmer["GIT_RS_WARM_QUANTUM_PAUSE_MS"]
        del self.warmer["GIT_RS_DEBUG_TIMINGS"]
        self.warmer["GIT_RS_WARM_JOB_SECONDS"] = "30"
        self.once()
        require(set(self.bodies()) == {("alice", tip)}, "map warm lost the ordinary body")
        self.verify_append(args, tip, contents, maximum)


def main():
    parser = fixture_parser(__doc__)
    parser.add_argument("--cache-placement", choices=["pg-s3", "all-pg"], default="pg-s3")
    parser.add_argument("--initial-lanes", type=int, choices=[1, 2], default=1)
    args = parser.parse_args()
    Initial(args).exercise(args.initial_lanes)
    print(f"initial warm contract passed ({args.cache_placement}): scoped renewal, cancellation, admission, "
          "exact native hit and changed-tip map reuse")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, OSError, KeyError, subprocess.TimeoutExpired) as error:
        sys.exit(f"initial warm contract failed: {error}")
