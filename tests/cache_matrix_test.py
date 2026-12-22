#!/usr/bin/env python3
"""Matrix input, evidence completeness and failure-preserving cleanup contracts."""
import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import cache_matrix
from cache_matrix import Matrix, ReplicaLag, ROOT, WireProxy, cleanup_all, load_config, require_compaction


class ReplicaMonitorContracts(unittest.TestCase):
    def test_selector_setup_failure_reaps_the_client_before_returning_to_database_teardown(self):
        for stage in ("create", "register"):
            with self.subTest(stage=stage):
                child = subprocess.Popen([sys.executable, "-u", "-c", "import sys; sys.stdin.read()"],
                                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
                selector = cache_matrix.selectors.DefaultSelector()
                fixture = SimpleNamespace(env={}, processes=[])
                try:
                    construction = {"side_effect": OSError("synthetic selector exhaustion")} if stage == "create" else {"return_value": selector}
                    with patch.object(cache_matrix.subprocess, "Popen", return_value=child), \
                            patch.object(cache_matrix.selectors, "DefaultSelector", **construction), \
                            patch.object(selector, "register", side_effect=OSError("synthetic selector exhaustion")):
                        with self.assertRaisesRegex(OSError, "synthetic selector exhaustion"):
                            ReplicaLag(fixture)
                    self.assertEqual(fixture.processes, [child], "independent cleanup must retain the exact owner")
                    self.assertEqual(child.poll(), 0, "partial construction retained a live monitor")
                    self.assertTrue(child.stdin.closed)
                    self.assertTrue(child.stdout.closed)
                    if stage == "register":
                        self.assertIsNone(selector.get_map())
                finally:
                    if child.poll() is None:
                        child.terminate()
                        child.wait(timeout=2)
                    child.stdin.close()
                    child.stdout.close()
                    selector.close()

    def monitor(self, responses, echo=True):
        fixture = SimpleNamespace(env=dict(cache_matrix.os.environ), processes=[])
        program = ("import sys\n"
                   f"responses=iter({responses!r})\n"
                   "for line in sys.stdin:\n"
                   " if line.startswith('SELECT '):\n"
                   "  value=next(responses)\n"
                   "  if value is None: sys.exit(0)\n"
                   "  print(value, flush=True)\n"
                   f" elif line.startswith('\\\\echo ') and {echo!r}:\n"
                   "  print('git_rs_matrix_replica_done', flush=True)\n")
        original = subprocess.Popen
        with patch.object(cache_matrix.subprocess, "Popen", side_effect=lambda *args, **options:
                          original([sys.executable, "-u", "-c", program], **options)):
            monitor = ReplicaLag(fixture)
        self.assertEqual(fixture.processes, [monitor.process])
        self.addCleanup(monitor.close)
        return monitor

    def test_one_owned_session_returns_fresh_observations_and_closes_all_pipe_owners(self):
        monitor = self.monitor([0, 37])
        self.assertEqual(monitor.sample(), 0)
        self.assertEqual(monitor.sample(), 37)
        monitor.close()
        self.assertEqual(monitor.process.returncode, 0)
        self.assertTrue(monitor.process.stdin.closed)
        self.assertTrue(monitor.process.stdout.closed)

    def test_missing_replica_truncated_reply_and_oversized_output_are_not_observations(self):
        for responses, reason in (([""], "replica disappeared"), ([None], "closed before"),
                                  (["x" * 1025], "exceeded its bound")):
            with self.subTest(reason=reason):
                monitor = self.monitor(responses)
                with self.assertRaisesRegex(AssertionError, reason):
                    monitor.sample()

    def test_a_missing_completion_marker_times_out_and_the_owned_client_can_still_drain(self):
        monitor = self.monitor([0], echo=False)
        with self.assertRaisesRegex(AssertionError, "response deadline exceeded"):
            monitor.sample()


class HttpContracts(unittest.TestCase):
    def test_response_rss_uses_the_kernel_metric_and_preserves_the_frozen_bound(self):
        config = load_config(ROOT / "tests/fixtures/cache-matrix.json")
        fixture = SimpleNamespace(results={}, daemons={"measured": SimpleNamespace(identifier="d" * 64)},
                                  process_status=Mock(side_effect=AssertionError("matrix started external RSS sampling")))
        matrix = Matrix(fixture, config)
        target = {"path": "large.txt", "url": "/synthetic", "expected": b"complete"}
        before = {"git_rs_active_requests": 0, 'git_rs_fixture_work_completions{kind="foreground"}': 0,
                  "git_rs_fixture_body_hits_total": 0, "git_rs_cache_allocated_bytes": 0}
        before.update({f'git_rs_fixture_body_build_claims_total{{outcome="{outcome}"}}': 0
                       for outcome in ("owned", "pending", "unavailable")})
        for hwm in (128 * 1024, 0, config["limits"]["daemon_rss_bytes"] + 1):
            with self.subTest(hwm=hwm):
                matrix.deadline = time.monotonic() + 10
                after = {**before, "git_rs_fixture_body_hits_total": 1, "git_rs_fixture_rss_hwm_bytes": hwm}
                with patch.object(cache_matrix, "metrics", side_effect=[before, after, after]), \
                        patch.object(cache_matrix, "resource", return_value={"cpu_ns": 0, "memory_bytes": 0}), \
                        patch.object(cache_matrix, "http", return_value=(200, target["expected"])):
                    if hwm == 128 * 1024:
                        event = matrix.fetch("measured", 1, target, {"requests": []}, "cold")
                        self.assertEqual(event["rss_hwm_bytes"], 128 * 1024)
                    else:
                        with self.assertRaisesRegex(AssertionError, "daemon RSS exceeded"):
                            matrix.fetch("measured", 1, target, {"requests": []}, "cold")
        fixture.process_status.assert_not_called()

    def test_actual_http_client_preserves_response_status_and_byte_bound(self):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                body = b"complete" if self.path == "/body" else b"x" * 17
                self.send_response(503)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        thread.start()
        try:
            self.assertEqual(cache_matrix.http(server.server_port, "/body", 2, 16), (503, b"complete"))
            with self.assertRaisesRegex(AssertionError, "response exceeded"):
                cache_matrix.http(server.server_port, "/oversize", 2, 16)
        finally:
            server.shutdown()
            thread.join(timeout=2)
            server.server_close()
            self.assertFalse(thread.is_alive())


class ConfigurationContracts(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "tests/fixtures/cache-matrix.json")
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "config.json"

    def rejected(self, change, reason):
        value = copy.deepcopy(self.config)
        change(value)
        self.path.write_text(json.dumps(value))
        with self.assertRaisesRegex(AssertionError, reason):
            load_config(self.path)

    def test_relaxed_budgets_and_boolean_counts_are_not_an_accepted_version(self):
        self.rejected(lambda value: value["limits"].update(request_seconds=120), "acceptance budget")
        self.rejected(lambda value: value["fixture"].update(branches=True), "synthetic branches")
        self.rejected(lambda value: value.update(repetitions=True), "repetition count")

    def test_dropped_cells_changed_paths_and_unknown_options_are_rejected(self):
        self.rejected(lambda value: value["placements"].pop(), "matrix inventory")
        self.rejected(lambda value: value["paths"].append("../foreign"), "query inventory")
        self.rejected(lambda value: value.update(endpoint="https://example.invalid"), "matrix configuration")

    def test_symlinked_config_is_rejected_before_following_it(self):
        self.path.symlink_to(ROOT / "tests/fixtures/cache-matrix.json")
        with self.assertRaisesRegex(AssertionError, "regular matrix configuration"):
            load_config(self.path)


class EvidenceContracts(unittest.TestCase):
    def setUp(self):
        config = load_config(ROOT / "tests/fixtures/cache-matrix.json")
        self.matrix = Matrix(SimpleNamespace(results={}), config)
        self.row = {"placement": "all-pg", "profile": "derivation", "source_probe_errors": [],
                    "foreground_source_instances": {"receive": "1" * 64, "upload": "2" * 64},
                    "source_sample_count": 3, "source_snapshot_ms": {"p99": 12}, "requests": [],
                    "replica_catchup_seconds": 1,
                    "mixed": {"tip": "a" * 40, "fetched": "a" * 40, "pushed": "b" * 40,
                              "before": {"mixed_oid": None, "generation": 8, "epoch": 0, "packs": 8, "operations": []},
                              "received": {"mixed_oid": "b" * 40, "packs": 9, "operations": []},
                              "after": {"mixed_oid": "b" * 40, "generation": 10, "epoch": 1, "packs": 1, "operations": [{
                                  "operation": "synthetic-operation", "job": "synthetic-job", "state": "succeeded",
                                  "attempt": 1, "current_attempt": 1, "input_generation": 9,
                                  "result_generation": 10, "input_epoch": 0, "result_epoch": 1}]}}}
        for phase in ("cold", "local-repeat", "cross-process", "restart", "cache-outage"):
            for path in config["paths"]:
                self.row["requests"].append(self.event(phase, path))
        for phase in ("mixed", "contention-owner", "contention-peer"):
            self.row["requests"].append(self.event(phase, "large.txt"))

    @staticmethod
    def event(phase, path):
        cold = phase in {"cold", "cache-outage", "contention-owner", "contention-peer"}
        return {"phase": phase, "path": path, "work_completions": 1, "body_hits": 0,
                "seconds": .02, "cpu_ns": 1000,
                "work": {"mapping_computations": 3 if cold else 0,
                         "mapping_hits": 0 if cold else 3, "imported_mapping_loads": 0 if cold else 3}}

    def test_missing_or_duplicate_restart_requests_cannot_satisfy_the_matrix(self):
        row = copy.deepcopy(self.row)
        row["requests"] = [event for event in row["requests"] if event["phase"] != "restart"]
        with self.assertRaisesRegex(AssertionError, "request inventory"):
            self.matrix.score(row)

        row = copy.deepcopy(self.row)
        row["requests"].append(copy.deepcopy(row["requests"][0]))
        with self.assertRaisesRegex(AssertionError, "request inventory"):
            self.matrix.score(row)

    def test_a_shared_runtime_cannot_claim_successful_concurrent_foreground_owners(self):
        row = copy.deepcopy(self.row)
        row["foreground_source_instances"]["upload"] = row["foreground_source_instances"]["receive"]
        with self.assertRaisesRegex(AssertionError, "runtime owners are not distinct"):
            self.matrix.score(row)

    def test_ready_body_and_job_local_hits_do_not_prove_distributed_derivation_reuse(self):
        row = copy.deepcopy(self.row)
        row["requests"][4]["body_hits"] = 1
        with self.assertRaisesRegex(AssertionError, "ready body contaminated"):
            self.matrix.score(row)
        row = copy.deepcopy(self.row)
        for event in row["requests"]:
            if event["phase"] == "restart":
                event["work"]["imported_mapping_loads"] = 0
        with self.assertRaisesRegex(AssertionError, "avoid actual fresh derivation"):
            self.matrix.score(row)

    def test_build_plus_reads_uses_the_same_query_inventory_in_every_placement(self):
        self.matrix.score(self.row)
        self.assertAlmostEqual(self.row["build_plus_reads_seconds"], .32)
        self.assertEqual(self.row["daemon_cpu_ns_by_phase"]["restart"], 4000)

    def test_successful_final_replay_observed_after_the_budget_is_rejected(self):
        replica = object.__new__(cache_matrix.Replica)
        replica.f = self.matrix.f
        seconds = self.matrix.limits["replica_catchup_seconds"]
        clock = SimpleNamespace(monotonic=Mock(side_effect=[0, seconds - .25, seconds + .01]))
        with patch.object(cache_matrix, "time", clock), \
                patch.object(cache_matrix, "sql", side_effect=["0/1234", "1"]) as query:
            self.row["replica_catchup_seconds"] = replica.fence(seconds)
        self.assertEqual(query.call_args.kwargs["timeout"], .25)
        with self.assertRaisesRegex(AssertionError, "replica final catchup"):
            self.matrix.score(self.row)

    def test_mixed_requires_the_expected_fetch_and_a_new_pack_before_compaction(self):
        for field, update in ((None, {"fetched": "c" * 40}), ("received", {"packs": 8}),
                              ("received", {"mixed_oid": None}), ("after", {"mixed_oid": "c" * 40})):
            row = copy.deepcopy(self.row)
            mixed = row["mixed"]
            (mixed[field] if field else mixed).update(update)
            with self.subTest(field=field, update=update), self.assertRaisesRegex(AssertionError, "mixed (fetch|receive)"):
                self.matrix.score(row)

    def test_successful_stale_job_without_catalog_publication_is_not_compaction(self):
        before = self.row["mixed"]["before"]
        after = {"generation": 9, "epoch": 0, "packs": 8, "operations": []}
        with self.assertRaisesRegex(AssertionError, "physical compaction publication"):
            require_compaction(before, after)
        row = copy.deepcopy(self.row)
        row["mixed"]["after"] = after
        with self.assertRaisesRegex(AssertionError, "physical compaction publication"):
            self.matrix.score(row)

    def test_old_operation_cannot_stand_in_for_the_post_receive_catalog(self):
        before, after = self.row["mixed"]["before"], copy.deepcopy(self.row["mixed"]["after"])
        after["operations"][0]["input_generation"] = 8
        with self.assertRaisesRegex(AssertionError, "post-receive catalog"):
            require_compaction(before, after)
        after = copy.deepcopy(self.row["mixed"]["after"])
        after["operations"][0]["current_attempt"] = 2
        with self.assertRaisesRegex(AssertionError, "post-receive catalog"):
            require_compaction(before, after)

    def test_cleanup_attempts_all_owners_and_preserves_the_foreground_failure(self):
        observed, record = [], {}

        def failing():
            observed.append("first")
            raise OSError("synthetic close failure")

        with self.assertRaisesRegex(RuntimeError, "foreground failure"):
            try:
                raise RuntimeError("foreground failure")
            finally:
                cleanup_all([failing, lambda: observed.append("second")], record)
        self.assertEqual(observed, ["first", "second"])
        self.assertEqual(record["cleanup_errors"], ["OSError"])
        with self.assertRaisesRegex(OSError, "synthetic close failure"):
            cleanup_all([failing, lambda: observed.append("third")], record)
        self.assertEqual(observed[-1], "third")

    def test_cell_cleanup_attempts_both_databases_and_role_and_persists_the_original_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            process = SimpleNamespace(identifier="d" * 64, state=Mock(return_value={"Running": True}))
            fixture = SimpleNamespace(base=Path(directory), env={"PGDATABASE": "original"}, results={}, daemons={})
            def start(name):
                fixture.daemons[name] = process
                return process, 1
            fixture.start = start
            fixture.stop = lambda name: fixture.daemons.pop(name)
            matrix = Matrix(fixture, load_config(ROOT / "tests/fixtures/cache-matrix.json"))
            created, dropped, roles = [], [], []

            def database(_fixture, query, _environment=None):
                if query.startswith("CREATE DATABASE "):
                    created.append(query.split()[-1])
                elif query.startswith("DROP DATABASE "):
                    dropped.append(query.split()[-1])
                    if len(dropped) == 1:
                        raise OSError("synthetic database cleanup failure")
                elif query.startswith("DROP ROLE "):
                    roles.append(query.split()[-1])
                return "0"

            with patch.object(cache_matrix, "sql", side_effect=database), \
                    patch.object(cache_matrix, "command", side_effect=RuntimeError("foreground migration failure")):
                with self.assertRaisesRegex(RuntimeError, "foreground migration failure"):
                    matrix.cell(0, 0, "disabled", "derivation", None, None, None, None, None, None)
            self.assertEqual(dropped, created)
            self.assertEqual(len(roles), 1)
            self.assertEqual(fixture.env, {"PGDATABASE": "original"})
            row = json.loads((fixture.base / "report.json").read_text())["cells"][0]
            self.assertEqual(row["status"], "failed")
            self.assertEqual(row["failure"], "RuntimeError")
            self.assertEqual(row["cleanup_errors"], ["OSError"])

    def test_preparation_uses_the_live_owned_image_and_refuses_a_stopped_publisher(self):
        process = SimpleNamespace(identifier="d" * 64, state=Mock(return_value={"Running": True}))
        fixture = SimpleNamespace(results={}, daemons={"publisher": process})
        matrix = Matrix(fixture, load_config(ROOT / "tests/fixtures/cache-matrix.json"))
        with patch.object(cache_matrix, "command", return_value=SimpleNamespace(returncode=0)) as external:
            matrix.prepare("publisher", "create", "matrix/history", "alice")
        self.assertEqual(external.call_args.args[0],
                         ["docker", "exec", process.identifier, "/usr/local/bin/git-rs", "create", "matrix/history", "alice"])
        process.state.return_value = {"Running": False}
        with patch.object(cache_matrix, "command") as external:
            with self.assertRaisesRegex(AssertionError, "preparation runtime is not running"):
                matrix.prepare("publisher", "migrate")
        external.assert_not_called()

    def test_wire_close_reaps_live_forwarding_owners_after_counting_actual_bytes(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(5)
        self.addCleanup(listener.close)
        errors = []

        def upstream():
            try:
                with listener.accept()[0] as peer:
                    peer.settimeout(5)
                    with peer.makefile("rb") as source:
                        self.assertEqual(source.read(4), b"ping")
                        peer.sendall(b"pong")
                        self.assertEqual(source.read(1), b"")
            except BaseException as error:
                errors.append(error)

        thread = threading.Thread(target=upstream)
        thread.start()
        proxy = WireProxy("127.0.0.1", listener.getsockname()[1])
        self.addCleanup(proxy.close)
        with socket.create_connection(("127.0.0.1", proxy.port), timeout=5) as client:
            client.sendall(b"ping")
            with client.makefile("rb") as response:
                self.assertEqual(response.read(4), b"pong")
                proxy.close()
                self.assertEqual(response.read(1), b"")
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(proxy.snapshot(), [4, 4])
        self.assertEqual(proxy.workers, set())


if __name__ == "__main__":
    unittest.main()
