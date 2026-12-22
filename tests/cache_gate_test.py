#!/usr/bin/env python3
"""Fast public-controller observability checks; no Cargo, Docker or services."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cache_gate


class CacheGateTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / "tests").mkdir()
        debug = self.root / "target/debug"
        (debug / "examples").mkdir(parents=True)
        (debug / "deps").mkdir()
        for name in ("git-rs", "examples/cache-process", "deps/cache_contract-aa",
                     "deps/cache_coordinator-bb", "deps/cache_budget-cc"):
            path = debug / name
            path.write_text("#!/bin/sh\nexit 99\n")
            path.chmod(0o700)
        for script in ("derived_cache.py", "cache_storage_cost_test.py", "cache_storage_cost.py"):
            (self.root / "tests" / script).write_text("print('synthetic success')\n")
        self.invocation = "a" * 32
        self.directory = self.root / ".local" / ("cache-gate-" + self.invocation)

    def invoke(self, output, *options):
        with patch.object(cache_gate, "ROOT", self.root), patch.dict(os.environ, {
                "INVOCATION_ID": self.invocation, "SYNTHETIC_TEST_TOKEN": "synthetic-redaction-marker"}), \
                patch("sys.argv", ["cache_gate.py", "run", "--target-dir", str(self.root / "target"), *options]), \
                patch.object(cache_gate.signal, "signal"), \
                patch.object(cache_gate, "cleanup") as cleanup, contextlib.redirect_stdout(output):
            try:
                cache_gate.main()
            finally:
                cleanup.assert_called_once_with("git-rs.cache-gate=" + self.invocation)

    def test_failed_child_exposes_bounded_safe_tail_and_retains_full_log(self):
        (self.root / "tests/derived_cache.py").write_text(
            "import os, sys\n"
            "print('x' * 40000, flush=True)\n"
            "print('synthetic stdout assertion', flush=True)\n"
            "print('synthetic stderr assertion ::error::not-a-workflow-command ' + "
            "os.environ['SYNTHETIC_TEST_TOKEN'], file=sys.stderr, flush=True)\n"
            "sys.exit(7)\n")
        output = io.StringIO()
        with self.assertRaisesRegex(RuntimeError, "exited 7"):
            self.invoke(output)
        console = output.getvalue()
        self.assertIn("synthetic stdout assertion", console)
        self.assertIn("synthetic stderr assertion", console)
        self.assertIn("[REDACTED]", console)
        self.assertNotIn("synthetic-redaction-marker", console)
        excerpts = [line.removeprefix("cache-gate | ") for line in console.splitlines()
                    if line.startswith("cache-gate | ")]
        self.assertEqual(len(excerpts), 1)
        self.assertLessEqual(len(excerpts[0].encode()), cache_gate.FAILURE_EXCERPT_BYTES)
        self.assertFalse(any(line.startswith("::") for line in console.splitlines()))
        log = (self.directory / "0.log").read_text()
        self.assertGreater(len(log), 40000)
        self.assertIn("synthetic-redaction-marker", log)
        report = json.loads((self.directory / "report.json").read_text())
        self.assertFalse(report["completed"])
        self.assertEqual(report["stages"][0]["exception"], "RuntimeError")
        self.assertEqual(report["stages"][0]["script"], "derived_cache.py")
        self.assertFalse((self.directory / "1.log").exists())

    def test_success_retains_all_logs_without_failure_excerpt(self):
        output = io.StringIO()
        self.invoke(output)
        report = json.loads((self.directory / "report.json").read_text())
        self.assertTrue(report["completed"])
        self.assertEqual(len(report["stages"]), 3)
        self.assertTrue(all(stage["completed"] for stage in report["stages"]))
        for index in range(3):
            self.assertEqual((self.directory / f"{index}.log").read_text(), "synthetic success\n")
        self.assertNotIn("cache-gate | ", output.getvalue())

    def test_preloaded_gate_cannot_pull_at_fixture_creation(self):
        from derived_cache import Fixture
        from integration import S3_IMAGE

        # Model a daemon where a pinned image can only be started locally;
        # creating it with a pull-capable policy is forbidden in measurement.
        calls = []

        def local_only(argv):
            self.assertEqual(argv[-1], S3_IMAGE)
            self.assertIn("--pull=never", argv)
            calls.append(argv)
            return SimpleNamespace(stdout=b"fixture-id\n")

        with patch.object(Fixture, "__init__", return_value=None), \
                patch("derived_cache.run", side_effect=local_only), \
                patch.dict(os.environ, {"GIT_RS_TEST_CACHE_PRELOADED_IMAGES": "1"}):
            fixture = Fixture(None)
            fixture.identity, fixture.cpus, fixture.containers = "synthetic", "0,1", []
            self.assertEqual(fixture.container("256m", .25, 32, [S3_IMAGE]), "fixture-id")
            self.assertEqual(fixture.containers, ["fixture-id"])
        self.assertEqual(len(calls), 1)
        suite = self.root / "tests" / "derived_cache.py"
        suite.write_text("import os\n"
                         "assert os.environ['GIT_RS_TEST_CACHE_PRELOADED_IMAGES'] == '1'\n"
                         "assert os.environ['DOCKER_HOST'] == 'unix:///var/run/docker.sock'\n")
        self.invoke(io.StringIO(), "--preloaded-images")

    def test_only_a_confirmed_not_found_proves_cache_object_deletion(self):
        from derived_cache import Fixture

        fixture = object.__new__(Fixture)
        fixture.endpoint = "http://127.0.0.1:1"
        for code, status in ((22, b"404"), (0, b"200"), (22, b"403"), (22, b"503"), (28, b"404"), (7, b"000")):
            reply = SimpleNamespace(returncode=code, stdout=status)
            with self.subTest(code=code, status=status), patch("derived_cache.run", return_value=reply) as curl:
                if (code, status) == (22, b"404"):
                    self.assertIs(fixture.object_request("GET", "derived-test", "retired", ok=False), reply)
                else:
                    with self.assertRaisesRegex(AssertionError, "missing S3 object"):
                        fixture.object_request("GET", "derived-test", "retired", ok=False)
                self.assertIn("--fail", curl.call_args.args[0])
                self.assertIn("%{http_code}", curl.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
