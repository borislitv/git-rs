#!/usr/bin/env python3
"""Regression coverage for process ownership at the procfs read boundary."""
import errno
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from integration import Fixture, check_negotiation, correlated_transports, main, process_owned


class ProcessOwnershipTests(unittest.TestCase):
    def test_equal_container_pids_do_not_join_unrelated_timing_records(self):
        def row(kind, name):
            return (f"git_rs_timing level=debug pid=7 operation=1 kind={kind} name={name} "
                    "elapsed_ms=1.000 duration_ms=0.010 outcome=success\n")

        with tempfile.TemporaryDirectory() as directory:
            a, b = Path(directory) / "a.log", Path(directory) / "b.log"
            partial = row("stage", "lease_commit") + row("stage", "catalog_read") + row("request", "http")
            a.write_text(partial)
            b.write_text(row("stage", "lease_release"))
            self.assertEqual(correlated_transports([a, b]), set())
            a.write_text(partial + row("stage", "lease_release"))
            self.assertEqual(correlated_transports([a, b]), {"http"})

    def test_native_packet_trace_must_show_the_negotiated_version(self):
        tip = b"1" * 40
        v0 = b"packet:          git< " + tip + b" HEAD\\0multi_ack\n"
        check_negotiation(v0, "0", tip)
        for protocol in ("1", "2"):
            trace = b"packet:    fetch< version " + protocol.encode() + b"\n"
            check_negotiation(trace, protocol, tip)
            with self.assertRaises(AssertionError):
                check_negotiation(v0 + trace.replace(b"<", b">"), protocol, tip)
            with self.assertRaises(AssertionError):
                check_negotiation(trace + v0, "0", tip)

    def test_disappearance_before_or_during_read_is_not_owned(self):
        for error in (FileNotFoundError(errno.ENOENT, "gone"),
                      ProcessLookupError(errno.ESRCH, "exited during read")):
            with self.subTest(error=type(error).__name__):
                with patch("integration.Path.read_text", side_effect=error):
                    self.assertFalse(process_owned({"pid": 123, "startTicks": 987}))

    def test_pid_reuse_is_not_the_original_worker(self):
        # Linux stat fields 1..22, including a closing parenthesis in comm.
        stat = "123 (worker name)) S 1 123 123 0 0 0 0 0 0 0 0 0 0 0 20 0 1 0 987\n"
        with patch("integration.Path.read_text", return_value=stat):
            self.assertTrue(process_owned({"pid": 123, "startTicks": 987}))
            self.assertFalse(process_owned({"pid": 123, "startTicks": 986}))

    def test_permission_error_is_not_reported_as_reaped(self):
        error = PermissionError(errno.EACCES, "procfs denied")
        with patch("integration.Path.read_text", side_effect=error):
            with self.assertRaises(PermissionError):
                process_owned({"pid": 123, "startTicks": 987})


class FixtureCleanupTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.fixture = Fixture(Path(temporary.name), "/unused/git-rs")

    def test_hwm_preserves_the_peak_and_limit_across_restarts(self):
        fixture = self.fixture
        warm, cold = Mock(), Mock()
        warm.poll.return_value = cold.poll.return_value = None
        fixture.process_status = Mock(side_effect=["VmHWM: 81920 kB", "VmHWM: 4096 kB", "VmHWM: 71680 kB"])
        fixture.daemons["a"] = warm
        fixture.record_memory(128 << 20, phase="warm", required=("a",))
        fixture.daemons["a"] = cold
        fixture.record_memory(phase="cold", required=("a",))
        self.assertEqual(fixture.results["maximum_rust_daemon_hwm_bytes"], 80 << 20)
        self.assertEqual(fixture.results["rust_daemon_hwm_limit_bytes"], 128 << 20)
        phases = fixture.results["rust_daemon_hwm_by_phase"]
        self.assertEqual(phases["warm"]["peaks_bytes"]["a"], 80 << 20)
        self.assertEqual(phases["cold"]["peaks_bytes"]["a"], 4 << 20)
        with self.assertRaises(AssertionError):
            fixture.record_memory(phase="over-limit", required=("a",))
        cold.poll.return_value = 1
        with self.assertRaises(AssertionError):
            fixture.record_memory(phase="lost", required=("a",))

    def test_integration_only_prints_the_final_report_after_cleanup(self):
        fixture = self.fixture
        fixture.runtime = object()
        fixture.setup = Mock()
        for failed in (False, True):
            directory = fixture.base / ("failed" if failed else "passed")
            args = ["integration.py", "--fixture-dir", str(directory), "--upload-core-only",
                    "--runtime-image", "runtime", "--runtime-fixture-image", "fixture", "--revision", "synthetic"]
            with (patch("integration.ROOT", fixture.base), patch("integration.Fixture", return_value=fixture),
                  patch("integration.upload_core_test"), patch("sys.argv", args), patch("builtins.print") as output):
                if failed:
                    process = Mock()
                    process.poll.side_effect = OSError("synthetic cleanup error")
                    fixture.processes = [process]
                    with self.assertRaisesRegex(OSError, "synthetic cleanup error"):
                        main()
                    output.assert_not_called()
                else:
                    main()
                    output.assert_called_once()
                    self.assertEqual(json.loads(output.call_args.args[0]), fixture.results)
                saved = json.loads((directory / "report.json").read_text())
                self.assertEqual(saved, fixture.results)
                self.assertEqual(saved["status"], "failed" if failed else "passed")

    def test_relabelled_container_is_not_removed_or_reported_as_clean(self):
        fixture = self.fixture
        identifier = "d" * 64
        fixture.containers_started = True
        fixture.containers.append(identifier)

        def daemon(arguments, **_):
            if arguments[1] == "inspect":
                result = [{"Id": identifier, "Config": {"Labels": {"git-rs.integration-fixture": "foreign"}}}]
                return subprocess.CompletedProcess(arguments, 0, json.dumps(result).encode(), b"")
            self.assertEqual(arguments[1], "ps", "must not remove a foreign container")
            return subprocess.CompletedProcess(arguments, 0, b"", b"")

        with patch("integration.command", side_effect=daemon):
            with self.assertRaisesRegex(AssertionError, "foreign integration container"):
                fixture.close()
        self.assertNotIn("owned_containers_removed", fixture.results)
        self.assertEqual(fixture.results["status"], "failed")

    def test_one_failed_stop_does_not_skip_other_actual_owners(self):
        failed, healthy, log = Mock(), Mock(), Mock()
        failed.poll.return_value = healthy.poll.return_value = None
        failed.terminate.side_effect = OSError("synthetic stop failure")
        self.fixture.processes = [healthy, failed]
        self.fixture.logs = [log]
        with self.assertRaisesRegex(OSError, "synthetic stop failure"):
            self.fixture.close()
        healthy.terminate.assert_called_once()
        healthy.wait.assert_called_once_with(timeout=5)
        failed.wait.assert_called_once_with(timeout=5)
        log.close.assert_called_once()

    def test_cleanup_failure_preserves_the_foreground_error(self):
        process = Mock()
        process.poll.side_effect = PermissionError("synthetic ownership inspection failure")
        self.fixture.processes = [process]
        with self.assertRaisesRegex(RuntimeError, "foreground failure") as failure:
            try:
                raise RuntimeError("foreground failure")
            finally:
                self.fixture.close()
        process.wait.assert_called_once_with(timeout=5)
        self.assertIn("PermissionError", failure.exception.__notes__[0])
        self.assertEqual(self.fixture.results["status"], "failed")

    def test_failed_work_cannot_leave_a_passed_report_after_successful_cleanup(self):
        self.fixture.results["status"] = "passed"
        with self.assertRaisesRegex(RuntimeError, "foreground failure"):
            try:
                raise RuntimeError("foreground failure")
            finally:
                self.fixture.close()
        self.assertEqual(self.fixture.results["status"], "failed")


if __name__ == "__main__":
    unittest.main()
