#!/usr/bin/env python3
"""Image identity evidence includes init/terminated containers without native tools."""
import copy
import json
import os
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from kubernetes_processes import PodProcessWatch, ProcessInventory


class PodIdentityContracts(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.images = {role: {"reference": f"runtime.fixture.invalid/{role}@sha256:" + digit * 64,
                             "docker_id": "sha256:" + digit * 64, "cri_id": "sha256:" + other * 64}
                       for role, digit, other in (("runtime", "a", "b"), ("external-client-oracle", "c", "d"))}
        self.inventory = ProcessInventory(self.root, self.images)
        self.addCleanup(self.inventory.close)

    def pod(self):
        image = self.images["runtime"]
        return {"metadata": {"uid": "pod-1"},
                "spec": {"containers": [{"name": "backend", "image": image["reference"]}],
                         "initContainers": [{"name": "private-directories", "image": image["reference"]}]},
                "status": {"initContainerStatuses": [{"name": "private-directories", "containerID": "containerd://" + "1" * 64,
                    "imageID": image["reference"], "state": {"terminated": {"exitCode": 0}}, "restartCount": 0}],
                    "containerStatuses": [{"name": "backend", "containerID": "containerd://" + "2" * 64,
                    "imageID": image["cri_id"], "state": {"running": {}}, "restartCount": 0}]}}

    def test_completed_init_and_terminated_container_identities_survive_without_a_live_pid(self):
        pod = self.pod()
        self.inventory.record(pod)
        self.inventory.record(copy.deepcopy(pod))
        pod["status"]["containerStatuses"][0]["state"] = {"terminated": {"exitCode": 0}}
        self.inventory.record(pod)
        self.inventory.close()
        rows = [json.loads(line) for line in self.inventory.path.read_text().splitlines()]
        self.assertEqual({row["id"] for row in rows}, {"1" * 64, "2" * 64})
        self.assertTrue(all(row["role"] == "runtime" and row["image"] == self.images["runtime"] for row in rows))
        self.assertEqual(self.inventory.path.stat().st_mode & 0o777, 0o600)

    def test_restart_snapshots_require_all_container_ids_and_successful_migration_jobs(self):
        pods = []
        for index in range(4):
            pod = self.pod()
            pod["metadata"]["uid"] = f"pod-{index}"
            for offset, key in enumerate(("containerStatuses", "initContainerStatuses")):
                pod["status"][key][0]["containerID"] = "containerd://" + format(2 * index + offset, "064x")
            pods.append(pod)
        self.inventory.expect_serving(pods[:2], ssh=False)
        self.inventory.expect_serving(pods[2:], ssh=False)
        for pod in pods[:3]:
            self.inventory.record(pod)
        with self.assertRaisesRegex(AssertionError, "missing from watch"):
            self.inventory.verify(1)
        wrong = copy.deepcopy(pods[3])
        wrong["spec"]["containers"][0]["image"] = "another-image"
        with self.assertRaisesRegex(AssertionError, "unexpected application"):
            self.inventory.record(wrong)
        self.inventory.record(pods[3])
        migration = self.pod()
        migration["metadata"] = {"uid": "migration-pod", "ownerReferences": [
            {"kind": "Job", "name": "backend-migrate-a12345b67890", "controller": True, "uid": "install"}]}
        del migration["spec"]["initContainers"], migration["status"]["initContainerStatuses"]
        migration["spec"]["containers"][0]["name"] = "migrate"
        status = migration["status"]["containerStatuses"][0]
        status["name"] = "migrate"
        self.inventory.record(migration)
        with self.assertRaisesRegex(AssertionError, "migration Job"):
            self.inventory.verify(1)
        status["state"] = {"terminated": {"exitCode": 0}}
        self.inventory.record(migration)
        self.inventory.record(migration)
        self.inventory.verify(1)
        with self.assertRaisesRegex(AssertionError, "migration Job"):
            self.inventory.verify(2)

    def test_image_mismatch_and_hidden_restart_do_not_produce_accepted_evidence(self):
        for field, value in (("imageID", "sha256:" + "f" * 64), ("restartCount", 1), ("containerID", "containerd://short")):
            with self.subTest(field=field):
                pod = self.pod()
                pod["status"]["containerStatuses"][0][field] = value
                with self.assertRaises(AssertionError):
                    self.inventory.record(pod)
        self.assertEqual(self.inventory.containers, {})

    def test_the_same_container_id_cannot_change_from_server_to_external_oracle(self):
        self.inventory.record(self.pod())
        oracle = self.images["external-client-oracle"]
        pod = {"metadata": {"uid": "oracle"},
               "spec": {"containers": [{"name": "oracle", "image": oracle["reference"]}]},
               "status": {"containerStatuses": [{"name": "oracle", "containerID": "containerd://" + "2" * 64,
                           "imageID": oracle["cri_id"], "restartCount": 0}]}}
        with self.assertRaisesRegex(AssertionError, "binding changed"):
            self.inventory.record(pod)

    def test_a_restart_failure_retains_only_bounded_identity_and_termination_diagnostics(self):
        pod = self.pod()
        pod["metadata"]["name"] = "synthetic-backend"
        status = pod["status"]["containerStatuses"][0]
        status.update(restartCount=1, lastState={"terminated": {
            "reason": "OOMKilled", "exitCode": 137, "message": "sensitive application stderr"}})
        with self.assertRaisesRegex(AssertionError, "unrecorded container restart") as failure:
            self.inventory.record(pod)
        message = str(failure.exception)
        self.assertIn("synthetic-backend", message)
        self.assertIn("OOMKilled", message)
        self.assertIn("137", message)
        self.assertNotIn("sensitive application stderr", message)
        self.assertEqual(self.inventory.containers, {})

    def watch(self, responses):
        # Real pipes preserve byte-stream/EOF semantics; only the external
        # Docker/Kubernetes endpoint is replaced. No native process is spawned.
        complete = threading.Event()
        requests = []

        class Response:
            def __init__(self, payload):
                self.returncode = 0
                self.stdout = self.pipe(payload)
                self.stderr = self.pipe(b"")

            def pipe(self, payload):
                reader, writer = os.pipe()
                os.write(writer, payload)
                os.close(writer)
                return os.fdopen(reader, "rb", buffering=0)

            def wait(self, **_):
                return self.returncode

            def poll(self):
                return self.returncode

            def kill(self):
                self.returncode = -9

        def endpoint(arguments, **_):
            requests.append(arguments)
            index = len(requests) - 1
            if index == len(responses) - 1:
                complete.set()
            return Response(responses[min(index, len(responses) - 1)])

        cluster = SimpleNamespace(container="owned-k3s", namespace="owned-namespace",
            kubectl=lambda *_: SimpleNamespace(stdout=b'{"metadata":{"resourceVersion":"10"},"items":[]}'))
        # The existing inventory tests have their own output file.
        directory = self.root / "watch"
        directory.mkdir(mode=0o700)
        boundary = patch("kubernetes_processes.subprocess.Popen", side_effect=endpoint)
        boundary.start()
        self.addCleanup(boundary.stop)
        watch = PodProcessWatch(cluster, directory, self.images)
        self.assertTrue(complete.wait(timeout=2), "watch endpoint did not receive the final response")
        return watch, requests

    def test_watch_resumes_the_last_version_and_refuses_an_expired_history_instead_of_relisting(self):
        pod = self.pod()
        pod["metadata"].update(namespace="owned-namespace", resourceVersion="11")
        added = json.dumps({"type": "ADDED", "object": pod}).encode() + b"\n"
        expired = b'{"type":"ERROR","object":{"code":410,"reason":"Expired"}}\n'
        watch, requests = self.watch([added, expired])
        with self.assertRaisesRegex(AssertionError, "failed or expired"):
            watch.close()
        self.assertIn("resourceVersion=10", requests[0][-2])
        self.assertIn("resourceVersion=11", requests[1][-2])
        rows = [json.loads(line) for line in watch.inventory.path.read_text().splitlines()]
        self.assertEqual({row["id"] for row in rows}, {"1" * 64, "2" * 64})

    def test_truncated_watch_record_invalidates_the_evidence(self):
        watch, _ = self.watch([b'{"type":"ADDED"'])
        with self.assertRaisesRegex(AssertionError, "truncated"):
            watch.close()

    def test_external_watch_keeps_the_same_resume_and_expiry_contract(self):
        environment = {"GIT_RS_TEST_KUBECTL": "/usr/local/bin/kubectl",
                       "GIT_RS_TEST_KUBECONFIG": "/private/controller-kubeconfig.json",
                       "GIT_RS_TEST_CLUSTER_CONTAINER": "owned-k3s"}
        expired = b'{"type":"ERROR","object":{"code":410,"reason":"Expired"}}\n'
        with patch.dict(os.environ, environment):
            watch, requests = self.watch([expired])
            with self.assertRaisesRegex(AssertionError, "failed or expired"):
                watch.close()
        self.assertEqual(requests[0][:3], ["/usr/local/bin/kubectl", "--kubeconfig",
                                         "/private/controller-kubeconfig.json"])
        self.assertIn("resourceVersion=10", requests[0][-2])


if __name__ == "__main__":
    unittest.main()
