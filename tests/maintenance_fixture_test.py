#!/usr/bin/env python3
"""Namespace ownership, interrupted setup and credential cleanup; no cluster required."""
import copy
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import maintenance_fixture as fixture


class Api:
    """Stateful API boundary, including create ambiguity and UID preconditions."""

    def __init__(self, directory):
        self.directory = directory
        self.namespaces = {"unrelated": {"name": "unrelated", "uid": "foreign", "labels": {}}}
        self.calls = []
        self.lose_create, self.fail_delete = False, False

    def __call__(self, argv, *, data=None, ok=True):
        self.calls.append((list(argv), data))
        arguments = argv[argv.index("kubectl") + 2:]
        if arguments[0] == "version":
            return self.result({"serverVersion": {"gitVersion": "v1.37.2+k3s1"}})
        if arguments[0] == "create" and "-f" in arguments:
            document = json.loads(data)
            assert document["kind"] == "Namespace"
            journals = list(self.directory.glob("*-fixture.json"))
            assert len(journals) == 1, "cleanup identity must precede resource creation"
            journal = json.loads(journals[0].read_text())
            assert journal["uid"] is None and journal["namespace"] == document["metadata"]["name"]
            metadata = document["metadata"]
            metadata["uid"] = "11111111-1111-1111-1111-111111111111"
            self.namespaces[metadata["name"]] = metadata
            if self.lose_create:
                raise subprocess.TimeoutExpired("namespace create", 10)
            return self.result({"metadata": metadata})
        if arguments[:2] == ["get", "namespace"]:
            metadata = self.namespaces.get(arguments[2])
            return self.result({"metadata": metadata}) if metadata else self.result(b"", code=1, error=b"NotFound")
        if arguments[:2] == ["delete", "--raw"]:
            if self.fail_delete:
                raise subprocess.TimeoutExpired("namespace delete", 10)
            namespace = arguments[2].rsplit("/", 1)[1]
            assert json.loads(data)["preconditions"]["uid"] == self.namespaces[namespace]["uid"]
            del self.namespaces[namespace]
            return self.result({})
        if arguments[:2] == ["wait", "--for=delete"]:
            assert arguments[2].removeprefix("namespace/") not in self.namespaces
            return self.result(b"deleted\n")
        raise AssertionError(arguments)

    @staticmethod
    def result(value, *, code=0, error=b""):
        return subprocess.CompletedProcess([], code, value if isinstance(value, bytes) else json.dumps(value).encode(), error)


class NamespaceContracts(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.api = Api(self.directory)
        self.config = self.directory / "kubeconfig"
        self.config.write_text("synthetic private config")
        boundary = patch.object(fixture, "command", self.api)
        boundary.start()
        self.addCleanup(boundary.stop)

    def test_lost_create_response_is_cleaned_from_the_preexisting_exact_journal(self):
        owner = fixture.NamespaceFixture("selected-cluster", self.directory)
        self.api.lose_create = True
        with self.assertRaises(subprocess.TimeoutExpired):
            owner.setup()
        self.assertIsNone(json.loads(owner.journal.read_text())["uid"])
        self.assertIn(owner.namespace, self.api.namespaces)
        fixture.cleanup(owner.journal)
        self.assertEqual(set(self.api.namespaces), {"unrelated"})
        self.assertFalse(owner.journal.exists())

    def test_replaced_uid_or_owner_never_deletes_the_namespace_or_credentials(self):
        owner = fixture.NamespaceFixture("selected-cluster", self.directory).setup()
        original = copy.deepcopy(self.api.namespaces[owner.namespace])
        for replacement in ({**original, "uid": "22222222-2222-2222-2222-222222222222"},
                            {**original, "labels": {fixture.LABEL: "f" * 32}}):
            with self.subTest(replacement=replacement):
                self.api.namespaces[owner.namespace] = replacement
                with self.assertRaisesRegex(AssertionError, "UID|foreign"):
                    fixture.cleanup(owner.journal)
                self.assertIn(owner.namespace, self.api.namespaces)
                self.assertTrue(owner.journal.exists())
                self.assertTrue(self.config.is_file())
        self.api.namespaces[owner.namespace] = original
        fixture.cleanup(owner.journal)
        self.assertEqual(set(self.api.namespaces), {"unrelated"})
        self.assertFalse(self.config.exists())

    def test_failed_delete_retains_evidence_and_a_later_independent_cleanup_finishes(self):
        owner = fixture.NamespaceFixture("selected-cluster", self.directory).setup()
        self.api.fail_delete = True
        with self.assertRaises(subprocess.TimeoutExpired):
            owner.close()
        self.assertTrue(owner.journal.is_file())
        self.assertTrue(self.config.is_file())
        self.api.fail_delete = False
        fixture.cleanup(owner.journal)
        self.assertFalse(owner.journal.exists())
        self.assertFalse(self.config.exists())
        self.assertEqual(set(self.api.namespaces), {"unrelated"})

    def test_linked_or_world_readable_cleanup_journal_is_rejected_before_api_access(self):
        owner = fixture.NamespaceFixture("selected-cluster", self.directory).setup()
        owner.journal.chmod(0o644)
        before = len(self.api.calls)
        with self.assertRaises(AssertionError):
            fixture.cleanup(owner.journal)
        self.assertEqual(len(self.api.calls), before)
        owner.journal.chmod(0o600)
        linked = self.directory / "linked.json"
        linked.symlink_to(owner.journal)
        with self.assertRaises(OSError):
            fixture.cleanup(linked)
        self.assertEqual(len(self.api.calls), before)
        owner.close()

    def test_confirmed_cluster_removal_only_cleans_credentials_for_its_exact_immutable_id(self):
        identity = "c" * 64
        owner = fixture.NamespaceFixture(identity, self.directory).setup()
        before = len(self.api.calls)
        with self.assertRaises(AssertionError):
            fixture.cleanup(owner.journal, destroyed_cluster="d" * 64)
        self.assertTrue(owner.journal.exists())
        self.assertTrue(self.config.exists())
        self.assertEqual(len(self.api.calls), before)
        # The supervisor has removed this cluster. No API request can be used to
        # confirm namespace deletion now; the preexisting immutable ID binds it.
        fixture.cleanup(owner.journal, destroyed_cluster=identity)
        self.assertFalse(owner.journal.exists())
        self.assertFalse(self.config.exists())
        self.assertEqual(len(self.api.calls), before)


class ControllerClientContracts(unittest.TestCase):
    def test_namespace_requests_use_the_bound_external_client_and_private_config(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = fixture.NamespaceFixture("a" * 64, directory)
            environment = {"GIT_RS_TEST_KUBECTL": "/usr/local/bin/kubectl",
                           "GIT_RS_TEST_KUBECONFIG": "/private/controller-kubeconfig.json",
                           "GIT_RS_TEST_CLUSTER_CONTAINER": "a" * 64}
            with patch.dict(os.environ, environment), patch.object(fixture, "command") as endpoint:
                owner.kubectl("get", "namespace", owner.namespace)
            self.assertEqual(endpoint.call_args.args[0], ["/usr/local/bin/kubectl", "--kubeconfig",
                "/private/controller-kubeconfig.json", "--request-timeout=10s", "get", "namespace", owner.namespace])

    def test_a_client_bound_to_another_cluster_fails_before_any_api_request(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = fixture.NamespaceFixture("a" * 64, directory)
            environment = {"GIT_RS_TEST_KUBECTL": "/usr/local/bin/kubectl",
                           "GIT_RS_TEST_KUBECONFIG": "/private/controller-kubeconfig.json",
                           "GIT_RS_TEST_CLUSTER_CONTAINER": "b" * 64}
            with patch.dict(os.environ, environment), patch.object(fixture, "command") as endpoint:
                with self.assertRaisesRegex(AssertionError, "client cluster"):
                    owner.kubectl("get", "namespace", owner.namespace)
            endpoint.assert_not_called()


if __name__ == "__main__":
    unittest.main()
