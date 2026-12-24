"""Exact-owned Kubernetes namespaces for the deployment smoke test.

The selected Kubernetes 1.37 cluster is supplied by the supervisor. No cluster
lifecycle, administrative kubeconfig or external credential plugin reaches a
backend container. The non-secret journal supports independent exact cleanup.
"""
import argparse
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import uuid


LABEL = "git-rs.smoke-fixture"
PREFIX = "git-rs-smoke-"


def command(arguments, *, data=None, ok=True):
    environment = dict(os.environ, DOCKER_HOST="unix:///var/run/docker.sock")
    environment.pop("DOCKER_CONTEXT", None)
    result = subprocess.run(list(map(str, arguments)), input=data, capture_output=True, timeout=70, env=environment)
    if ok and result.returncode:
        raise RuntimeError(f"namespace fixture API command failed ({result.returncode})")
    return result


def kubectl_command(cluster, *arguments):
    executable = os.environ.get("GIT_RS_TEST_KUBECTL")
    if executable:
        assert cluster == os.environ["GIT_RS_TEST_CLUSTER_CONTAINER"], "external client cluster differs"
        config = os.environ["GIT_RS_TEST_KUBECONFIG"]
        assert Path(executable).is_absolute() and Path(config).is_absolute()
        return [executable, "--kubeconfig", config, *arguments]
    return ["docker", "exec", "-i", cluster, "kubectl", *arguments]


class NamespaceFixture:
    def __init__(self, cluster, directory):
        assert re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", cluster)
        self.cluster = cluster
        self.directory = Path(directory).resolve(strict=True)
        metadata = self.directory.stat()
        assert stat.S_ISDIR(metadata.st_mode) and metadata.st_uid == os.getuid() and metadata.st_mode & 0o777 == 0o700
        self.token = uuid.uuid4().hex
        self.namespace = PREFIX + self.token
        self.uid = None
        self.journal = self.directory / "smoke-fixture.json"

    def kubectl(self, *arguments, **options):
        return command(kubectl_command(self.cluster, "--request-timeout=10s", *arguments), **options)

    def save(self):
        value = {"format": 1, "kind": "smoke", "cluster": self.cluster, "namespace": self.namespace,
                 "owner": self.token, "uid": self.uid}
        temporary = self.journal.with_suffix(".partial")
        with temporary.open("x", encoding="utf-8") as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump(value, stream)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(self.journal)
        descriptor = os.open(self.directory, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def setup(self):
        assert not self.journal.exists()
        version = json.loads(self.kubectl("version", "-o", "json").stdout)["serverVersion"]["gitVersion"]
        assert re.fullmatch(r"v1\.37\.[0-9]+(?:[+.-].*)?", version), "Kubernetes 1.37 is required"
        self.save()  # Before the first potentially ambiguous resource creation.
        namespace = {"apiVersion": "v1", "kind": "Namespace",
                     "metadata": {"name": self.namespace, "labels": {LABEL: self.token}}}
        created = json.loads(self.kubectl("create", "-f", "-", "-o", "json", data=json.dumps(namespace).encode()).stdout)
        self.uid = created["metadata"]["uid"]
        self.save()
        return self

    def cleanup_local(self):
        (self.directory / "kubeconfig").unlink(missing_ok=True)

    def close(self):
        if not self.journal.exists():
            return
        current = self.kubectl("get", "namespace", self.namespace, "-o", "json", ok=False)
        if not current.returncode:
            metadata = json.loads(current.stdout)["metadata"]
            assert metadata.get("labels", {}).get(LABEL) == self.token, "foreign fixture namespace"
            assert self.uid is None or metadata["uid"] == self.uid, "fixture namespace UID changed"
            options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": metadata["uid"]}}
            self.kubectl("delete", "--raw", "/api/v1/namespaces/" + self.namespace, "-f", "-",
                         data=json.dumps(options).encode())
            self.kubectl("wait", "--for=delete", "namespace/" + self.namespace, "--timeout=60s")
        else:
            assert b"NotFound" in current.stderr, "fixture namespace cleanup unconfirmed"
        self.cleanup_local()
        self.journal.unlink()


def cleanup(path, *, destroyed_cluster=None):
    """Clean an exact namespace, or its files after its owned cluster is removed.

    The supervisor-only alternative requires the exact immutable Docker ID from
    the namespace journal. Its caller must have confirmed removal of that owned
    cluster; a name, replacement cluster or API failure is not such confirmation.
    """
    path = Path(path)
    parent = path.parent.stat()
    assert stat.S_ISDIR(parent.st_mode) and parent.st_uid == os.getuid() and parent.st_mode & 0o777 == 0o700
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "r") as stream:
        metadata = os.fstat(stream.fileno())
        assert stat.S_ISREG(metadata.st_mode) and metadata.st_uid == os.getuid() and metadata.st_mode & 0o777 == 0o600
        data = stream.read(4097)
    assert len(data) <= 4096
    value = json.loads(data)
    assert value["format"] == 1 and re.fullmatch(r"[0-9a-f]{32}", value["owner"])
    assert value["kind"] == "smoke" and value["namespace"] == PREFIX + value["owner"]
    assert value["uid"] is None or re.fullmatch(r"[A-Za-z0-9-]{1,64}", value["uid"])
    fixture = NamespaceFixture(value["cluster"], path.parent)
    fixture.token, fixture.namespace, fixture.uid = value["owner"], value["namespace"], value["uid"]
    assert fixture.journal == path.resolve(), "unexpected cleanup journal name"
    if destroyed_cluster is None:
        fixture.close()
    else:
        assert re.fullmatch(r"[0-9a-f]{64}", destroyed_cluster) and fixture.cluster == destroyed_cluster
        fixture.cleanup_local()
        fixture.journal.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cleanup", type=Path, required=True, help="private exact-namespace cleanup journal")
    cleanup(parser.parse_args().cleanup)


if __name__ == "__main__":
    main()
