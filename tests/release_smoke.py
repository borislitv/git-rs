#!/usr/bin/env python3
"""Push, clone and warm a tiny repository at / on the exact Git-free release image."""
import argparse
import base64
from contextlib import ExitStack
import http.client
import os
from pathlib import Path
import secrets
import tempfile
import uuid
from xml.etree import ElementTree

from integration import PG_IMAGE, S3_IMAGE, wait_for
from runtime_process import inspect_image, run
from warm_reconcile_runtime import parse_key


S3_HOST = "s3.smoke.svc.cluster.local"
BUCKET = "release-smoke"
PAYLOAD = b"synthetic release smoke\n"


def dispose(container):
    # Give the fixture's entrypoint time to exit and reap its children before removal.
    run(["docker", "stop", "--time", "5", container], timeout=30)
    run(["docker", "rm", "-v", container], timeout=30)


def start(stack, network, image, options, *arguments):
    container = run(["docker", "create", "--pull=never", "--network", network,
                     "--cpus", "2", "--memory", "768m", "--pids-limit", "128",
                     *options, image, *arguments]).stdout.decode().strip()
    stack.callback(dispose, container)
    run(["docker", "start", container])
    return container


def port(container, target):
    value = run(["docker", "port", container, target]).stdout.decode().strip().split(":")
    assert len(value) == 2 and value[0] == "127.0.0.1", "fixture listener is not loopback-only"
    return int(value[1])


def challenged(listener):
    connection = http.client.HTTPConnection("127.0.0.1", listener, timeout=2)
    try:
        connection.request("GET", "/info/refs?service=git-upload-pack")
        response = connection.getresponse()
        return response.status == 401 and response.getheader("WWW-Authenticate", "").startswith("Basic ")
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def push_and_clone(directory, listener, token):
    auth = base64.b64encode(f"writer:{token}".encode()).decode()
    env = {
        "PATH": os.environ["PATH"], "HOME": str(directory), "LC_ALL": "C",
        "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0",
        "GIT_AUTHOR_NAME": "Synthetic Author", "GIT_COMMITTER_NAME": "Synthetic Author",
        "GIT_AUTHOR_EMAIL": "author@example.invalid", "GIT_COMMITTER_EMAIL": "author@example.invalid",
        "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.extraHeader",
        "GIT_CONFIG_VALUE_0": f"Authorization: Basic {auth}",
    }

    def git(*args):
        return run(["git", *args], env=env, timeout=30).stdout

    source, clone = directory / "source", directory / "clone"
    remote = f"http://127.0.0.1:{listener}/"
    git("init", "--quiet", "-b", "main", source)
    for data in (b"first revision\n", PAYLOAD):
        (source / "file.txt").write_bytes(data)
        git("-C", source, "add", "file.txt")
        git("-C", source, "commit", "--quiet", "-m", "Synthetic release smoke")
    git("-C", source, "push", "--quiet", remote, "HEAD:refs/heads/main")
    git("clone", "--quiet", "--single-branch", "-b", "main", remote, clone)
    tip = git("-C", source, "rev-parse", "HEAD")
    assert git("-C", clone, "rev-parse", "HEAD") == tip
    assert (clone / "file.txt").read_bytes() == PAYLOAD
    # Use the credential protocol rather than putting the token on the
    # command line. The isolated HOME is removed with this fixture.
    del env["GIT_CONFIG_COUNT"], env["GIT_CONFIG_KEY_0"], env["GIT_CONFIG_VALUE_0"]
    git("-C", clone, "config", "credential.helper", "store")
    run(["git", "-C", clone, "credential", "approve"], env=env,
        input=f"url={remote}\nusername=writer\npassword={token}\n\n".encode())
    git("-C", clone, "config", "rblame.url", remote)
    expected = git("-C", clone, "blame", "--root", "--line-porcelain", "HEAD", "--", "file.txt")
    actual = git("-C", clone, "rblame", "--require-server", "--line-porcelain", "HEAD", "--", "file.txt")
    assert actual == expected and PAYLOAD in actual, "native/remote release blame mismatch"
    return bytes.fromhex(tip.decode("ascii"))


def reader_body_ready(pg, namespace, repository, epoch, tip):
    # Inspect the cache independently of the warmer's selection log. The earlier
    # rblame requested the writer's scope, not the configured reader's scope.
    query = ("SELECT encode(j.canonical,'hex'),encode(d.key_hash,'hex') "
             "FROM git_rs_cache.directory d JOIN git_rs_cache.jobs j USING(namespace,key_hash) "
             "JOIN git_rs_cache.manifest_roots m ON m.namespace=d.namespace AND m.payload=d.payload "
             f"WHERE d.namespace='{namespace}' AND m.kind=1 AND d.state='ready' "
             "AND d.expires_at>clock_timestamp() "
             "AND position(convert_to('complete-blame-v2','UTF8') in j.canonical)>0")
    rows = run(["docker", "exec", pg, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres",
                "-d", "git_rs_cache", "-c", query], timeout=5).stdout.decode().splitlines()
    for row in rows:
        canonical, digest = row.split("|")
        hashed, fields, inputs = parse_key(canonical, include_optional=True)
        assert hashed == digest, "cache directory key does not match the stored job"
        if (fields[:5] == [repository, b"reader", b"sha1", b"complete-blame-v2", b"native-root-line-porcelain-v1"]
                and inputs == [epoch.to_bytes(8, "big"), tip, b"file.txt"]):
            return True
    return False


def smoke(image):
    env = {
        "PGHOST": "postgres", "PGUSER": "git_rs", "PGDATABASE": "git_rs",
        "PGPASSWORD": secrets.token_hex(24), "PGSSLMODE": "verify-full",
        "PGSSLROOTCERT": "/fixture/postgres.crt",
        "GIT_RS_S3_ENDPOINT": f"http://{S3_HOST}:7070", "GIT_RS_S3_BUCKET": BUCKET,
        "GIT_RS_S3_ACCESS_KEY": "synthetic-release-access",
        "GIT_RS_S3_SECRET_KEY": secrets.token_hex(24), "GIT_RS_S3_ALLOW_IN_CLUSTER_HTTP": "1",
    }
    with ExitStack() as stack:
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="git-rs-smoke-")))
        cert, key = directory / "postgres.crt", directory / "postgres.key"
        run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=postgres", "-addext", "subjectAltName=DNS:postgres",
             "-out", cert, "-keyout", key])
        cert.chmod(0o444)
        cert_mount = ["--mount", f"type=bind,src={cert},dst={env['PGSSLROOTCERT']},readonly"]
        network = run(["docker", "network", "create", f"git-rs-smoke-{uuid.uuid4().hex}"]).stdout.decode().strip()
        stack.callback(run, ["docker", "network", "rm", network])
        pg = start(stack, network, PG_IMAGE, [
            "--network-alias", "postgres", "-e", f"POSTGRES_PASSWORD={secrets.token_hex(24)}",
            "--tmpfs", "/var/lib/postgresql:rw,size=256m",
            *cert_mount, "--mount", f"type=bind,src={key},dst=/fixture/postgres.key,readonly",
            "--entrypoint", "/bin/sh",
        ], "-ec", "install -o postgres -g postgres -m 0600 /fixture/postgres.key /tmp/postgres.key\n"
                   "exec docker-entrypoint.sh postgres -c ssl=on "
                   "-c ssl_cert_file=/fixture/postgres.crt -c ssl_key_file=/tmp/postgres.key")
        wait_for(lambda: run(["docker", "exec", pg, "pg_isready", "-h", "127.0.0.1",
                              "-U", "postgres", "-d", "postgres"], ok=False).returncode == 0,
                 "disposable PostgreSQL")
        cache_password = secrets.token_hex(24)
        run(["docker", "exec", "-i", pg, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "postgres"],
            input=(f"CREATE ROLE git_rs LOGIN PASSWORD '{env['PGPASSWORD']}';\n"
                   f"CREATE ROLE git_rs_cache LOGIN PASSWORD '{cache_password}';\n"
                   "CREATE DATABASE git_rs OWNER git_rs;\n"
                   "CREATE DATABASE git_rs_cache OWNER git_rs_cache;\n").encode())
        env.update(
            GIT_RS_CACHE_PGHOST=env["PGHOST"], GIT_RS_CACHE_PGSSLMODE=env["PGSSLMODE"],
            GIT_RS_CACHE_PGSSLROOTCERT=env["PGSSLROOTCERT"],
            GIT_RS_CACHE_PGUSER="git_rs_cache", GIT_RS_CACHE_PGDATABASE="git_rs_cache",
            GIT_RS_CACHE_PGPASSWORD=cache_password, GIT_RS_CACHE_NAMESPACE=str(uuid.uuid4()),
            GIT_RS_CACHE_OWNER=str(uuid.uuid4()), GIT_RS_CACHE_INLINE_BYTES="8388608",
            GIT_RS_CACHE_MAX_PAYLOAD_BYTES="8388608",
        )
        s3 = start(stack, network, S3_IMAGE, [
            "--network-alias", S3_HOST, "-p", "127.0.0.1::7070",
            "-e", f"ROOT_ACCESS_KEY_ID={env['GIT_RS_S3_ACCESS_KEY']}",
            "-e", f"ROOT_SECRET_ACCESS_KEY={env['GIT_RS_S3_SECRET_KEY']}", "--tmpfs", "/data:rw,size=64m",
        ], "--quiet", "posix", "/data")
        bucket = f"http://127.0.0.1:{port(s3, '7070/tcp')}/{BUCKET}"
        curl = ["curl", "--disable", "--noproxy", "*", "--silent", "--show-error", "--fail", "--max-time", "3",
                "--aws-sigv4", "aws:amz:us-east-1:s3",
                "--user", f"{env['GIT_RS_S3_ACCESS_KEY']}:{env['GIT_RS_S3_SECRET_KEY']}"]
        wait_for(lambda: run([*curl, "--request", "PUT", bucket], ok=False).returncode == 0,
                 "disposable signed S3 bucket")
        flags = [part for key, value in env.items() for part in ("--env", f"{key}={value}")]
        cli = ["docker", "run", "--rm", "--pull=never", "--network", network, *flags, *cert_mount, image]
        for _ in range(2):
            run([*cli, "init-source", "--use-app-credentials", "/", "reader"], timeout=45)
            run([*cli, "init-cache"])
        # The CLI redacts database errors. PostgreSQL logs the entire multiline
        # statement after ERROR, so a fixed tail can omit the rejection itself.
        def rejections():
            logs = run(["docker", "logs", pg]).stderr
            return logs.count(b"ERROR:  expected dedicated non-inheriting warm login")

        previous = rejections()
        rejected = run([*cli, "init-source", "git_rs", "/", "other-reader"], ok=False)
        assert rejected.returncode == 1 and b"SQLSTATE P0001" in rejected.stderr
        wait_for(lambda: rejections() > previous, "a new dedicated-login rejection in the disposable PostgreSQL log")
        binding = run(["docker", "exec", pg, "psql", "-XqAt", "-U", "postgres", "-d", "git_rs", "-c",
                       "SELECT worker,slug,principal FROM git_rs.warm_repositories"])
        assert binding.stdout.strip() == b"git_rs|/|reader", "rejected login changed the shared warm binding"
        run([*cli, "schema-ready"])
        run([*cli, "create", "/", "writer"])
        run([*cli, "grant", "/", "writer", "reader", "reader", "refs/"])
        token = secrets.token_urlsafe(32)
        credentials = directory / "credentials"
        credentials.write_text(f"writer {token}\n")
        credentials.chmod(0o444)
        backend = start(stack, network, image, [
            *flags, *cert_mount, "--read-only",
            "--tmpfs", "/tmp:rw,nosuid,nodev,size=16m,mode=0700,uid=10001,gid=10001",
            "-p", "127.0.0.1::8080",
            "--mount", f"type=bind,src={credentials},dst=/run/git-rs-credentials,readonly",
        ], "serve", "--socket", "/tmp/git-rs.sock", "--health", "127.0.0.1:0",
            "--http", "0.0.0.0:8080", "--http-credentials", "/run/git-rs-credentials")
        listener = port(backend, "8080/tcp")
        try:
            wait_for(lambda: challenged(listener), "root Smart HTTP Basic challenge")
            tip = push_and_clone(directory, listener, token)
        except Exception as error:
            logs = run(["docker", "logs", "--tail", "20", backend], ok=False)
            state = run(["docker", "inspect", "--format", "{{.State.Status}}:{{.State.ExitCode}}", backend])
            error.add_note(f"Backend state: {state.stdout.decode().strip()}\n"
                           + (logs.stdout + logs.stderr).decode(errors="replace")[-2000:])
            raise
        listing = run([*curl, bucket + "?list-type=2&prefix=repos/"]).stdout
        keys = sorted(node.text for node in ElementTree.fromstring(listing).findall(".//{*}Key"))
        assert len(keys) == 2, "expected a single pack/index pair"
        index, pack = keys
        assert index.startswith("repos/") and "/operations/" in index and index.endswith(".idx")
        assert pack == index.removesuffix(".idx") + ".pack"
        repository, epoch = run(["docker", "exec", pg, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres",
            "-d", "git_rs", "-c", "SELECT id,storage_epoch FROM git_rs.repositories WHERE slug='/'"],
            timeout=5).stdout.strip().split(b"|")
        scope = (pg, env["GIT_RS_CACHE_NAMESPACE"], repository, int(epoch), tip)
        assert not reader_body_ready(*scope), "reader body already present before warm-repository"
        signing_key = directory / "signing-key"
        signing_key.write_bytes(secrets.token_bytes(32))
        signing_key.chmod(0o444)
        warmer = start(stack, network, image, [
            *flags, *cert_mount, "--read-only",
            "--tmpfs", "/tmp:rw,nosuid,nodev,size=16m,mode=0700,uid=10001,gid=10001",
            "--mount", f"type=bind,src={signing_key},dst=/fixture/signing-key,readonly",
            "-e", "GIT_RS_BLAME_CHECKPOINT_KEY_FILE=/tmp/signing-key",
            "-e", "GIT_RS_BLAME_RESOURCE_PROFILE=large-v1", "-e", "GIT_RS_WARM_MIN_COMMITS=1",
            "--entrypoint", "/usr/bin/tini",
        ], "--", "/bin/sh", "-ec",
            "install -m 0400 /fixture/signing-key /tmp/signing-key; exec /usr/local/bin/git-rs warm-repository")
        try:
            wait_for(lambda: b"commits=2 heads=1 selected=1 failures=0" in
                     run(["docker", "logs", "--tail", "20", warmer]).stderr,
                     "one selected path with the application's PostgreSQL and S3 credentials")
            assert reader_body_ready(*scope), "warmer selected file.txt without publishing the reader body"
        except Exception as error:
            logs = run(["docker", "logs", "--tail", "20", warmer], ok=False)
            error.add_note((logs.stdout + logs.stderr).decode(errors="replace")[-2000:])
            raise
    print("Runtime smoke passed: shared-credential bootstrap and warmer, authenticated root push/clone, S3 pack/index.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--pull-fixtures", action="store_true")
    args = parser.parse_args()
    image = inspect_image(args.image, args.commit, "runtime")
    if args.pull_fixtures:
        for fixture in (PG_IMAGE, S3_IMAGE):
            run(["docker", "pull", fixture], timeout=120)
    smoke(image)
