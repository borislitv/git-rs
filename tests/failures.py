#!/usr/bin/env python3
"""Dependency-failure regressions against real local PostgreSQL and S3 fixtures."""
import argparse
import concurrent.futures
from contextlib import contextmanager, nullcontext
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import select
import shlex
import socket
import socketserver
import sys
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit

from integration import Fixture, ROOT, command, metric_value, require_assertions, wait_for


class OwnedGateway(socketserver.ThreadingMixIn):
    """Retain accepted sockets, upstream sockets and threads until finite cleanup."""
    daemon_threads = True
    block_on_close = False

    def __init__(self, address, handler):
        self.stopping = threading.Event()
        self.release = threading.Event()
        self.owners = threading.Lock()
        self.streams = set()
        self.workers = set()
        self.errors = []
        super().__init__(address, handler)
        self.thread = threading.Thread(target=self.serve_forever,
            kwargs={"poll_interval": .05},
            name=f"{type(self).__name__}-{self.server_address[1]}", daemon=True)
        try:
            self.thread.start()
        except BaseException:
            self.server_close()
            raise

    def process_request(self, request, client_address):
        with self.owners:
            stopped = self.stopping.is_set()
            if not stopped:
                request.settimeout(30)
                # Keep completed owners until another accept or close observes
                # their actual exit; a handler cannot join itself in its finally.
                self.workers = {worker for worker in self.workers if worker.is_alive()}
                worker = threading.Thread(target=self.process_request_thread,
                    args=(request, client_address), name=self.thread.name + "-request",
                    daemon=True)
                self.streams.add(request)
                self.workers.add(worker)
                try:
                    worker.start()
                except BaseException:
                    self.streams.discard(request)
                    self.workers.discard(worker)
                    raise
        if stopped:
            self.shutdown_request(request)

    def shutdown_request(self, request):
        try:
            super().shutdown_request(request)
        finally:
            with self.owners:
                self.streams.discard(request)

    @contextmanager
    def connect(self, address, *, timeout):
        # Connection establishment has no socket owner to interrupt until it
        # returns. Its three-second bound therefore fits inside close's five.
        with socket.create_connection(address, timeout=3) as stream:
            stream.settimeout(timeout)
            with self.owners:
                if self.stopping.is_set():
                    raise EOFError
                self.streams.add(stream)
            try:
                yield stream
            finally:
                with self.owners:
                    self.streams.discard(stream)

    def handle_error(self, request, client_address):
        error = sys.exception()
        if not self.stopping.is_set() and not isinstance(
                error, (EOFError, BrokenPipeError, ConnectionResetError)):
            with self.owners:
                if len(self.errors) < 16:
                    self.errors.append(repr(error)[:1024])

    def close(self):
        original, failures = sys.exception(), []
        self.stopping.set()
        self.release.set()
        try:
            if self.thread.is_alive():
                self.shutdown()
        except BaseException as error:
            failures.append(error)
        with self.owners:
            streams, workers = list(self.streams), list(self.workers)
        for stream in streams:
            try:
                stream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass  # A peer may already have closed its half of the connection.
        try:
            self.server_close()
        except BaseException as error:
            failures.append(error)
        deadline = time.monotonic() + 5
        for thread in (self.thread, *workers):
            try:
                thread.join(timeout=max(0, deadline - time.monotonic()))
                if thread.is_alive():
                    failures.append(AssertionError("gateway thread did not stop: " + thread.name))
            except BaseException as error:
                failures.append(error)
        with self.owners:
            if self.errors:
                failures.append(AssertionError(f"gateway forwarding failed: {self.errors}"))
        if failures:
            if original is not None:
                original.add_note("Gateway cleanup also failed: " + "; ".join(
                    str(error)[:1024] for error in failures))
            elif len(failures) == 1:
                raise failures[0]
            else:
                raise BaseExceptionGroup("Gateway cleanup failed", failures)


def close_gateways(*gateways):
    original, failures = sys.exception(), []
    for gateway in gateways:
        if gateway is not None:
            try:
                gateway.close()
            except BaseException as error:
                failures.append(error)
    if failures:
        if original is not None:
            original.add_note("Gateway cleanup also failed: " + "; ".join(
                str(error)[:1024] for error in failures))
        elif len(failures) == 1:
            raise failures[0]
        else:
            raise BaseExceptionGroup("Gateway cleanup failed", failures)


class FaultGateway(OwnedGateway, http.server.HTTPServer):
    BODY_LIMIT = 16 * 1024 * 1024

    def __init__(self, upstream):
        self.upstream = urlsplit(upstream)
        if (self.upstream.scheme != "http" or not self.upstream.hostname
                or self.upstream.username is not None or self.upstream.password is not None
                or self.upstream.path not in ("", "/") or self.upstream.query or self.upstream.fragment):
            raise ValueError("fault gateway requires a plain HTTP origin without credentials or a path")
        self.mode = None
        self.pack_gets = 0
        self.effects = set()
        self.lock = threading.Lock()
        self.reached = threading.Event()
        self.finished = threading.Event()
        super().__init__(("127.0.0.1", 0), FaultHandler)

    @property
    def endpoint(self):
        return f"http://127.0.0.1:{self.server_address[1]}"

    def arm(self, mode):
        self.reached.clear()
        self.release.clear()
        self.finished.clear()
        with self.lock:
            self.pack_gets = 0
            self.effects = set()
            self.mode = mode

    def observed_keys(self, mode, method):
        with self.lock:
            return {key for fault, verb, key in self.effects if (fault, verb) == (mode, method)}

    def reset(self):
        with self.lock:
            self.mode = None
        self.release.set()


class FaultHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, status, body, headers=None, *, advertised_length=None):
        self.send_response(status)
        # HEAD describes the upstream object's body without transmitting it.
        # Replacing its length with the empty forwarded body changes metadata.
        length = len(body) if advertised_length is None else advertised_length
        if headers and self.command == "HEAD":
            length = headers.get("Content-Length", length)
        self.send_header("Content-Length", length)
        self.send_header("Connection", "close")
        for key in ("Content-Range", "ETag", "Content-Type", "Content-Encoding"):
            if headers and key in headers:
                self.send_header(key, headers[key])
        self.end_headers()
        self.close_connection = True
        if self.command != "HEAD":
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def forward(self):
        self.gated = False
        try:
            self.forward_request()
        finally:
            if self.gated:
                self.server.finished.set()

    def forward_request(self):
        if self.server.stopping.is_set():
            return
        length = int(self.headers.get("Content-Length", "0"))
        if self.headers.get("Transfer-Encoding") or not 0 <= length <= self.server.BODY_LIMIT:
            self.reply(413, b"fixture request body exceeds its bound\n")
            return
        body = self.rfile.read(length)
        if len(body) != length:
            raise EOFError
        with self.server.lock:
            mode = self.server.mode
            effects = self.server.effects  # A late reply cannot satisfy a later arm().
            if mode == "pause-first-get" and self.command == "GET" and self.path.endswith(".pack"):
                self.server.mode = None
                mode = "pause-get"
            if mode == "pause-first-put" and self.command == "PUT":
                self.server.mode = None
                mode = "pause-put"
        target = urlsplit(self.path)
        query = parse_qs(target.query, keep_blank_values=True)
        def observe():
            # Path-style S3: /bucket/object-key. Only record the actual branch,
            # not a request that failed while waiting for the provider.
            with self.server.lock:
                effects.add((mode, self.command, target.path.split("/", 2)[2]))

        complete = self.command == "POST" and "uploadId" in query
        pack_get = self.command == "GET" and self.path.endswith(".pack")
        second_pack = False
        if pack_get:
            with self.server.lock:
                self.server.pack_gets += 1
                second_pack = mode == "pause-second-pack" and self.server.pack_gets == 2
        if mode == "version-enabled" and "?versioning" in self.path:
            self.reply(200, b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>')
            return
        if second_pack or (mode == "pause-get" and pack_get) or (mode == "pause-put" and self.command == "PUT"):
            self.gated = True
            self.server.reached.set()
            if not self.server.release.wait(30):
                self.reply(504, b"test gate timed out\n")
                return
        if self.server.stopping.is_set():
            return
        if mode == "delete-fail" and self.command == "DELETE":
            if not query:
                observe()
            self.reply(503, b"injected DELETE failure\n")
            return
        if mode == "multipart-complete-error" and complete:
            self.server.reached.set()
            self.reply(200, b"<Error><Code>InternalError</Code></Error>")
            return
        with self.server.connect((self.server.upstream.hostname,
                                  self.server.upstream.port or 80), timeout=30) as stream:
            connection = http.client.HTTPConnection(self.server.upstream.hostname,
                                                    self.server.upstream.port, timeout=30)
            connection.sock = stream
            try:
                # Keep the signed Host header; the gateway verifies the original
                # request signature rather than the address of this forwarding hop.
                connection.request(self.command, self.path, body=body, headers=dict(self.headers))
                response = connection.getresponse()
                data, status = response.read(self.server.BODY_LIMIT + 1), response.status
                if len(data) > self.server.BODY_LIMIT:
                    raise ValueError("fixture upstream body exceeds its bound")
                headers = response.headers  # HTTP field names are case-insensitive.
            finally:
                connection.close()
        if mode == "unknown-multipart-init" and self.command == "POST" and "uploads" in query and status < 300:
            self.server.reached.set()
            self.reply(503, b"injected lost successful multipart initiation response\n")
        elif mode == "unknown-idx-complete" and complete and target.path.endswith(".idx") and status < 300:
            self.server.reached.set()
            self.reply(503, b"injected lost successful multipart completion response\n")
        elif mode == "unknown-pack-complete" and complete and target.path.endswith(".pack") and status < 300:
            self.server.reached.set()
            self.reply(503, b"injected lost successful multipart completion response\n")
        elif mode == "unknown-idx-put" and self.command == "PUT" and self.path.endswith(".idx") and status < 300:
            self.reply(503, b"injected lost successful PUT response\n")
        elif mode == "observe-abort" and self.command == "DELETE" and "uploadId" in query and status < 300:
            self.server.reached.set()
            self.reply(status, data, headers)
        elif mode == "corrupt-idx-get" and self.command == "GET" and target.path.endswith(".idx") and status == 206:
            self.server.reached.set()
            self.reply(status, data[:-1] + bytes([data[-1] ^ 1]), headers)
        elif (mode == "changed-reload" and pack_get and status == 206 and self.server.pack_gets > 1
              and self.headers.get("Range", "").startswith("bytes=0-")):
            self.server.reached.set()
            # Change a byte well past the current header, then serve clean data
            # for later reads. A checksum on just the first pass cannot catch it.
            self.server.reset()
            self.reply(status, data[:-1] + bytes([data[-1] ^ 1]), headers)
        elif mode in ("corrupt-get", "oversize-get", "short-get") and pack_get and status in (200, 206):
            if not data or int(headers.get("Content-Length", len(data))) != len(data):
                raise ValueError("pack fault requires a complete nonempty upstream body")
            observe()
            if mode == "corrupt-get":
                self.reply(status, data[:-1] + bytes([data[-1] ^ 1]), headers)
            elif mode == "oversize-get":
                self.reply(status, data + b"unexpected excess bytes", headers)
            else:
                self.reply(status, data[:-1], headers, advertised_length=len(data))
        else:
            if mode == "observe-delete" and self.command == "DELETE" and not query and 200 <= status < 300:
                observe()
            self.reply(status, data, headers)

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward


def receive_exact(stream, length):
    if not 0 <= length <= 16 * 1024 * 1024:
        raise ValueError("fixture PostgreSQL frame exceeds its bound")
    chunks = bytearray()
    while len(chunks) < length:
        data = stream.recv(length - len(chunks))
        if not data:
            raise EOFError
        chunks.extend(data)
    return bytes(chunks)


class CommitGateway(OwnedGateway, socketserver.TCPServer):
    allow_reuse_address = True

    def __init__(self, port):
        self.upstream_port = port
        self.operation = b"SELECT publish("
        self.mode = None
        self.skip = 0
        self.lock = threading.Lock()
        self.dropped = threading.Event()
        super().__init__(("127.0.0.1", 0), CommitRelay)

    def arm(self, mode, *, operation=b"SELECT publish(", skip=0):
        self.dropped.clear()
        self.release.clear()
        with self.lock:
            self.operation = operation
            self.skip = skip
            self.mode = mode

    def cut(self, phase):
        with self.lock:
            if self.mode == phase:
                if self.skip:
                    self.skip -= 1
                    return False
                self.mode = None
                self.dropped.set()
                return True
        return False

class CommitRelay(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with self.server.connect(("127.0.0.1", self.server.upstream_port), timeout=10) as upstream:
                self.request.settimeout(10)
                size = receive_exact(self.request, 4)
                upstream.sendall(size + receive_exact(self.request, int.from_bytes(size, "big") - 4))
                publishing = False
                cut_before_commit = False
                while not self.server.stopping.is_set():
                    readable, _, _ = select.select([self.request, upstream], [], [], 15)
                    if not readable:
                        return
                    for source in readable:
                        header = receive_exact(source, 5)
                        payload = receive_exact(source, int.from_bytes(header[1:], "big") - 4)
                        if source is self.request:
                            if header[:1] == b"Q" and self.server.operation in payload:
                                publishing = True
                                # The native driver sends a transaction batch in
                                # one Query message. Execute publication, but
                                # withhold its final COMMIT until disconnect.
                                if self.server.mode == "before" and b"COMMIT;" in payload:
                                    payload = payload.rsplit(b"COMMIT;", 1)[0] + b"\0"
                                    header = b"Q" + (len(payload) + 4).to_bytes(4, "big")
                                    cut_before_commit = True
                            if publishing and header[:1] == b"Q" and payload.strip().startswith(b"COMMIT") and self.server.cut("before"):
                                return
                            upstream.sendall(header + payload)
                        else:
                            if publishing and header[:1] == b"Z":
                                if cut_before_commit and self.server.cut("before"):
                                    return
                                publishing = False
                            if publishing and header[:1] == b"C" and payload == b"COMMIT\0" and self.server.cut("after"):
                                return
                            if publishing and header[:1] == b"C" and payload == b"COMMIT\0" and self.server.cut("pause-after"):
                                if not self.server.release.wait(20):
                                    return
                                if self.server.stopping.is_set():
                                    return
                            self.request.sendall(header + payload)
        except (EOFError, OSError):
            return


def cache_lifecycle_test(f, gateway, normal_url):
    """Range-cache bytes are reused and evicted without filesystem repositories."""
    print("bounded RAM range-cache reuse and pressure", flush=True)
    slug = "team/cache-lifecycle"
    f.cli("create", slug, "alice")
    source = f.base / "cache-source"
    f.git(f.base, "init", "--initial-branch=main", source)
    normal = normal_url.replace("team/project.git", slug + ".git")
    for name, contents in [("initial.txt", "first synthetic object\n"),
                           ("next.txt", "second synthetic object\n")]:
        (source / name).write_text(contents)
        f.git(source, "add", name)
        f.git(source, "commit", "-m", "Add " + name)
        f.git(source, "push", normal, "main")
    assert f.sql("SELECT count(*) FROM git_rs.packs WHERE repo_id="
                 "(SELECT id FROM git_rs.repositories WHERE slug='team/cache-lifecycle')") == "2"
    expected = f.git(source, "ls-remote", normal).stdout
    f.env["GIT_RS_CACHE_BYTES"] = "8192"
    _, port = f.start("cache-pins")
    f.env["GIT_RS_CACHE_BYTES"] = "0"
    url = f"http://127.0.0.1:{port}/{slug}.git"
    gateway.arm("pause-second-pack")
    clone = f.base / "cache-clone"
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        reader = pool.submit(f.git, source, "clone", url, clone)
        try:
            assert gateway.reached.wait(10), "reader did not reach its second pack"
            assert int(f.sql("SELECT count(*) FROM git_rs.repository_leases WHERE repo_id="
                             "(SELECT id FROM git_rs.repositories WHERE slug='team/cache-lifecycle')")) >= 1
            assert 0 < metric_value(f.health("cache-pins", "/metrics")[1], "git_rs_cache_allocated_bytes") <= 8192
            f.assert_no_repository_bridge()
        finally:
            gateway.reset()
        assert reader.result(timeout=15).returncode == 0
    wait_for(lambda: metric_value(f.health("cache-pins", "/metrics")[1],
                                  "git_rs_active_requests") == 0, "completed cache reader")
    assert 0 < metric_value(f.health("cache-pins", "/metrics")[1], "git_rs_cache_allocated_bytes") <= 8192
    downloads = gateway.pack_gets
    hits = metric_value(f.health("cache-pins", "/metrics")[1],
                         'git_rs_cache_lookups_total{result="hit"}')
    f.git(clone, "fsck", "--strict", "--full")
    assert (clone / "initial.txt").read_text() == "first synthetic object\n"
    assert (clone / "next.txt").read_text() == "second synthetic object\n"
    repeated = f.base / "cache-repeated-clone"
    f.git(source, "clone", url, repeated)
    f.git(repeated, "fsck", "--strict", "--full")
    assert f.git(repeated, "rev-parse", "HEAD").stdout == f.git(clone, "rev-parse", "HEAD").stdout
    assert gateway.pack_gets == downloads, "tiny immutable source ranges must be reused"
    assert metric_value(f.health("cache-pins", "/metrics")[1],
                         'git_rs_cache_lookups_total{result="hit"}') > hits

    # Incompressible source bytes plus their index exceed the cache's remaining
    # capacity. They must evict unpinned entries or use admitted private ranges.
    f.cli("create", "team/cache-pressure", "alice")
    pressure = f.base / "cache-pressure-source"
    f.git(f.base, "init", "--initial-branch=main", pressure)
    import random
    payload = random.Random(23).randbytes(6000)
    (pressure / "pressure.bin").write_bytes(payload)
    f.git(pressure, "add", ".")
    f.git(pressure, "commit", "-m", "Synthetic cache pressure")
    pressure_normal = normal_url.replace("team/project.git", "team/cache-pressure.git")
    f.git(pressure, "push", pressure_normal, "main")
    pressure_url = url.replace("cache-lifecycle.git", "cache-pressure.git")
    pressure_clone = f.base / "cache-pressure-clone"
    f.git(pressure, "clone", pressure_url, pressure_clone)
    assert (pressure_clone / "pressure.bin").read_bytes() == payload
    f.git(pressure_clone, "fsck", "--strict", "--full")
    wait_for(lambda: metric_value(f.health("cache-pins", "/metrics")[1],
                                  "git_rs_active_requests") == 0, "completed pressure reader")
    assert metric_value(f.health("cache-pins", "/metrics")[1], "git_rs_cache_allocated_bytes") <= 8192
    downloads = gateway.pack_gets
    after_pressure = f.base / "cache-after-pressure"
    f.git(source, "clone", url, after_pressure)
    assert f.git(after_pressure, "rev-parse", "HEAD").stdout == f.git(clone, "rev-parse", "HEAD").stdout
    assert gateway.pack_gets > downloads, "evicted immutable ranges must be fetched again"
    f.assert_no_repository_bridge()

    # Independent advertisements must not leak another repository's default ref.
    branch = b"refs/heads/\xff"
    f.git(source, "push", normal, "HEAD:" + branch.decode(errors="surrogateescape"))
    f.sql("UPDATE git_rs.repositories SET default_ref=decode('" + branch.hex() + "','hex') "
          "WHERE slug='team/cache-lifecycle'")
    head = f.git(source, "ls-remote", "--symref", url, "HEAD").stdout
    oid = f.git(source, "rev-parse", "HEAD").stdout.strip()
    assert head == b"ref: " + branch + b"\tHEAD\n" + oid + b"\tHEAD\n", head
    f.cli("create", "team/cache-empty", "alice")
    f.sql("UPDATE git_rs.repositories SET default_ref=decode('" + branch.hex() + "','hex') "
          "WHERE slug='team/cache-empty'")
    empty_clone = f.base / "unborn-cache-clone"
    f.git(source, "clone", url.replace("cache-lifecycle.git", "cache-empty.git"), empty_clone)
    assert (empty_clone / ".git/HEAD").read_bytes() == b"ref: " + branch + b"\n"
    original = f.git(source, "ls-remote", "--symref", normal_url, "HEAD").stdout
    assert original.startswith(b"ref: refs/heads/main\tHEAD\n")
    assert f.git(source, "ls-remote", "--symref", url.replace("cache-lifecycle.git", "project.git"), "HEAD").stdout == original
    f.results["shared_range_cache_reuse_eviction_and_byte_head"] = "passed"


def truncation_lease_test(f, source, url):
    print("truncation rechecks its exclusive lease after catalog attachment", flush=True)
    before = f.git(source, "ls-remote", url).stdout
    head = f.git(source, "ls-remote", url, "refs/heads/main").stdout.split()[0]
    catalog_query = ("SELECT generation,storage_epoch,"
        "(SELECT string_agg(pack_key||':'||idx_key,',' ORDER BY native_hash) FROM git_rs.packs WHERE repo_id=r.id),"
        "(SELECT count(*) FROM git_rs.operations WHERE repo_id=r.id),"
        "(SELECT count(*) FROM git_rs.retired_objects WHERE repo_id=r.id),"
        "(SELECT count(*) FROM git_rs.maintenance_jobs WHERE repo_id=r.id) "
        "FROM git_rs.repositories r WHERE slug='team/project'")
    catalog_before = f.sql(catalog_query)
    backup = f.server / "rejected-truncation.bundle"
    f.sql("CREATE FUNCTION git_rs.expire_truncation_lease() RETURNS trigger LANGUAGE plpgsql AS $$ "
          "BEGIN UPDATE git_rs.repository_leases SET expires_at=clock_timestamp()-interval '1 second' "
          "WHERE repo_id=NEW.repo_id AND exclusive; RETURN NEW; END $$; "
          "CREATE TRIGGER expire_truncation_lease AFTER INSERT ON git_rs.packs "
          "FOR EACH ROW EXECUTE FUNCTION git_rs.expire_truncation_lease();")
    try:
        rejected = f.cli("truncate", "team/project", "alice", "--keep", "1", "--backup", backup, ok=False)
        assert rejected.returncode and b"truncation rejected or outcome unknown" in rejected.stderr, rejected.stderr
        assert f.sql(catalog_query) == catalog_before, "expired ownership must roll back publication and retirement"
        assert f.git(source, "ls-remote", url).stdout == before
        restored = f.base / "rejected-truncation-restore"
        f.git(source, "clone", "--mirror", backup, restored)
        f.git(restored, "fsck", "--strict", "--full")
        assert f.git(restored, "rev-parse", "HEAD").stdout.strip() == head
    finally:
        f.sql("DROP TRIGGER expire_truncation_lease ON git_rs.packs; DROP FUNCTION git_rs.expire_truncation_lease();")
    f.results["truncation_late_lease_expiry_preserves_publication_and_backup"] = "passed"


def backup_range_test(f, gateway, slug, principal):
    print("backup reuses immutable ranges within one export", flush=True)
    reads = []
    digests = []
    for capacity in (0, 1 << 20):
        destination = f.server / f"ranges-{capacity}.bundle"
        before = gateway.pack_gets
        f.cli("backup", slug, principal, "--output", destination,
              env=dict(f.env, GIT_RS_CACHE_BYTES=str(capacity)))
        reads.append(gateway.pack_gets - before)
        digests.append(hashlib.sha256(destination.read_bytes()).digest())
    assert digests[0] == digests[1], "range reuse changed the exported bundle"
    # This fixture has a single pack smaller than one range. The CLI starts
    # cold, so it must fetch that range, but need not fetch it for every probe.
    assert reads[0] > reads[1] == 1, reads
    f.results["backup_pack_gets"] = {"uncached": reads[0], "cached": reads[1]}


def truncation_range_test(f, gateway, source, normal_url):
    print("truncation reuses immutable source ranges across backup and rewrite", flush=True)
    reads = []
    head = f.git(source, "rev-parse", "HEAD").stdout
    tree = f.git(source, "rev-parse", "HEAD^{tree}").stdout
    for capacity in (0, 1 << 20):
        slug = f"team/trim-ranges-{capacity}"
        f.cli("create", slug, "alice")
        url = normal_url.replace("team/project.git", slug + ".git")
        f.git(source, "push", url, "HEAD:refs/heads/main")
        backup = f.server / f"trim-{capacity}.bundle"
        before = gateway.pack_gets
        f.cli("truncate", slug, "alice", "--keep", "1", "--backup", backup,
              env=dict(f.env, GIT_RS_CACHE_BYTES=str(capacity)))
        reads.append(gateway.pack_gets - before)
        repo = f"(SELECT id FROM git_rs.repositories WHERE slug='{slug}')"
        assert f.sql(f"SELECT count(*) FROM git_rs.full_object_catalog WHERE repo_id={repo}") == "1"
        assert f.sql(f"SELECT count(*) FROM git_rs.receive_tips WHERE repo_id={repo}") == "0"
        restored = f.base / f"original-{capacity}.git"
        f.git(source, "clone", "--mirror", backup, restored)
        f.git(restored, "fsck", "--strict", "--full")
        assert f.git(restored, "rev-parse", "HEAD").stdout == head
        trimmed = f.base / f"trimmed-{capacity}.git"
        f.git(source, "clone", "--mirror", url, trimmed)
        f.git(trimmed, "fsck", "--strict", "--full")
        assert f.git(trimmed, "rev-list", "--count", "HEAD").stdout.strip() == b"1"
        assert f.git(trimmed, "rev-parse", "HEAD^{tree}").stdout == tree
    # One cold source range plus one independent readback of the new pack.
    assert reads[0] > reads[1] == 2, reads
    f.results["truncate_pack_gets"] = {"uncached": reads[0], "cached": reads[1]}


@contextmanager
def paused_request(request, reached, release):
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(request)
        try:
            wait_for(lambda: reached.is_set() or future.done(), "request gate")
            if not reached.is_set():
                raise AssertionError(f"request completed before fixture gate: {future.result().returncode}")
            yield future
            assert not future.done(), "request left the gate before the concurrent operation returned"
        finally:
            release()
        # Executor shutdown joins the worker but does not propagate its errors.
        # Only reach this on normal context exit, preserving a foreground error.
        future.result()


@contextmanager
def concurrent_replica(f, name, principal="alice", *, workers=2, **settings):
    original = f.env
    try:
        f.env = dict(original, GIT_RS_BLAME_CONCURRENCY=str(workers), **settings)
        _, port = f.start(name, principal=principal)
    finally:
        f.env = original
    try:
        yield port
    finally:
        f.stop(name)


def reserved_receive(f, gateway):
    print("one large reader and a reserved push on the same replica", flush=True)
    undersized = dict(f.env, GIT_RS_BLAME_RESOURCE_PROFILE="large-v1",
                      GIT_RS_SERVING_MEMORY_LIMIT_BYTES=str(6 << 30))
    rejected = f.cli("serve", env=undersized, ok=False)
    assert rejected.returncode and b"serving memory cannot fit" in rejected.stderr
    slug = "team/reserved"
    f.cli("create", slug, "alice")
    source = f.base / "reserved"
    f.git(f.base, "init", "-b", "main", source)
    with concurrent_replica(f, "reserved", workers=1, GIT_RS_BLAME_RESOURCE_PROFILE="large-v1",
                            GIT_RS_SERVING_MEMORY_LIMIT_BYTES=str(8 << 30)) as port:
        url = f"http://127.0.0.1:{port}/{slug}.git"
        (source / "file").write_text("initial\n")
        f.git(source, "add", ".")
        f.git(source, "commit", "-m", "seed")
        f.git(source, "push", url, "main")
        bridge = f.base / "reserved-bridge"
        f.write_bridge(bridge, f.socket("reserved"))
        ssh_env = dict(f.env, GIT_SSH_COMMAND=str(bridge), GIT_SSH_VARIANT="simple",
                       SSH_ORIGINAL_COMMAND=f"git-receive-pack '{slug}.git'")
        for transport, remote, env in [("http", url, f.env), ("ssh", f"ssh://fixture/{slug}.git", ssh_env)]:
            old = f.git(source, "rev-parse", "HEAD").stdout.strip()
            (source / "file").write_text(transport + "\n")
            f.git(source, "commit", "-am", transport)
            gateway.arm("pause-first-get")
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                with paused_request(lambda: f.git(source, "-c", "protocol.version=0", "ls-remote", url),
                                    gateway.reached, gateway.reset) as read:
                    # Keep the second discovery in flight, not blocking the push
                    # that must succeed while the first reader owns its snapshot.
                    waiting = pool.submit(f.git, source, "-c", "protocol.version=0", "ls-remote", url)
                    wait_for(lambda: waiting.done() or metric_value(f.health("reserved", "/metrics")[1],
                                                                   "git_rs_active_requests") == 2,
                             "concurrent discovery")
                    assert not waiting.done(), "second reader did not wait for the read slot"
                    assert f.sql("SELECT count(*) FROM git_rs.repository_leases WHERE repo_id="
                                 "(SELECT id FROM git_rs.repositories WHERE slug='team/reserved')") == "1"
                    f.git(source, "push", remote, "main", env=env)
                    assert not waiting.done(), "reader escaped while its slot was occupied"
                assert old + b"\trefs/heads/main\n" in read.result().stdout
                tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
                assert tip + b"\trefs/heads/main\n" in waiting.result().stdout
        # A single SSH upload owns the snapshot from advertisement through
        # pack delivery. Advance main via HTTP while its first GET is paused.
        clone = f.base / "reserved-clone.git"
        reader = dict(ssh_env, SSH_ORIGINAL_COMMAND=f"git-upload-pack '{slug}.git'")
        old = f.git(source, "rev-parse", "HEAD").stdout.strip()
        (source / "file").write_text("during clone\n")
        f.git(source, "commit", "-am", "during clone")
        gateway.arm("pause-first-get")
        with paused_request(lambda: f.git(f.base, "clone", "--bare", f"ssh://fixture/{slug}.git", clone,
                                          env=reader), gateway.reached, gateway.reset) as read:
            f.git(source, "push", url, "main")
        read.result()
        f.git(clone, "fsck", "--strict", "--full")
        assert f.git(clone, "rev-parse", "HEAD").stdout.strip() == old
        tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
        assert tip + b"\trefs/heads/main\n" in f.git(source, "ls-remote", url).stdout
        (source / "file").write_text("writer in flight\n")
        f.git(source, "commit", "-am", "writer")
        gateway.arm("pause-first-put")
        with paused_request(lambda: f.git(source, "push", url, "main"), gateway.reached, gateway.reset):
            assert f.git(source, "push", url, "HEAD:refs/heads/extra", ok=False).returncode
            assert b"refs/heads/main" in f.git(source, "ls-remote", url).stdout
        refs = f.git(source, "ls-remote", url).stdout
        assert b"refs/heads/extra" not in refs
        assert f.git(source, "rev-parse", "HEAD").stdout.strip() + b"\trefs/heads/main\n" in refs
    # Only a sized large reader may add an owner. An unsized large installation
    # and a baseline one both retain the configured single shared slot.
    for profile in ("large-v1", "baseline-v1"):
        with concurrent_replica(f, "shared-" + profile, workers=1, GIT_RS_BLAME_RESOURCE_PROFILE=profile) as port:
            url = f"http://127.0.0.1:{port}/{slug}.git"
            gateway.arm("pause-first-get")
            with paused_request(lambda: f.git(source, "ls-remote", url), gateway.reached, gateway.reset):
                assert f.git(source, "push", url, "HEAD:refs/heads/extra", ok=False).returncode
    f.results["reserved_receive"] = "passed"


def reclaim_unpublished_bootstrap(f, gateway, source):
    slug = "team/reclaim-bootstrap"
    f.cli("create", slug, "alice")
    repo = "(SELECT id FROM git_rs.repositories WHERE slug='team/reclaim-bootstrap')"
    with concurrent_replica(f, "reclaim-bootstrap", workers=1,
                            GIT_RS_RECEIVE_RESOURCE_PROFILE="multipart-bootstrap-v1") as port:
        url = f"http://127.0.0.1:{port}/{slug}.git"
        gateway.arm("unknown-idx-complete")
        try:
            assert f.git(source, "push", url, "main", ok=False).returncode
            assert gateway.reached.is_set()
        finally:
            gateway.reset()
        keys = f.sql(f"SELECT object_key FROM git_rs.staged_objects WHERE repo_id={repo} AND state='planned'").splitlines()
        assert len(keys) == 2 and all(f.s3("HEAD", key).stdout == b"200" for key in keys)
        assert not f.git(source, "ls-remote", "--refs", url).stdout
        f.cleanup(slug)
        assert all(f.s3("HEAD", key, ok=False).stdout == b"404" for key in keys)
        assert f.sql(f"SELECT count(*) FROM git_rs.retired_objects WHERE repo_id={repo}") == "2"
        f.git(source, "push", url, "main")
        published = f.sql(f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id={repo}").split("|")
        assert len(published) == 2 and set(published).isdisjoint(keys)
    f.results["reclaimed_multipart_bootstrap_keys"] = len(keys)


def concurrent_reads(f, gateway, commits, writer_port):
    print("held upload and history snapshots across concurrent pushes", flush=True)
    slug = "team/snapshots"
    f.cli("create", slug, "alice")
    f.cli("grant", slug, "alice", "snapshot-reader", "reader", "refs/")
    source = f.base / "snapshots"
    f.git(f.base, "init", "--initial-branch=main", source)
    writer = f"http://127.0.0.1:{writer_port}/{slug}.git"

    def advance(message, branch="main"):
        (source / "file").write_text(message + "\n")
        f.git(source, "add", "file")
        f.git(source, "commit", "-m", message)
        f.git(source, "push", writer, "HEAD:refs/heads/" + branch)
        return f.git(source, "rev-parse", "HEAD").stdout.strip()

    def check_clone(path, tip):
        # SSH can signal successful completion before the source hold is
        # released. Verify cleanup independently of the next admission.
        wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases l "
                               "JOIN git_rs.repositories r ON r.id=l.repo_id "
                               "WHERE r.slug='team/snapshots'") == "0", "upload lease release")
        f.git(path, "fsck", "--strict", "--full")
        assert f.git(path, "rev-parse", "HEAD").stdout.strip() == tip
        expected = f.git(source, "rev-list", "--objects", "--no-object-names", tip.decode()).stdout
        actual = f.git(path, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)").stdout
        assert set(actual.splitlines()) == set(expected.splitlines())

    def held_catalog(request, *, skip=0):
        # PostgreSQL committed the repeatable-read catalog, but the client has
        # not received COMMIT yet. No repository row lock is held at this point.
        commits.arm("pause-after", operation=b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", skip=skip)
        return paused_request(request, commits.dropped, commits.release.set)

    with concurrent_replica(f, "snapshot-reader", "snapshot-reader", PGPORT=str(commits.server_address[1])) as port:
        reader = f"http://127.0.0.1:{port}/{slug}.git"
        first = advance("initial")
        bridge = f.base / "snapshot-bridge"
        f.write_bridge(bridge, f.socket("snapshot-reader"), "snapshot-reader")
        ssh_env = dict(f.env, GIT_SSH_COMMAND=str(bridge), GIT_SSH_VARIANT="simple",
                       SSH_ORIGINAL_COMMAND=f"git-upload-pack '{slug}.git'")
        clone = f.base / "snapshot-ssh.git"
        with held_catalog(lambda: f.git(f.base, "clone", "--bare", f"ssh://fixture/{slug}.git",
                                        clone, env=ssh_env)) as result:
            second = advance("during SSH clone")
        result.result()
        check_clone(clone, first)

        # Protocol v0: discovery and the subsequent POST each take a fresh
        # snapshot. Pause the POST, not the advertisement.
        http_clone = f.base / "snapshot-http.git"
        with held_catalog(lambda: f.git(f.base, "-c", "protocol.version=0", "clone", "--bare",
                                        reader, http_clone), skip=1) as result:
            third = advance("during HTTP clone")
        result.result()
        check_clone(http_clone, second)
        with held_catalog(lambda: f.git(http_clone, "-c", "protocol.version=0", "fetch", reader,
                                        "refs/heads/main:refs/heads/main"), skip=1) as result:
            advance("during HTTP fetch", "side")
        result.result()
        check_clone(http_clone, third)

        current = third
        for args in [(), ("--path", "file")]:
            expected = f.git(source, "rev-list", "--topo-order", current.decode()).stdout
            gateway.arm("pause-get")
            with paused_request(lambda: f.cli("history", slug, "snapshot-reader", *args),
                                gateway.reached, gateway.reset) as result:
                current = advance("during path history" if args else "during history")
            assert result.result().stdout == expected
        f.git(http_clone, "fetch", reader, "refs/heads/main:refs/heads/main")
        check_clone(http_clone, current)

        # A previous discovery does not authorize a new POST for an old tip.
        def want(oid):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            try:
                line = b"want " + oid + b"\n"
                body = b"%04x" % (4 + len(line)) + line + b"00000009done\n"
                connection.request("POST", f"/{slug}.git/git-upload-pack", body,
                                   {"Content-Type": "application/x-git-upload-pack-request"})
                response = connection.getresponse()
                assert response.status == 200
                return response.read()
            finally:
                connection.close()

        assert want(current).startswith(b"0008NAK\nPACK")
        assert current in f.git(source, "ls-remote", reader, "refs/heads/main").stdout
        new_tip = advance("after discovery")
        assert b"PACK" not in want(current)
        assert want(new_tip).startswith(b"0008NAK\nPACK")

        revoke = ("DELETE FROM git_rs.acl_grants WHERE principal='snapshot-reader' "
                  "AND repo_id=(SELECT id FROM git_rs.repositories WHERE slug='team/snapshots')")
        gateway.arm("pause-get")
        with paused_request(lambda: f.cli("history", slug, "snapshot-reader", ok=False),
                            gateway.reached, gateway.reset) as result:
            f.sql(revoke)
        denied = result.result()
        assert denied.returncode and not denied.stdout and b"source authority changed" in denied.stderr

        f.cli("grant", slug, "alice", "snapshot-reader", "reader", "refs/")
        with held_catalog(lambda: f.git(source, "ls-remote", reader, ok=False)) as result:
            f.sql(revoke)
        denied = result.result()
        assert denied.returncode and not denied.stdout, "revoked reader received refs"
        f.results["held_read_snapshots"] = "passed"


def concurrent_writers(f, gateway, writer_port):
    print("independent pushes and conflicting atomic batches during a pending PUT", flush=True)
    with concurrent_replica(f, "snapshot-writer") as port:
        for scenario in ("replicas", "same-process", "conflict"):
            slug = "team/writers-" + scenario
            f.cli("create", slug, "alice")
            source = f.base / scenario
            f.git(f.base, "init", "--initial-branch=main", source)
            paused = f"http://127.0.0.1:{port}/{slug}.git"
            direct = f"http://127.0.0.1:{writer_port}/{slug}.git"
            conflict = scenario == "conflict"
            tips = {}
            for name in ("base", "left", "right"):
                if name != "base":
                    f.git(source, "switch", "-c", name, "main")
                (source / "file").write_text(name + "\n")
                f.git(source, "add", "file")
                f.git(source, "commit", "-m", name)
                tips[name] = f.git(source, "rev-parse", "HEAD").stdout.strip()
            f.git(source, "push", direct, "main", "main:refs/heads/side")
            extra = ["left:refs/heads/extra"] if conflict else []
            gateway.arm("pause-first-put")
            with paused_request(lambda: f.git(source, "push", paused, "left:main", *extra, ok=False),
                                gateway.reached, gateway.reset) as pending:
                target = paused if scenario == "same-process" else direct
                f.git(source, "push", target, "right:main" if conflict else "right:side")
            result = pending.result()
            if conflict:
                assert result.returncode and b"[remote rejected]" in result.stderr, result.stderr
            else:
                assert result.returncode == 0, (scenario, result.stderr)
            expected = {b"refs/heads/main": tips["right" if conflict else "left"],
                        b"refs/heads/side": tips["base" if conflict else "right"]}
            clone = f.base / (scenario + ".git")
            f.git(source, "clone", "--mirror", direct, clone)
            f.git(clone, "fsck", "--strict", "--full")
            refs = f.git(clone, "for-each-ref", "--format=%(refname) %(objectname)").stdout
            assert dict(line.split() for line in refs.splitlines()) == expected
            packs = f.sql("SELECT count(*) FROM git_rs.packs p JOIN git_rs.repositories r "
                          f"ON r.id=p.repo_id WHERE r.slug='{slug}'")
            assert int(packs) == (2 if conflict else 3), (scenario, packs)
    f.results["concurrent_publication"] = "passed"


def backup_snapshot_test(f, gateway, source, normal_url):
    print("backup retains its held snapshot across an ordinary concurrent push", flush=True)
    before = f.git(source, "ls-remote", normal_url).stdout
    before_refs = f.git(source, "ls-remote", "--refs", normal_url).stdout
    tip = f.git(source, "ls-remote", normal_url, "refs/heads/main").stdout.split()[0].decode()
    epoch = f.sql("SELECT storage_epoch FROM git_rs.repositories WHERE slug='team/project'")
    destination = f.server / "concurrent-snapshot.bundle"
    gateway.arm("pause-get")
    published = False
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            backup = pool.submit(f.cli, "backup", "team/project", "alice", "--output", destination, ok=False)
            try:
                assert gateway.reached.wait(10), "backup did not reach its held source GET"
                # The original daemon has a direct S3 endpoint and a different
                # process-local CPU pool; this is a real concurrent Git publish.
                f.git(source, "push", normal_url, tip + ":refs/heads/concurrent-backup")
                published = True
                assert f.sql("SELECT storage_epoch FROM git_rs.repositories WHERE slug='team/project'") == epoch
            finally:
                gateway.reset()
            result = backup.result(timeout=15)
            assert result.returncode == 0, result.stderr
        restored = f.base / "concurrent-snapshot-restore"
        f.git(source, "clone", "--mirror", destination, restored)
        f.git(restored, "fsck", "--strict", "--full")
        assert f.git(restored, "for-each-ref", "--format=%(objectname)\t%(refname)").stdout == before_refs
        assert f.git(restored, "show-ref", "--verify", "refs/heads/concurrent-backup", ok=False).returncode
        assert f.git(restored, "rev-parse", "HEAD").stdout.strip().decode() == tip
        assert not list(f.server.glob(".bundle-*"))
    finally:
        if published:
            f.git(source, "push", normal_url, ":refs/heads/concurrent-backup")
    assert f.git(source, "ls-remote", normal_url).stdout == before
    f.results["backup_survives_concurrent_ref_publication"] = "passed"


def supported_ref_catalog_test(f, source, normal_url):
    print("supported ref catalogs remain readable and correctable after crossing shared limits", flush=True)
    slug = "team/ref-catalog"
    f.cli("create", slug, "alice")
    url = normal_url.replace("team/project.git", slug + ".git")
    f.git(source, "push", url, "HEAD:refs/heads/main")
    f.git(source, "push", url, *[f"HEAD:refs/heads/b{number:05}" for number in range(4095)])
    f.git(source, "push", url, "HEAD:refs/heads/b04095")
    assert len(f.git(source, "ls-remote", url).stdout.splitlines()) == 4098
    f.git(source, "push", url, *[f"HEAD:refs/heads/b{number:05}" for number in range(4096, 9999)])
    advertised = f.git(source, "ls-remote", url).stdout
    assert len(advertised.splitlines()) == 10_001
    bundle = f.server / "large-ref-catalog.bundle"
    f.cli("backup", slug, "alice", "--output", bundle)
    restored = f.base / "large-ref-catalog-restore"
    f.git(source, "clone", "--mirror", bundle, restored)
    f.git(restored, "fsck", "--strict", "--full")
    assert len(f.git(restored, "for-each-ref").stdout.splitlines()) == 10_000
    f.git(source, "push", url, ":refs/heads/b04095")
    assert len(f.git(source, "ls-remote", url).stdout.splitlines()) == 10_000
    clone = f.base / "large-ref-catalog-clone"
    f.git(source, "clone", "--mirror", url, clone)
    f.git(clone, "fsck", "--strict", "--full")
    assert len(f.git(clone, "for-each-ref").stdout.splitlines()) == 9999
    f.results["supported_ref_catalog_crossing_fetch_backup_and_corrective_delete"] = "passed"


def supported_long_ref_catalog_test(f, source, normal_url):
    print("full-size ref names remain supported by source, bundle and truncate projections", flush=True)
    slug = "team/long-ref-catalog"
    f.cli("create", slug, "alice")
    url = normal_url.replace("team/project.git", slug + ".git")
    f.git(source, "push", url, "HEAD:refs/heads/main")
    prefix = "refs/heads/" + "/".join(["n" * 200] * 5) + "/"
    names = [prefix + f"b{number:07}" for number in range(9999)]
    assert all(len(name.encode()) == 1024 for name in names)
    # Keep argv below the operating system bound while exercising the supported
    # aggregate catalog, rather than inventing one oversized native invocation.
    for offset in range(0, len(names), 1000):
        f.git(source, "push", url, *["HEAD:" + name for name in names[offset:offset + 1000]])
    before = f.git(source, "ls-remote", "--refs", url).stdout
    assert len(before.splitlines()) == 10_000
    backup = f.server / "long-ref-catalog.bundle"
    f.cli("truncate", slug, "alice", "--keep", "1", "--backup", backup)
    restored = f.base / "long-ref-catalog-restore"
    f.git(source, "clone", "--mirror", backup, restored)
    f.git(restored, "fsck", "--strict", "--full")
    assert f.git(restored, "for-each-ref", "--format=%(objectname)\t%(refname)").stdout == before
    after = f.git(source, "ls-remote", "--refs", url).stdout
    assert [line.split(b"\t", 1)[1] for line in after.splitlines()] == [line.split(b"\t", 1)[1] for line in before.splitlines()]
    clone = f.base / "long-ref-catalog-clone"
    f.git(source, "clone", "--mirror", url, clone)
    f.git(clone, "fsck", "--strict", "--full")
    assert f.git(clone, "rev-list", "--count", "--all").stdout.strip() == b"1"
    f.results["full_size_ref_catalog_truncate_projection_and_verified_backup"] = "passed"


def backup_authority_test(f, gateway):
    print("backup rechecks source permission before publishing its private file", flush=True)
    f.cli("grant", "team/project", "alice", "backup-reader", "reader", "refs/")
    destination = f.server / "revoked-reader.bundle"
    gateway.arm("pause-get")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        backup = pool.submit(f.cli, "backup", "team/project", "backup-reader",
                             "--output", destination, ok=False)
        try:
            assert gateway.reached.wait(10), "backup did not reach its physical source GET"
            f.sql("DELETE FROM git_rs.acl_grants WHERE principal='backup-reader'")
        finally:
            gateway.reset()
        result = backup.result(timeout=15)
        assert result.returncode, "revoked backup reader published a successful bundle"
        assert b"source authority changed" in result.stderr, result.stderr
    assert not destination.exists(), "authorization must be rechecked before linking the private backup"
    assert not list(f.server.glob(".bundle-*")), "failed backup retained its private temporary file"
    f.results["backup_revocation_before_file_publication"] = "passed"


def standalone_orphan_race_test(f, gateway, source, normal_url, faulty_url):
    print("standalone orphan inspection fences an expired staged publisher without compaction", flush=True)
    repo = f.sql("SELECT id FROM git_rs.repositories WHERE slug='team/project'")
    catalog = f.sql(f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id='{repo}' ORDER BY native_hash")
    before = f.git(source, "ls-remote", normal_url).stdout
    epoch = int(f.sql(f"SELECT storage_epoch FROM git_rs.repositories WHERE id='{repo}'"))
    gateway.arm("pause-put")
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(f.git, source, "push", faulty_url, "HEAD:refs/heads/orphan-race", ok=False)
        try:
            assert gateway.reached.wait(10), "publisher did not reach its staged PUT"
            staged = f.sql(f"SELECT object_key FROM git_rs.staged_objects WHERE repo_id='{repo}' AND retired_at IS NULL ORDER BY object_key").splitlines()
            assert len(staged) == 2
            assert int(f.sql(f"SELECT count(*) FROM git_rs.repository_leases WHERE repo_id='{repo}' AND NOT exclusive")) == 1
            # Model expiry while the network request is still in flight. The
            # explicit inspector must fence this publisher independently of age.
            f.sql(f"UPDATE git_rs.repository_leases SET expires_at=clock_timestamp()-interval '1 second' WHERE repo_id='{repo}' AND NOT exclusive")
            f.cleanup("team/project")
            assert not gateway.finished.is_set(), "the provider PUT escaped its actual gate before retirement"
            assert int(f.sql(f"SELECT storage_epoch FROM git_rs.repositories WHERE id='{repo}'")) == epoch + 1
            assert f.sql(f"SELECT count(*) FROM git_rs.maintenance_operations o JOIN git_rs.maintenance_jobs j ON j.id=o.job_id WHERE j.repo_id='{repo}' AND j.kind='compact'") == "0"
            assert f.sql(f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id='{repo}' ORDER BY native_hash") == catalog
            assert all(f.s3("HEAD", key, ok=False).stdout == b"404" for key in staged)
        finally:
            gateway.reset()
        assert writer.result(timeout=15).returncode, "an expired staged publisher must not attach retired keys"
    assert gateway.finished.wait(5), "late PUT did not finish at the provider"
    assert any(f.s3("HEAD", key, ok=False).stdout == b"200" for key in staged), "late PUT must really exist after the first DELETE"
    assert f.git(source, "ls-remote", normal_url).stdout == before
    f.sql(f"UPDATE git_rs.retired_objects SET delete_after=clock_timestamp() WHERE repo_id='{repo}'")
    f.cleanup("team/project")
    assert all(f.s3("HEAD", key, ok=False).stdout == b"404" for key in staged)
    assert all(f.s3("HEAD", key).stdout == b"200" for row in catalog.splitlines() for key in row.split("|"))
    f.results["standalone_orphan_inspection_fences_late_put"] = {"retired_planned_keys": len(staged),
        "advanced_epoch": True, "compaction_required": False, "late_put_redeleted": True}


def thread_spawn_pressure_test(f):
    """A temporary real task cap must not permanently kill an accept loop."""
    assert f.runtime, "OS task-pressure contracts require the actual server image"
    recovered = []
    for listener in ("health", "http", "ssh"):
        name = "thread-pressure-" + listener
        process, port = f.start(name)
        try:
            wait_for(lambda: f.health(name, "/readyz")[0] == 200, "primed metadata readiness")
            record = json.loads(command(["docker", "inspect", process.identifier]).stdout)[0]
            assert record["Id"] == process.identifier
            assert record["Config"]["Labels"]["git-rs.integration-fixture"] == f.identity
            original = record["HostConfig"]["PidsLimit"]
            assert 0 < original <= 64, "finite original runtime task cap required"
            try:
                # Lower only this exact owned container. Existing threads keep
                # running, but Linux rejects the next real pthread creation.
                command(["docker", "update", "--pids-limit", "1", process.identifier])
                with socket.socket(socket.AF_UNIX if listener == "ssh" else socket.AF_INET) as peer:
                    peer.settimeout(3)
                    peer.connect(str(f.socket(name)) if listener == "ssh" else
                                 ("127.0.0.1", f.health_ports[name] if listener == "health" else port))
                    if listener != "ssh":
                        peer.sendall(b"GET /livez HTTP/1.1\r\nHost: fixture.invalid\r\nConnection: close\r\n\r\n")
                    try:
                        assert peer.recv(1) == b"", "exhausted worker capacity must close the connection"
                    except ConnectionResetError:
                        pass
            finally:
                command(["docker", "update", "--pids-limit", str(original), process.identifier])
            assert process.poll() is None, (listener, "thread creation failure terminated the server")
            try:
                live = f.health(name, "/livez")
            except (OSError, http.client.HTTPException) as error:
                raise AssertionError(f"{listener} health listener did not recover") from error
            assert live == (200, b"live\n"), (listener, "health listener did not recover")
            def rejected():
                # Socket/closure destruction precedes counter publication. The
                # independent health loop may observe that short interval.
                status, body = f.health(name, "/metrics")
                assert status == 200
                count = metric_value(body, f'git_rs_admission_rejections_total{{listener="{listener}"}}')
                assert count <= 1, "one failed worker must produce exactly one rejection"
                if count == 1:
                    assert metric_value(body, "git_rs_active_requests") == 0, "failed worker leaked admission"
                    return True
                return False

            wait_for(rejected, "OS worker rejection metric publication")
            environment = f.env
            url = f"http://127.0.0.1:{port}/team/project.git"
            if listener == "ssh":
                # Git appends the host and remote command to the SSH client.
                # Only the fixed bridge argv belongs to the backend CLI.
                bridge = f.base / "thread-pressure-bridge"
                f.write_bridge(bridge, f.socket(name))
                environment = dict(f.env, GIT_SSH_VARIANT="simple",
                    GIT_SSH_COMMAND=shlex.quote(str(bridge)),
                    SSH_ORIGINAL_COMMAND="git-upload-pack 'team/project.git'")
                url = "fixture.invalid:team/project.git"
            assert f.git(f.base, "ls-remote", url, env=environment).stdout == b""
            recovered.append(listener)
        finally:
            f.stop(name)
    f.results["thread_spawn_pressure_recovery"] = recovered


def exercise(f):
    f.cli("migrate")
    print("repeatable, concurrent schema initialization", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: f.cli("migrate"), range(2)))
    f.cli("create", "team/project", "alice")
    thread_spawn_pressure_test(f)
    _, port = f.start("normal")
    url = f"http://127.0.0.1:{port}/team/project.git"
    source = f.base / "source"
    command(["git", "init", "--initial-branch=main", source], env=f.env)
    (source / "data.txt").write_text("initial synthetic contents\n")
    f.git(source, "add", ".")
    f.git(source, "commit", "-m", "Initial failure-test fixture")
    f.git(source, "push", url, "main")
    before = f.git(source, "ls-remote", url).stdout
    gateway = FaultGateway(f.env["GIT_RS_S3_ENDPOINT"])
    try:
        f.env["GIT_RS_S3_ENDPOINT"] = gateway.endpoint
        f.env["GIT_RS_CACHE_BYTES"] = "0"
        _, faulty_port = f.start("faults")
        faulty_url = f"http://127.0.0.1:{faulty_port}/team/project.git"
        print("unknown successful PUT outcome and orphan cleanup", flush=True)
        (source / "data.txt").write_text("new unpublished synthetic contents\n")
        f.git(source, "commit", "-am", "Unpublished dependency failure")
        gateway.arm("unknown-idx-put")
        result = f.git(source, "push", faulty_url, "main", ok=False)
        assert result.returncode, result.stdout
        gateway.reset()
        assert f.git(source, "ls-remote", url).stdout == before
        staged = f.sql("SELECT object_key FROM git_rs.staged_objects ORDER BY object_key").splitlines()
        assert len(staged) == 2, staged
        assert all(f.s3("HEAD", key).stdout == b"200" for key in staged)
        f.cleanup("team/project")
        for key in staged:
            missing = f.s3("HEAD", key, ok=False)
            assert missing.returncode == 22 and missing.stdout == b"404", (key, missing.stdout)
        f.results["unknown_put_orphans_reclaimed"] = len(staged)
        uncertain = f.sql("SELECT object_key FROM git_rs.staged_objects WHERE state='planned'").splitlines()
        assert len(uncertain) == 1, uncertain
        # A provider may finish an abandoned PUT even after the client timed out.
        # Durable tombstones must permit another explicit cleanup of that key.
        f.s3("PUT", uncertain[0], data=source / "data.txt")
        assert f.s3("HEAD", uncertain[0]).stdout == b"200"
        f.sql("UPDATE git_rs.retired_objects SET delete_after=clock_timestamp()")
        f.cleanup("team/project")
        assert f.s3("HEAD", uncertain[0], ok=False).stdout == b"404"
        standalone_orphan_race_test(f, gateway, source, url, faulty_url)

        print("integrity, size limits and recovery from failed downloads", flush=True)
        packs = set(f.sql("SELECT pack_key FROM git_rs.packs WHERE repo_id="
                          "(SELECT id FROM git_rs.repositories WHERE slug='team/project')").splitlines())
        for cache_bytes in ["0", "8192"]:
            for mode in ["corrupt-get", "oversize-get", "short-get"]:
                f.env["GIT_RS_CACHE_BYTES"] = cache_bytes
                _, download_port = f.start(f"download-{cache_bytes}-{mode}")
                f.env["GIT_RS_CACHE_BYTES"] = "0"
                download_url = f"http://127.0.0.1:{download_port}/team/project.git"
                gateway.arm(mode)
                failed = f.base / f"invalid-download-{cache_bytes}-{mode}"
                try:
                    assert f.git(source, "clone", download_url, failed, ok=False).returncode, (cache_bytes, mode)
                    assert gateway.observed_keys(mode, "GET") & packs, (cache_bytes, mode, "missing injection")
                finally:
                    gateway.reset()
                recovered = f.base / f"recovered-download-{cache_bytes}-{mode}"
                f.git(source, "clone", download_url, recovered)
                f.git(recovered, "fsck", "--strict", "--full")
                assert f.git(recovered, "rev-parse", "HEAD").stdout.strip() + b"\trefs/heads/main\n" in before
                # Each variant has completed both its failure and recovery
                # assertions. Do not retain six idle CPU/SQL pools for later cases.
                f.stop(f"download-{cache_bytes}-{mode}")
        f.results["invalid_downloads_rejected"] = {
            "paths": ["admitted private ranges", "RAM cache fills"],
            "faults": ["digest mismatch", "excess content length", "short body"],
        }
        backup_range_test(f, gateway, "team/project", "alice")
        backup_snapshot_test(f, gateway, source, url)
        backup_authority_test(f, gateway)
        supported_ref_catalog_test(f, source, url)
        supported_long_ref_catalog_test(f, source, url)
        cache_lifecycle_test(f, gateway, url)
        f.stop("cache-pins")

        print("durable reader fencing and failed physical DELETE", flush=True)
        epoch = f.sql("SELECT storage_epoch FROM git_rs.repositories WHERE slug='team/project'")
        gateway.arm("pause-get")
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            reader = pool.submit(f.git, source, "ls-remote", faulty_url)
            assert gateway.reached.wait(10), "reader did not reach the S3 gate"
            try:
                assert int(f.sql("SELECT count(*) FROM git_rs.repository_leases WHERE NOT exclusive")) >= 1
                # No database connection needs to remain alive for this hold.
                _, code = f.cleanup("team/project", expected="retry")
                assert code == "worker_failed", code
                assert f.sql("SELECT storage_epoch FROM git_rs.repositories WHERE slug='team/project'") == epoch
            finally:
                gateway.reset()
            assert reader.result().stdout == before
        wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0", "reader lease release")
        def attempts():
            rows = f.sql("SELECT object_key,delete_attempts FROM git_rs.retired_objects WHERE repo_id="
                         "(SELECT id FROM git_rs.repositories WHERE slug='team/project')")
            return {key: int(count) for key, count in (line.split("|") for line in rows.splitlines())}

        f.sql("UPDATE git_rs.retired_objects SET delete_after=clock_timestamp()")
        gateway.arm("delete-fail")
        try:
            _, code = f.cleanup("team/project", expected="retry")
            assert code == "worker_failed", code
            failed_attempts = attempts()
            failed_keys = gateway.observed_keys("delete-fail", "DELETE") & failed_attempts.keys()
            assert failed_keys, "no injected DELETE for a retired team/project key"
        finally:
            gateway.reset()
        assert int(f.sql("SELECT count(*) FROM git_rs.retired_objects")) >= 1
        gateway.arm("observe-delete")
        try:
            f.cleanup("team/project")
            retried = gateway.observed_keys("observe-delete", "DELETE")
            confirmed = attempts()
            assert failed_keys <= retried, (failed_keys, retried)
            assert all(confirmed[key] > failed_attempts[key] for key in failed_keys)
        finally:
            gateway.reset()
        assert int(f.sql("SELECT count(*) FROM git_rs.retired_objects")) >= 2, "retired identities remain permanent"
        assert f.git(source, "ls-remote", url).stdout == before
        f.results["reader_fencing_and_delete_retry"] = "passed"

        print("deadline cancellation during a pending PUT", flush=True)
        f.env["GIT_RS_OPERATION_SECONDS"] = "4"
        _, deadline_port = f.start("deadline")
        del f.env["GIT_RS_OPERATION_SECONDS"]
        deadline_url = f"http://127.0.0.1:{deadline_port}/team/project.git"
        gateway.arm("pause-put")
        start = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            writer = pool.submit(f.git, source, "push", deadline_url, "HEAD:refs/heads/deadline-attempt", ok=False)
            assert gateway.reached.wait(10), "writer did not reach the S3 gate"
            try:
                assert writer.result(timeout=12).returncode
                assert time.monotonic() - start < 12
                assert f.git(source, "ls-remote", url).stdout == before
            finally:
                gateway.reset()
        assert gateway.finished.wait(5), "pending PUT did not finish at the provider"
        wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0", "cancelled request lease release")
        f.cleanup("team/project")
        assert f.git(source, "ls-remote", url).stdout == before
        f.results["deadline_put_no_publication"] = "passed"

        print("fail-closed bucket policy and metadata outage", flush=True)
        gateway.arm("version-enabled")
        epoch = f.sql("SELECT storage_epoch FROM git_rs.repositories WHERE slug='team/project'")
        _, code = f.cleanup("team/project", expected="dead")
        assert code == "bucket_versioning_unsupported", code
        gateway.reset()
        assert f.sql("SELECT storage_epoch FROM git_rs.repositories WHERE slug='team/project'") == epoch
        saved_port = f.env["PGPORT"]
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            f.env["PGPORT"] = str(reservation.getsockname()[1])
            _, unavailable_port = f.start("unavailable")
            assert f.health("unavailable", "/livez") == (200, b"live\n")
            assert f.health("unavailable", "/readyz")[0] == 503
            unavailable_url = f"http://127.0.0.1:{unavailable_port}/team/project.git"
            assert f.git(source, "ls-remote", unavailable_url, ok=False).returncode
        f.env["PGPORT"] = saved_port
        f.results["dependency_fail_closed"] = "passed"

        print("PostgreSQL transport loss immediately before and after COMMIT", flush=True)
        commits = CommitGateway(int(saved_port))
        try:
            f.env["PGPORT"] = str(commits.server_address[1])
            f.env["PGGSSENCMODE"] = "disable"
            _, commit_port = f.start("commit-faults")
            f.env["PGPORT"] = saved_port
            commit_url = f"http://127.0.0.1:{commit_port}/team/project.git"
            count = int(f.sql("SELECT count(*) FROM git_rs.operations"))
            commits.arm("after")
            f.git(source, "push", commit_url, "main")
            assert commits.dropped.is_set(), "COMMIT response was not intercepted"
            assert int(f.sql("SELECT count(*) FROM git_rs.operations")) == count + 1
            assert int(f.sql("SELECT confirmations FROM git_rs.operations ORDER BY committed_at DESC LIMIT 1")) >= 1
            before = f.git(source, "ls-remote", url).stdout
            (source / "data.txt").write_text("transaction rolled back on transport loss\n")
            f.git(source, "commit", "-am", "Synthetic pre-COMMIT disconnect")
            commits.arm("before")
            assert f.git(source, "push", commit_url, "main", ok=False).returncode
            assert commits.dropped.is_set(), "pre-COMMIT request was not intercepted"
            assert int(f.sql("SELECT count(*) FROM git_rs.operations")) == count + 1
            assert f.git(source, "ls-remote", url).stdout == before
            f.cleanup("team/project")
            concurrent_reads(f, gateway, commits, port)
            concurrent_writers(f, gateway, port)
            reserved_receive(f, gateway)
            reclaim_unpublished_bootstrap(f, gateway, source)
        finally:
            commits.close()
        f.results["unknown_commit_confirmation_and_rollback"] = "passed"
        truncation_lease_test(f, source, url)
        truncation_range_test(f, gateway, source, url)
        f.record_memory(phase="failures", required=("normal", "faults"))
    finally:
        gateway.close()


def main():
    require_assertions()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provision", action="store_true")
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/git-rs")
    parser.add_argument("--runtime-image", default=os.environ.get("GIT_RS_TEST_RUNTIME_IMAGE"), required=False)
    parser.add_argument("--revision", default=os.environ.get("GIT_RS_TEST_REVISION"))
    parser.add_argument("--fixture-dir", type=Path, default=os.environ.get("GIT_RS_TEST_FIXTURE_DIR"),
                        help="fresh private directory to retain fixture logs/results after cleanup")
    args = parser.parse_args()
    assert args.runtime_image and args.revision, "failure contracts require an exact prebuilt Git-free runtime"
    local = ROOT / ".local"
    local.mkdir(mode=0o700, exist_ok=True)
    if args.fixture_dir:
        assert args.fixture_dir.parent.is_dir(), "fixture directory parent must already exist"
        args.fixture_dir.mkdir(mode=0o700)
        context = nullcontext(str(args.fixture_dir))
    else:
        context = tempfile.TemporaryDirectory(prefix="failures-", dir=local)
    with context as directory:
        fixture = Fixture(Path(directory), args.binary.resolve(), runtime_image=args.runtime_image, revision=args.revision)
        try:
            fixture.setup(args.provision)
            exercise(fixture)
            fixture.results["status"] = "passed"
        except Exception:
            for path in Path(directory).glob("*.log"):
                print(path.name, path.read_text()[-8000:])
            raise
        finally:
            try:
                fixture.close()
            finally:
                (Path(directory) / "report.json").write_text(json.dumps(fixture.results, indent=2) + "\n")
    print(json.dumps(fixture.results, indent=2))


if __name__ == "__main__":
    main()
