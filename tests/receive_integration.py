"""Real explicit Rust receive fixture. Native Git is an external client only."""
import gzip
import concurrent.futures
from contextlib import closing
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import re
import select
import signal
import socket
import socketserver
import struct
import subprocess
import time
import uuid
import zlib

from integration import Fixture, command, metric_value, pkt, raw_push, require_assertions, wait_for


def packets(data):
    offset = 0
    while offset < len(data):
        size = int(data[offset:offset + 4], 16)
        assert size == 0 or 4 <= size <= 65520
        end = offset + (size or 4)
        assert end <= len(data)
        yield None if not size else data[offset + 4:end]
        offset = end


def pack_objects(objects):
    result = b"PACK" + struct.pack(">II", 2, len(objects))
    for kind, data in objects:
        size = len(data)
        first = (kind << 4) | (size & 15)
        size >>= 4
        header = bytearray([first | (128 if size else 0)])
        while size:
            byte = size & 127
            size >>= 7
            header.append(byte | (128 if size else 0))
        result += bytes(header) + zlib.compress(data)
    return result + hashlib.sha1(result).digest()


def post(port, body, headers=None, *, slug="team/project"):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
    try:
        conn.request("POST", f"/{slug}.git/git-receive-pack", body,
                     {"Content-Type": "application/x-git-receive-pack-request", **(headers or {})})
        response = conn.getresponse()
    except (http.client.RemoteDisconnected, ConnectionResetError):
        return 0, b""
    else:
        # A reset while reading a response must not erase an observed 200.
        return response.status, response.read()
    finally:
        conn.close()


def metrics_request_framing_case(f, port):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as peer:
        peer.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n")
        # EOF before the terminating empty line is not a complete HTTP request.
        # Half-close only the request: the response side must end cleanly without
        # sending metrics. This distinguishes rejection from an early 200 or RST.
        peer.shutdown(socket.SHUT_WR)
        assert peer.recv(1) == b"", "metrics responded to incomplete HTTP headers"
    with socket.create_connection(("127.0.0.1", port), timeout=5) as peer:
        for fragment in (b"GET /met", b"rics HTTP/1.1\r", b"\nHost: local",
                         b"host\r\nConnection: close\r\n", b"\r\n"):
            peer.sendall(fragment)
        response = http.client.HTTPResponse(peer)
        try:
            response.begin()
            assert response.status == 200
            length = int(response.getheader("Content-Length"))
            body = response.read()
            assert len(body) == length, "metrics body differs from Content-Length"
            assert metric_value(body, "git_rs_fixture_receive_admitted") == 0
            assert peer.recv(1) == b"", "metrics response did not end cleanly"
        finally:
            response.close()
    f.results["metrics_complete_request_and_fragmented_headers"] = True


def exercise(f, helper, gateway, commit_gateway, cache_outage):
    f.cli("migrate")
    f.cli("create", "team/project", "alice")
    log_path = f.base / "receive.log"
    log = log_path.open("xb")
    f.logs.append(log)
    env = {**f.env, "GIT_RS_RECEIVE_FIXTURE": str(f.server)}
    program = "/usr/local/bin/tests/receive-fixture" if f.runtime else helper
    child = f.spawn(["--ignored", "--exact", "receive_fixture_process", "--nocapture"],
                    env=env, log=log, fixture_program=program)
    def ready():
        assert child.poll() is None, log_path.read_text()
        return re.search(r"development HTTP 127.0.0.1:(\d+)", log_path.read_text())
    wait_for(ready, "explicit receive fixture")
    assert "optional-cache-outage confirmed" in log_path.read_text()
    initial_cache_connections = cache_outage.connections
    assert initial_cache_connections > 0
    port = int(ready().group(1))
    health_port = int(re.search(r"health 127.0.0.1:(\d+)", log_path.read_text()).group(1))
    metrics_request_framing_case(f, health_port)
    def metrics():
        connection = http.client.HTTPConnection("127.0.0.1", health_port, timeout=5)
        try:
            connection.request("GET", "/metrics")
            return connection.getresponse().read()
        finally:
            connection.close()
    url = f"http://127.0.0.1:{port}/team/project.git"
    f.env["GIT_TRACE_PACKET"] = "1"
    source = f.base / "source"
    f.git(f.base, "init", "-b", "main", source)
    (source / "file").write_text("first\n")
    f.git(source, "add", ".")
    f.git(source, "commit", "-m", "first")
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    tree = f.git(source, "rev-parse", "HEAD^{tree}").stdout.strip()
    # No native server operation is allowed even transiently. Broken server Git
    # configuration is distinct from the genuine external client oracle PATH.
    initial_pack = command(["git", "-C", source, "pack-objects", "--revs", "--stdout"],
                           env=f.env, data=tip + b"\n").stdout
    report = raw_push(port, tip, [b"refs/heads/main"], pack=initial_pack)
    assert b"ok refs/heads/main" in report, report
    f.results["raw_rust_initial_publication"] = True
    names = [b"refs/heads/order-z", b"refs/heads/order-a-\xff"]
    report = raw_push(port, tip, names)
    outer = list(packets(report))
    assert outer[-1] is None and all(record[:1] == b"\x01" for record in outer[:-1])
    nested = b"".join(record[1:] for record in outer[:-1])
    manifest = b"".join(b"0" * 40 + b" " + tip + b" " + name + b"\n" for name in names)
    operation = "(SELECT id FROM git_rs.operations WHERE commands=decode('" + manifest.hex() + "','hex'))"
    assert f.sql("SELECT count(*) FROM git_rs.operations WHERE id=" + operation) == "1"
    assert f.sql("SELECT encode(name,'hex') FROM git_rs.ref_updates WHERE operation_id=" + operation +
                 " ORDER BY ordinal").splitlines() == [name.hex() for name in names]
    assert list(packets(nested)) == [b"unpack ok\n", *(b"ok " + name + b"\n" for name in names), None]
    f.results["exact_ordered_byte_preserved_sql_manifest_and_status"] = True
    pack_cases(f, port, tip)

    def rejected(label, body, headers=None, *, before_status=False):
        before = state(f)
        status, report = post(port, body, headers)
        if before_status:
            assert status == 0, (label, "expected rejection before HTTP success", status, report)
        assert b"ok refs/" not in report, (label, status, report)
        assert state(f) == before, (label, "partial publication or staged upload")
        f.results.setdefault("rejected_cases", []).append(label)
        return status, report

    zero = b"0" * 40
    def commands(name=b"refs/heads/carrier", target=tip):
        return pkt(zero + b" " + target + b" " + name + b"\0report-status side-band-64k") + b"0000"
    identity = b"Fixture <fixture@example.invalid> 1577836800 +0000\n"
    good = b"tree " + tree + b"\nparent " + tip + b"\nauthor " + identity + b"committer " + identity + b"\ngood\n"
    blob = bytes.fromhex(f.git(source, "rev-parse", "HEAD:file").stdout.decode().strip())
    control = pack_objects([(2, b"100644 bad-name\0" + blob)])
    assert b"ok refs/heads/tree-control" in raw_push(port, tip, [b"refs/heads/tree-control"], pack=control)
    for label, kind, data in [
        ("unreachable-commit", 1, good.replace(b"author " + identity, b"author invalid\n")),
        ("unreachable-tag", 4, b"object " + tip + b"\ntype invalid\ntag bad\n\nbad\n"),
        ("unreachable-tree", 2, b"100644 bad/name\0" + blob),
        ("missing-typed-parent", 1, good.replace(b"parent " + tip, b"parent " + b"f" * 40)),
        ("wrong-tree-kind", 1, good.replace(b"tree " + tree, b"tree " + tip)),
    ]:
        status, report = rejected(label, commands() + pack_objects([(kind, data)]))
        assert status == 200 and b"ng refs/heads/carrier" in report, (label, status, report)
    malformed = good.replace(b"author " + identity, b"author invalid\n")
    rejected("duplicate-physical-unreachable", commands() + pack_objects([(1, malformed), (1, malformed)]))
    bad_module = b'[submodule "x"]\n\tpath = -evil\n\turl = https://example.invalid/x\n'
    bad_module_tree = b"100644 .gitmodules\0" + bytes.fromhex("f7c64f494ac830a8bd41d82d4f3d18b7d5445854")
    bad_module_commit = b"tree 176b92700401d61c379c2d2f25301830b54c50f1\nauthor A <a@example.invalid> 1 +0000\ncommitter A <a@example.invalid> 1 +0000\n\nfixture\n"
    rejected("unreachable-gitmodules-path", commands() + pack_objects([
        (3, bad_module), (2, bad_module_tree), (1, bad_module_commit)]))
    def physical_id(kind, data):
        return hashlib.sha1(kind + b" " + str(len(data)).encode() + b"\0" + data).digest()
    tab_module = b'[submodule "x"]\npath = sub\nurl = "https://example.invalid/a\\tb"\n'
    tab_tree = b"100644 .gitmodules\0" + physical_id(b"blob", tab_module)
    tab_commit = (b"tree " + physical_id(b"tree", tab_tree).hex().encode() + b"\nauthor " + identity +
                  b"committer " + identity + b"\nnative-compatible config\n")
    tab_tip = physical_id(b"commit", tab_commit).hex().encode()
    status, report = post(port, commands(b"refs/heads/modules-tab", tab_tip) + pack_objects([
        (3, tab_module), (2, tab_tree), (1, tab_commit)]))
    assert status == 200 and b"ok refs/heads/modules-tab" in report, (status, report)
    assert f.sql("SELECT encode(oid,'hex') FROM git_rs.refs WHERE name=convert_to('refs/heads/modules-tab','UTF8')") == tab_tip.decode()
    f.results["maintained_gitmodules_policy_real_publication"] = True
    batch = (pkt(zero + b" " + tip + b" refs/heads/first\0report-status") +
             pkt(zero + b" " + b"f" * 40 + b" refs/heads/second") + b"0000" + pack_objects([]))
    rejected("whole-batch-without-atomic", batch)
    valid = commands() + pack_objects([])
    for label, body in [("bad-crc", gzip.compress(valid)[:-8] + b"\0" * 8),
                        ("truncated-gzip", gzip.compress(valid)[:-1]),
                        ("trailing-gzip", gzip.compress(valid) + b"trailing")]:
        rejected(label, body, {"Content-Encoding": "gzip"})
    for label, body in [("trailing-pack", valid + b"tail"), ("bad-pack-hash", valid[:-1] + bytes([valid[-1] ^ 1])),
                        ("truncated-pack", valid[:-1]), ("delimiter", b"0001"),
                        ("response-end", b"0002"), ("bad-length", b"zzzz")]:
        rejected(label, body)
    # Pause before framed EOF. No PUT, COMMIT or positive ACK may escape.
    before = state(f)
    with socket.create_connection(("127.0.0.1", port), 10) as peer:
        peer.settimeout(.2)
        peer.sendall(("POST /team/project.git/git-receive-pack HTTP/1.1\r\nHost: localhost\r\n"
                      "Content-Type: application/x-git-receive-pack-request\r\n"
                      f"Content-Length: {len(valid) + 1}\r\n\r\n").encode() + valid)
        try:
            early = peer.recv(4096)
        except TimeoutError:
            early = b""
        assert not early, ("publication before framed EOF", early)
        assert state(f) == before
        peer.shutdown(socket.SHUT_WR)
        try:
            tail = peer.recv(4096)
        except ConnectionResetError:
            tail = b""
        assert b"ok refs/" not in tail
    wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0", "receive source cleanup")
    assert state(f) == before, "short Content-Length must not publish after premature socket EOF"
    # Malformed HTTP framing must not bypass the exact CL/chunk completion owner.
    for label, headers, body in [
        ("short-content-length", f"Content-Length: {len(valid)+1}\r\n", valid),
        ("bad-chunk-crlf", "Transfer-Encoding: chunked\r\n", f"{len(valid):x}\r\n".encode() + valid + b"XX0\r\n\r\n"),
        ("bad-chunk-size", "Transfer-Encoding: chunked\r\n", b"zz\r\n"),
        ("chunk-trailer", "Transfer-Encoding: chunked\r\n", f"{len(valid):x}\r\n".encode() + valid + b"\r\n0\r\nUnexpected: tail\r\n\r\n"),
        ("duplicate-cl", "Content-Length: 0\r\nContent-Length: 0\r\n", b""),
        ("cl-and-te", "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n", b"0\r\n\r\n"),
    ]:
        before = state(f)
        with socket.create_connection(("127.0.0.1", port), 10) as peer:
            peer.settimeout(20)
            peer.sendall(("POST /team/project.git/git-receive-pack HTTP/1.1\r\nHost: localhost\r\n"
                          "Content-Type: application/x-git-receive-pack-request\r\n" + headers + "\r\n").encode() + body)
            peer.shutdown(socket.SHUT_WR)
            if label in ("duplicate-cl", "cl-and-te"):
                with closing(http.client.HTTPResponse(peer)) as response:
                    response.begin()
                    assert response.status == 400, (label, response.status)
                    reply = response.read(4096)
            else:
                try:
                    reply = peer.recv(4096)
                except ConnectionResetError:
                    reply = b""
            assert b"ok refs/" not in reply, (label, reply)
        wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0", label + " cleanup")
        assert state(f) == before, label
        f.results.setdefault("rejected_cases", []).append(label)

    # Accepted gzip and genuinely pack-less deletion exercise both positive
    # transport boundaries; no empty catalog pack is manufactured.
    counts = f.sql("SELECT count(*) FROM git_rs.packs")
    status, report = post(port, gzip.compress(commands(b"refs/heads/gzip") + pack_objects([])),
                          {"Content-Encoding": "gzip"})
    assert status == 200 and b"ok refs/heads/gzip" in report, (status, report)
    evidence = ("SELECT xmin::text FROM git_rs.receive_tip_catalog WHERE repo_id="
                "(SELECT id FROM git_rs.repositories WHERE slug='team/project')")
    catalog_version = f.sql(evidence)
    assert catalog_version
    delete = pkt(tip + b" " + zero + b" refs/heads/gzip\0report-status side-band-64k") + b"0000"
    status, report = post(port, delete)
    assert status == 200 and b"ok refs/heads/gzip" in report, (status, report)
    assert f.sql("SELECT count(*) FROM git_rs.packs") == counts
    assert f.sql(evidence) == catalog_version, "a pure deletion must not rewrite the catalog proof"
    f.results["gzip_and_packless_delete"] = True
    # A no-report delete has no pkt-line result. The HTTP status must still
    # distinguish a confirmed commit from both SQL failure and stale old OID.
    name = b"refs/heads/no-report"
    assert b"ok " + name in raw_push(port, tip, [name])
    delete = pkt(tip + b" " + zero + b" " + name) + b"0000"
    before = state(f)
    commit_gateway.arm("before")
    assert post(port, delete) == (500, b"")
    assert commit_gateway.dropped.wait(2) and state(f) == before
    assert post(port, delete) == (200, b"")
    assert f.sql("SELECT count(*) FROM git_rs.refs WHERE name=convert_to('refs/heads/no-report','UTF8')") == "0"
    after = state(f)
    assert after != before and post(port, delete) == (500, b"")
    status, report = post(port, pkt(tip + b" " + zero + b" " + name + b"\0report-status") + b"0000")
    assert status == 200 and b"ng " + name in report and state(f) == after
    for body, headers in [(b"0000", {}), (gzip.compress(b"0000"), {"Content-Encoding": "gzip"})]:
        before = state(f)
        assert post(port, body, headers) == (200, b"")
        assert state(f) == before, "HTTP typed no-op must not create a publication transaction"
    rejected("noop-trailing-payload", b"0000unexpected", before_status=True)
    rejected("noop-truncated-gzip", gzip.compress(b"0000")[:-1], {"Content-Encoding": "gzip"}, before_status=True)
    f.results["typed_http_noop_completion_no_publication"] = True
    fault_cases(f, port, tip, tree, commands, gateway, commit_gateway)
    raw_ssh_case(f, tip)
    deadline_cases(f, port, tip, metrics)
    output_backpressure_case(f, port, tip, metrics)
    native_upload_cases(f, tip)
    bridge = f.base / "bridge"
    f.write_bridge(bridge, f.socket("receive"))
    ssh_env = {**f.env, "GIT_SSH_COMMAND": str(bridge), "GIT_SSH_VARIANT": "simple",
               "SSH_ORIGINAL_COMMAND": "git-receive-pack 'team/project.git'"}
    # Characterize both interactive empty-command and single-pack clients even
    # when one fails; defer the aggregate assertion, never mark a failed gate green.
    native = {}
    def native_case(label, *args, env=None):
        result = f.git(source, *args, env=env, ok=False)
        native[label] = {"returncode": result.returncode, "stderr": result.stderr.decode(errors="replace")[-8000:]}
        (f.base / (label + ".stderr")).write_bytes(result.stderr)
        return result
    f.cli("create", "team/native-empty", "alice")
    native_case("http-first-push", "push", "--atomic", url.replace("team/project.git", "team/native-empty.git"), "main")
    before_noop = state(f)
    native_case("ssh-noop", "push", "ssh://fixture/team/project.git", "main", env=ssh_env)
    assert state(f) == before_noop, "SSH no-op must not publish"
    created = native_case("ssh-create", "push", "ssh://fixture/team/project.git", "main:refs/heads/ssh", env=ssh_env)
    if created.returncode == 0:
        assert f.sql("SELECT count(*) FROM git_rs.refs WHERE name=convert_to('refs/heads/ssh','UTF8')") == "1"
    f.git(source, "branch", "other")
    f.git(source, "tag", "-a", "v1", "-m", "tag")
    native_case("http-atomic", "push", "--atomic", url, "other")
    native_case("http-mirror", "push", "--mirror", url)
    before_noop = state(f)
    noop = native_case("http-noop", "push", url, "main")
    assert b"Everything up-to-date" in noop.stderr, noop.stderr
    assert state(f) == before_noop, "native no-op must not publish"
    native_case("http-delete", "push", url, ":other")
    f.results["native_clients"] = native
    wait_for(lambda: metric_value(metrics(), "git_rs_fixture_receive_admitted") == 0, "actual receive permit cleanup")
    native_count = metric_value(metrics(), 'git_rs_subprocess_duration_seconds_count{program="git"}')
    assert native_count == 0, "receive must not invoke any native server subprocess or fallback"
    f.results["rust_handler_native_subprocess_count"] = native_count
    assert cache_outage.connections == initial_cache_connections, "receive must not contact the unavailable optional cache"
    f.results["optional_cache_outage_no_receive_dependency"] = True
    assert all(case["returncode"] == 0 for case in native.values()), native
    assert f.sql("SELECT count(*) FROM git_rs.refs WHERE name=convert_to('refs/heads/other','UTF8')") == "0"
    f.results["native_http_push_mirror_noop_delete"] = True
    # A real native SSH client keeps stdin open awaiting status. This must finish
    # on the single-pack boundary, never a socket-wide EOF probe.
    assert f.sql("SELECT count(*) FROM git_rs.refs WHERE name=convert_to('refs/heads/ssh','UTF8')") == "0", "native mirror must remove a remote-only branch"
    assert "rust-receive-ssh result=Ok(())" in log_path.read_text()
    f.results["native_interactive_ssh"] = True


def state(f):
    return f.sql("SELECT (SELECT jsonb_agg(r ORDER BY repo_id,name) FROM git_rs.refs r),"
                 "(SELECT count(*) FROM git_rs.packs),(SELECT count(*) FROM git_rs.operations),"
                 "(SELECT count(*) FROM git_rs.staged_objects),"
                 "(SELECT generation FROM git_rs.repositories WHERE slug='team/project')")


def authority(f):
    return f.sql("SELECT (SELECT jsonb_agg(r ORDER BY repo_id,name) FROM git_rs.refs r),"
                 "(SELECT count(*) FROM git_rs.packs),(SELECT count(*) FROM git_rs.operations),"
                 "(SELECT generation FROM git_rs.repositories WHERE slug='team/project')")


def pack_cases(f, port, tip):
    def oid(data):
        return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).digest()
    def finish(entries):
        data = b"PACK" + struct.pack(">II", 2, len(entries)) + b"".join(entries)
        return data + hashlib.sha1(data).digest()
    thin = b"\x7a" + oid(b"first\n") + zlib.compress(b"\x06\x07\x07second\n")
    forward = [b"\x76" + oid(b"abcd") + zlib.compress(b"\x04\x05\x90\x04\x01e"),
               b"\x76" + oid(b"abc") + zlib.compress(b"\x03\x04\x90\x03\x01d"),
               b"\x33" + zlib.compress(b"abc")]
    base = b"\x33" + zlib.compress(b"abc")
    assert len(base) < 128
    ofs = [base, b"\x66" + bytes([len(base)]) + zlib.compress(b"\x03\x04\x90\x03\x01d")]
    for label, entries, expected in [
        ("thin-cross-pack", [thin], [b"second\n"]),
        ("forward-chain", forward, [b"abc", b"abcd", b"abcde"]),
        ("ofs-delta", ofs, [b"abc", b"abcd"]),
    ]:
        pack = finish(entries)
        report = raw_push(port, tip, [b"refs/heads/" + label.encode()], pack=pack)
        assert b"ok refs/heads/" + label.encode() in report, (label, report)
        key = f.sql("SELECT p.pack_key FROM git_rs.packs p JOIN git_rs.repositories r ON r.id=p.repo_id "
                    "WHERE r.slug='team/project' ORDER BY p.generation DESC LIMIT 1")
        path = f.base / (label + ".pack")
        path.write_bytes(f.s3("GET", key).stdout)
        # External pinned Git checks the exact immutable S3 bytes, not a mocked
        # adapter output. The normalized pack must be physically self-contained.
        f.git(f.base / "source", "index-pack", "--strict", path)
        manifest = f.git(f.base / "source", "verify-pack", "-v", path.with_suffix(".idx")).stdout
        ids = {line.split()[0] for line in manifest.splitlines()
               if re.fullmatch(b"[0-9a-f]{40}", line.split()[0])}
        assert ids == {oid(data).hex().encode() for data in expected}, (label, manifest)
    f.results["real_s3_normalized_thin_forward_ofs_native_manifests"] = 3
    zero = b"0" * 40
    prefix = pkt(zero + b" " + tip + b" refs/heads/broken-delta\0report-status") + b"0000"
    for label, entries in [
        ("cycle", [b"\x7a" + oid(b"cycle-b") + zlib.compress(b"\x07\x07\x07cycle-a"),
                   b"\x7a" + oid(b"cycle-a") + zlib.compress(b"\x07\x07\x07cycle-b")]),
        ("missing-base", [b"\x76" + b"f" * 20 + zlib.compress(b"\x03\x04\x90\x03\x01d")]),
        ("zero-delta-opcode", [b"\x73" + oid(b"first\n") + zlib.compress(b"\x06\x07\0")]),
        ("delta-bomb", [b"\x77" + oid(b"first\n") + zlib.compress(b"\x06\x81\x80\x80\x40\x01x")]),
    ]:
        before = state(f)
        status, report = post(port, prefix + finish(entries))
        assert b"ok refs/" not in report and state(f) == before, (label, status, report)
        f.results.setdefault("rejected_cases", []).append(label)


def deadline_cases(f, port, tip, metrics):
    # Keep both peers open. Feed a valid request prefix for ten seconds, then
    # go quiet: a fresh 15-second idle timeout would now finish much too late.
    pack = pack_objects([(3, b"synthetic partial pack")])
    commands = pkt(b"0" * 40 + b" " + tip + b" refs/heads/stalled\0report-status") + b"0000"
    leases = "SELECT id FROM git_rs.repository_leases"
    for transport in ("http", "ssh"):
        before = state(f)
        if transport == "http":
            address = ("127.0.0.1", port)
            prefix = ("POST /team/project.git/git-receive-pack HTTP/1.1\r\nHost: localhost\r\n"
                      "Content-Type: application/x-git-receive-pack-request\r\n"
                      f"Content-Length: {len(commands) + len(pack)}\r\n\r\n").encode()
            tail = commands + pack
            peer = socket.socket()
        else:
            address = str(f.socket("receive"))
            prefix = b"".join(pkt(field) for field in
                              (b"git-rs-ssh-1", b"alice", b"team/project", b"git-receive-pack", b""))
            prefix += commands + pack[:12]
            tail = pack[12:]
            peer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        with peer:
            peer.settimeout(10)
            peer.connect(address)
            started = time.monotonic()
            peer.sendall(prefix)
            wait_for(lambda: metric_value(metrics(), "git_rs_fixture_receive_admitted") == 1,
                     transport + " admitted source owner")
            wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases") == "1",
                     transport + " live source hold")
            owner, = f.sql(leases).splitlines()
            assert state(f) == before
            # A second real request uses the remaining shared slot and completes.
            report = raw_push(port, tip, [b"refs/heads/foreign-" + transport.encode()])
            assert b"ok refs/heads/foreign-" + transport.encode() in report, report
            assert owner in f.sql(leases).splitlines(), (transport, "no overlap with foreign publication")
            foreign = state(f)
            output = bytearray()
            sent = 0
            while True:
                elapsed = time.monotonic() - started
                assert elapsed < 18, (transport, "missed 15s operation deadline", elapsed)
                if sent < 10 and elapsed >= sent + 1:
                    assert elapsed < 12, (transport, "late fixture input", elapsed)
                    peer.sendall(tail[sent:sent + 1])
                    sent += 1
                    continue
                next_event = sent + 1 if sent < 10 else 18
                if not select.select([peer], [], [], next_event - elapsed)[0]:
                    continue
                try:
                    data = peer.recv(4096)
                except ConnectionResetError:
                    break
                if not data:
                    break
                output.extend(data)
            elapsed = time.monotonic() - started
            assert sent == 10 and 12 <= elapsed <= 18, (transport, sent, elapsed)
            assert b"ok refs/heads/stalled" not in output
            wait_for(lambda: metric_value(metrics(), "git_rs_fixture_receive_admitted") == 0,
                     transport + " actual stop and admission cleanup")
            assert f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0"
            assert state(f) == foreign, "deadline must not publish late or remove foreign work"
            f.results.setdefault("receive_deadline_seconds", {})[transport] = elapsed
    f.results["http_ssh_absolute_deadline_and_foreign_work"] = True


def raw_ssh_case(f, tip):
    from failures import receive_exact
    payload = bytearray()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.settimeout(20)
        peer.connect(str(f.socket("receive")))
        peer.sendall(b"".join(pkt(field) for field in
                     (b"git-rs-ssh-1", b"alice", b"team/project", b"git-receive-pack", b"")))
        peer.sendall(pkt(b"0" * 40 + b" " + tip + b" refs/heads/ssh-raw\0report-status side-band-64k") +
                     b"0000" + pack_objects([(3, b"ssh-body")]))
        # Keep the write half open until the backend's actual framed terminal
        # outcome. This exercises Engine, not only the lower adapter's test API.
        while True:
            size = int.from_bytes(receive_exact(peer, 4), "big")
            if not size:
                assert receive_exact(peer, 1) == b"\0"
                break
            assert size <= 65536 and len(payload) + size <= 256 * 1024
            payload.extend(receive_exact(peer, size))
    records = iter(packets(payload))
    for record in records:
        if record is None:
            break
    else:
        raise AssertionError("missing SSH advertisement flush")
    nested = bytearray()
    for record in records:
        if record is None:
            break
        assert record[:1] == b"\x01", record
        nested.extend(record[1:])
    else:
        raise AssertionError("missing outer SSH report-status flush")
    assert list(records) == [], "unexpected bytes after outer report-status flush"
    assert list(packets(nested)) == [b"unpack ok\n", b"ok refs/heads/ssh-raw\n", None]
    assert f.sql("SELECT count(*) FROM git_rs.refs WHERE name=convert_to('refs/heads/ssh-raw','UTF8')") == "1"
    f.results["engine_ssh_open_stdin_exact_nested_status"] = True


def output_backpressure_case(f, port, tip, metrics):
    prefix = "refs/heads/output-gate/"
    f.sql("INSERT INTO git_rs.refs(repo_id,name,oid) SELECT id,convert_to('" + prefix +
          "'||lpad(n::text,6,'0')||repeat('x',950),'UTF8'),decode('" + tip.decode() +
          "','hex') FROM git_rs.repositories CROSS JOIN generate_series(1,6000) n WHERE slug='team/project'")
    peer = socket.socket()
    peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
    peer.settimeout(20)
    try:
        peer.connect(("127.0.0.1", port))
        started = time.monotonic()
        peer.sendall(b"GET /team/project.git/info/refs?service=git-receive-pack HTTP/1.1\r\nHost: localhost\r\n\r\n")
        # Peek without draining: output has started, but more than the bounded
        # socket buffers remains. Keep this peer alive and unread through deadline.
        assert peer.recv(1, socket.MSG_PEEK) == b"H"
        assert metric_value(metrics(), "git_rs_fixture_receive_admitted") == 1
        assert f.sql("SELECT count(*) FROM git_rs.repository_leases") == "1"
        wait_for(lambda: metric_value(metrics(), "git_rs_fixture_receive_admitted") == 0,
                 "absolute output deadline releases actual source and admission", deadline=started + 18)
        elapsed = time.monotonic() - started
        assert 12 <= elapsed <= 18, ("backpressured advertisement missed its 15s deadline", elapsed)
        assert f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0"
        f.results["real_http_output_backpressure_seconds"] = elapsed
    finally:
        peer.close()
        f.sql("DELETE FROM git_rs.refs WHERE substring(name from 1 for " + str(len(prefix)) +
              ")=convert_to('" + prefix + "','UTF8')")


def native_upload_cases(f, tip):
    _, upload_port = f.start("native-upload")
    http_clone = f.base / "http-clone.git"
    f.git(f.base, "clone", "--bare", f"http://127.0.0.1:{upload_port}/team/project.git", http_clone)
    assert f.git(http_clone, "rev-parse", "refs/heads/main").stdout.strip() == tip
    assert f.git(http_clone, "show", "main:file").stdout == b"first\n"
    f.git(http_clone, "fsck", "--strict")
    bridge = f.base / "upload-bridge"
    f.write_bridge(bridge, f.socket("native-upload"))
    env = {**f.env, "GIT_SSH_COMMAND": str(bridge), "GIT_SSH_VARIANT": "simple",
           "SSH_ORIGINAL_COMMAND": "git-upload-pack 'team/project.git'"}
    ssh_clone = f.base / "ssh-clone.git"
    f.git(f.base, "clone", "--bare", "ssh://fixture/team/project.git", ssh_clone, env=env)
    assert f.git(ssh_clone, "rev-parse", "refs/heads/main").stdout.strip() == tip
    f.git(ssh_clone, "fsck", "--strict")
    f.stop("native-upload")
    f.results["native_upload_http_and_cancel_joined_ssh_bridge"] = True


def fault_cases(f, port, tip, tree, commands, gateway, commit_gateway):
    identity = b"Fixture <fixture@example.invalid> 1577836800 +0000\n"
    def incoming(label):
        data = b"tree " + tree + b"\nparent " + tip + b"\nauthor " + identity + b"committer " + identity + b"\n" + label.encode() + b"\n"
        oid = hashlib.sha1(b"commit " + str(len(data)).encode() + b"\0" + data).hexdigest().encode()
        return commands(b"refs/heads/" + label.encode(), oid) + pack_objects([(1, data)])
    for mode in ("before", "after"):
        before = authority(f)
        commit_gateway.arm(mode)
        status, report = post(port, incoming("commit-" + mode))
        assert commit_gateway.dropped.wait(2), (mode, "COMMIT gate not exercised")
        if mode == "before":
            assert b"ok refs/" not in report and authority(f) == before, (mode, status, report)
        else:
            assert status == 200 and b"ok refs/heads/commit-after" in report, (status, report)
            assert authority(f) != before
            # Exactly one operation survives the lost reply and fresh WAL-producing
            # exact-manifest confirmation; never publish an inferred success.
            assert f.sql("SELECT count(*) FROM git_rs.operations WHERE position(convert_to('commit-after','UTF8') in commands)>0 AND confirmations>0") == "1"
    f.results["lost_commit_before_after_confirmation"] = True
    # COMMIT is already durable while the SQL reply is held. Losing the client
    # output cannot turn that committed publication into a rejected transaction.
    body = incoming("lost-output")
    commit_gateway.arm("pause-after")
    peer = socket.create_connection(("127.0.0.1", port), 10)
    try:
        peer.sendall(("POST /team/project.git/git-receive-pack HTTP/1.1\r\nHost: localhost\r\n"
                      "Content-Type: application/x-git-receive-pack-request\r\n"
                      f"Content-Length: {len(body)}\r\n\r\n").encode() + body)
        assert commit_gateway.dropped.wait(5), "after-COMMIT output gate not reached"
        committed = authority(f)
        assert f.sql("SELECT count(*) FROM git_rs.refs WHERE name=convert_to('refs/heads/lost-output','UTF8')") == "1"
        peer.shutdown(socket.SHUT_RDWR)
    finally:
        peer.close()
        commit_gateway.release.set()
    wait_for(lambda: f.sql("SELECT count(*) FROM git_rs.repository_leases") == "0", "lost-output cleanup")
    assert authority(f) == committed
    f.results["lost_output_keeps_confirmed_publication"] = True
    before = authority(f)
    prior_staged = set(f.sql("SELECT object_key FROM git_rs.staged_objects").splitlines())
    gateway.arm("unknown-idx-put")
    status, report = post(port, incoming("unknown-put"))
    gateway.reset()
    assert b"ok refs/" not in report and authority(f) == before, (status, report)
    uncertain = set(f.sql("SELECT object_key FROM git_rs.staged_objects").splitlines()) - prior_staged
    assert len(uncertain) == 2, uncertain
    for key in uncertain:
        assert f.s3("HEAD", key).stdout == b"200", ("successful PUT must remain recoverable after lost reply", key)
    states = f.sql("SELECT state FROM git_rs.staged_objects WHERE object_key IN (" +
                   ",".join("'" + key + "'" for key in uncertain) + ") ORDER BY state").splitlines()
    assert states == ["planned", "uploaded"], states
    f.results["lost_put_journal"] = True

    # The first actual PUT is gated after both journal rows are durable. A
    # disjoint ref-only publication then changes generation under the first held
    # snapshot: old-OID CAS, not snapshot-generation equality, must decide it.
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        before = authority(f)
        prior_staged = set(f.sql("SELECT object_key FROM git_rs.staged_objects").splitlines())
        gateway.arm("pause-put")
        future = pool.submit(post, port, incoming("disjoint-a"))
        try:
            assert gateway.reached.wait(5), "before-PUT gate not reached"
            assert authority(f) == before and not future.done()
            planned = set(f.sql("SELECT object_key FROM git_rs.staged_objects").splitlines()) - prior_staged
            assert len(planned) == 2, planned
            rows = f.sql("SELECT operation_id::text||'|'||state FROM git_rs.staged_objects WHERE object_key IN (" +
                         ",".join("'" + key + "'" for key in planned) + ")").splitlines()
            assert len(rows) == 2 and rows[0] == rows[1] and rows[0].endswith("|planned"), rows
            for key in planned:
                reply = f.s3("HEAD", key, ok=False)
                assert reply.returncode == 22 and reply.stdout == b"404", ("journal must precede actual PUT", key, reply.stdout)
            report = raw_push(port, tip, [b"refs/heads/disjoint-b"])
            assert b"ok refs/heads/disjoint-b" in report, report
        finally:
            gateway.reset()
        status, report = future.result(timeout=20)
        assert status == 200 and b"ok refs/heads/disjoint-a" in report, (status, report)
    f.results["staged_before_put_and_disjoint_generation"] = True
    for fence in ("old-oid", "acl", "epoch", "lease"):
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            gateway.arm("pause-put")
            future = pool.submit(post, port, incoming("fence-" + fence))
            try:
                assert gateway.reached.wait(5), (fence, "PUT not reached")
                if fence == "old-oid":
                    report = raw_push(port, tip, [b"refs/heads/fence-old-oid"])
                    assert b"ok refs/heads/fence-old-oid" in report, report
                elif fence == "acl":
                    f.sql("UPDATE git_rs.acl_grants SET role='reader' WHERE principal='alice'")
                elif fence == "epoch":
                    f.sql("UPDATE git_rs.repositories SET storage_epoch=storage_epoch+1 WHERE slug='team/project'")
                else:
                    f.sql("UPDATE git_rs.repository_leases SET expires_at=clock_timestamp()-interval '1 second'")
                before_release = authority(f)
            finally:
                gateway.reset()
            status, report = future.result(timeout=20)
            assert b"ok refs/" not in report and authority(f) == before_release, (fence, status, report)
            if fence == "acl":
                f.sql("UPDATE git_rs.acl_grants SET role='owner' WHERE principal='alice'")
    f.results["publication_old_oid_acl_epoch_live_lease_fences"] = True


def bootstrap_publication(f, commit_gateway, gateway):
    """Exercise atomic closure publication through the production serve entrypoint."""
    f.cli("migrate")
    slug = "team/receive-closure"
    f.cli("create", slug, "alice")
    source = f.base / "closure-source"
    f.git(f.base, "init", "-b", "main", source)
    (source / "file").write_text("first\n")
    # Incompressible data forces a full 8 MiB part and a short final part.
    (source / "payload").write_bytes(random.Random(4731).randbytes(9 << 20))
    f.git(source, "add", "file")
    f.git(source, "add", "payload")
    f.git(source, "commit", "-m", "bootstrap")

    def publication():
        return f.sql("""
            SELECT (SELECT jsonb_agg(r ORDER BY r.id) FROM git_rs.repositories r),
                   (SELECT jsonb_agg(r ORDER BY r.repo_id,r.name) FROM git_rs.refs r),
                   (SELECT jsonb_agg(p ORDER BY p.pack_key) FROM git_rs.packs p),
                   (SELECT jsonb_agg(o ORDER BY o.id) FROM git_rs.operations o),
                   (SELECT jsonb_agg(c ORDER BY c.pack_key) FROM git_rs.receive_closed_packs c)
        """)

    def closure():
        return f.sql("""
            SELECT c.entries, o.confirmations > 0
            FROM git_rs.receive_closed_packs c
            JOIN git_rs.packs p ON p.pack_key=c.pack_key
            JOIN git_rs.operations o
              ON (o.id,o.repo_id,o.generation)=(p.operation_id,p.repo_id,p.generation)
            JOIN git_rs.repositories r ON r.id=p.repo_id
            WHERE c.storage_epoch=r.storage_epoch AND c.validator=1
              AND (c.operation_id,c.native_hash,c.idx_key,c.pack_digest,c.idx_digest,c.pack_size,c.idx_size)
                = (p.operation_id,p.native_hash,p.idx_key,p.pack_digest,p.idx_digest,p.pack_size,p.idx_size)
        """)

    f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"] = "multipart-bootstrap-v1"
    try:
        _, port = f.start("closure-bootstrap")
    finally:
        del f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"]
    url = f"http://127.0.0.1:{port}/{slug}.git"
    before = publication()
    def staged():
        return set(f.sql("SELECT object_key,state FROM git_rs.staged_objects WHERE retired_at IS NULL").splitlines())

    for mode in ("unknown-multipart-init", "multipart-complete-error", "unknown-pack-complete",
                 "corrupt-get", "short-get", "unknown-idx-complete", "corrupt-idx-get"):
        prior_intents = staged()
        gateway.arm(mode)
        try:
            rejected = f.git(source, "push", "--porcelain", url, "main", ok=False)
            assert rejected.returncode != 0 and publication() == before, rejected.stderr
            assert not f.git(source, "ls-remote", "--refs", url).stdout
            if mode in ("corrupt-get", "short-get"):
                assert gateway.pack_gets > 0, "multipart did not read back the completed pack"
                injected = gateway.observed_keys(mode, "GET")
                assert injected, (mode, "no injected pack response")
            else:
                assert gateway.reached.is_set(), (mode, "multipart did not reach its fault boundary")
        finally:
            gateway.reset()
        new_intents = staged() - prior_intents
        assert len(new_intents) == 2 and prior_intents <= staged(), (mode, new_intents)
        assert sorted(row.rsplit(".", 1)[1] for row in new_intents) == ["idx|planned", "pack|planned"]
        if mode in ("corrupt-get", "short-get"):
            assert any(key + "|planned" in new_intents for key in injected), (mode, injected, new_intents)
        if mode in ("unknown-pack-complete", "corrupt-get"):
            failed_pack = next(row.removesuffix("|planned") for row in new_intents if row.endswith(".pack|planned"))
            assert f.s3("HEAD", failed_pack).stdout == b"200", "completed pack lost its reconciliation intent"
    marker_write = b"INSERT INTO receive_closed_packs "
    commit_gateway.arm("before", operation=marker_write)
    rejected = f.git(source, "push", "--porcelain", url, "main", ok=False)
    assert commit_gateway.dropped.wait(2), "closure publication transaction did not reach pre-COMMIT gate"
    assert rejected.returncode != 0 and publication() == before, rejected.stderr
    assert not f.git(source, "ls-remote", "--refs", url).stdout

    commit_gateway.arm("after", operation=marker_write)
    f.git(source, "push", url, "main")
    assert commit_gateway.dropped.wait(2), "closure publication transaction did not reach post-COMMIT gate"
    assert closure() == "4|t", "expected one proven pack, confirmed after losing the COMMIT reply"
    assert f.sql("SELECT count(*) FROM git_rs.receive_closed_packs") == "1"
    pack_key, pack_size, pack_digest = f.sql("SELECT pack_key, pack_size, pack_digest FROM git_rs.packs").split("|")
    stored = f.s3("GET", pack_key).stdout
    assert len(stored) == int(pack_size) > (8 << 20) and hashlib.sha256(stored).hexdigest() == pack_digest
    old_tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    assert f.git(source, "ls-remote", "--refs", url).stdout == old_tip + b"\trefs/heads/main\n"
    f.stop("closure-bootstrap")

    before = publication()
    f.cli("migrate")
    assert publication() == before, "reapplying migration changed publication"
    _, port = f.start("closure-baseline")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    restored = f.base / "closure-restored.git"
    f.git(source, "clone", "--mirror", url, restored)
    f.git(restored, "fsck", "--strict", "--full")
    assert f.git(restored, "rev-parse", "refs/heads/main").stdout.strip() == old_tip
    assert f.git(restored, "cat-file", "blob", "refs/heads/main:payload").stdout == (source / "payload").read_bytes()
    (source / "file").write_text("first\nsecond\n")
    f.git(source, "commit", "-am", "incremental")
    f.git(source, "push", url, "main")
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    assert f.git(source, "ls-remote", "--refs", url).stdout == tip + b"\trefs/heads/main\n"
    assert f.sql("SELECT count(*) FROM git_rs.packs") == "2"
    assert f.sql("SELECT count(*) FROM git_rs.receive_closed_packs") == "1"
    assert closure() == "4|t", "ordinary push must not create or invalidate the bootstrap proof"
    assert f.sql("SELECT encode(oid,'hex') FROM git_rs.receive_tips") == tip.decode()
    assert f.sql("SELECT count(*) FROM git_rs.full_object_catalog") == "1"
    f.stop("closure-baseline")
    f.results["bootstrap_closure_commit_rollback_confirmation_and_restart"] = True
    f.results["multipart_bootstrap_pack_readback_and_failed_upload_intents"] = True


def staging_failures(f, gateway):
    slug = "team/incomplete"
    f.cli("create", slug, "alice")
    f.cli("grant", slug, "alice", "importer", "writer", "refs/tags/")
    f.cli("access", "subject", "group", "group:stagers", "enabled")
    f.cli("access", "member", "group:stagers", "importer", "add")
    f.cli("access", "grant", slug, "alice", "group:stagers", "writer", "refs/heads/import/")
    repo = "(SELECT id FROM git_rs.repositories WHERE slug='team/incomplete')"
    f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"] = "multipart-bootstrap-v1"
    try:
        _, port = f.start("incomplete", principal="importer")
    finally:
        del f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"]
    blob = b"synthetic tag target"
    tip = hashlib.sha1(b"blob %d\0" % len(blob) + blob).hexdigest().encode()
    zero = b"0" * 40
    name = b"refs/tags/new-\xff"
    command = pkt(zero + b" " + tip + b" " + name + b"\0report-status")
    cmd = command + b"0000"
    pack = pack_objects([(3, blob)])

    def idle():
        wait_for(lambda: f.sql(f"SELECT count(*) FROM git_rs.repository_leases WHERE repo_id={repo}") == "0",
                 "failed staging lease cleanup")

    def unpublished(attempts):
        idle()
        intents = f.sql(f"SELECT state FROM git_rs.staged_objects WHERE repo_id={repo}").splitlines()
        assert intents == ["planned"] * (2 * attempts), (attempts, intents)
        for table in ("packs", "refs", "operations"):
            assert f.sql(f"SELECT count(*) FROM git_rs.{table} WHERE repo_id={repo}") == "0"
        assert f.sql("SELECT count(*) FROM git_rs.receive_closed_packs WHERE pack_key IN "
                     f"(SELECT object_key FROM git_rs.staged_objects WHERE repo_id={repo})") == "0"

    try:
        # Refuse the entire batch before any upload, including a denied second
        # ref or an update claiming an old value on this empty snapshot.
        for batch in (command + pkt(zero + b" " + tip + b" refs/heads/denied"),
                      pkt(tip + b" " + zero + b" " + name + b"\0report-status")):
            _, status = post(port, batch + b"0000" + pack, slug=slug)
            assert b"ok refs/" not in status
            unpublished(0)

        # The first full part has gone to the provider when the client cuts
        # the request short. Wait for the actual abort and owner cleanup.
        partial = pack_objects([(3, random.Random(349).randbytes(9 << 20))])
        gateway.arm("observe-abort")
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=15)) as conn:
            conn.request("POST", f"/{slug}.git/git-receive-pack", cmd + partial[:8 << 20],
                         {"Content-Type": "application/x-git-receive-pack-request",
                          "Content-Length": str(len(cmd) + len(partial))})
            conn.sock.shutdown(socket.SHUT_WR)
            assert gateway.reached.wait(10), "truncated body did not abort its multipart upload"
        gateway.reset()
        unpublished(1)
        # A bad Git trailer, damaged zlib with a recomputed Git trailer, and
        # a well-formed pack which omits the requested object.
        damaged = pack[:-21] + bytes([pack[-21] ^ 1])
        for attempt, data in enumerate((pack[:-1] + bytes([pack[-1] ^ 1]),
                                        damaged + hashlib.sha1(damaged).digest(),
                                        pack_objects([(3, b"different")])), 2):
            status = raw_push(port, tip, [name], pack=data, slug=slug)
            assert b"ng " + name in status and b"ok refs/" not in status
            unpublished(attempt)

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            for attempt, fence in enumerate(("prefix", "lease", "epoch"), 5):
                gateway.arm("pause-first-get")
                writer = pool.submit(raw_push, port, tip, [name], pack=pack, slug=slug)
                try:
                    assert gateway.reached.wait(10), fence
                    if fence == "prefix":
                        f.cli("grant", slug, "alice", "importer", "writer", "refs/heads/")
                    elif fence == "lease":
                        f.sql(f"UPDATE git_rs.repository_leases SET expires_at=clock_timestamp() WHERE repo_id={repo}")
                    else:
                        f.sql(f"UPDATE git_rs.repositories SET storage_epoch=storage_epoch+1 WHERE id={repo}")
                finally:
                    gateway.reset()
                status = writer.result(timeout=15)
                assert b"ng " + name in status and b"ok refs/" not in status, fence
                unpublished(attempt)
                if fence == "prefix":
                    f.cli("grant", slug, "alice", "importer", "writer", "refs/tags/")

        # Five parts evict block zero from the four-page cache. The second
        # read of that block must fail before even the index is uploaded.
        large = random.Random(949).randbytes(33 << 20)
        large_tip = hashlib.sha1(b"blob %d\0" % len(large) + large).hexdigest().encode()
        large_pack = pack_objects([(3, large)])
        gateway.arm("changed-reload")
        report = raw_push(port, large_tip, [name], pack=large_pack, slug=slug)
        assert gateway.reached.is_set() and gateway.pack_gets >= 6 and b"ng " + name in report
        unpublished(8)
        failed_indexes = f.sql(f"SELECT object_key FROM git_rs.staged_objects WHERE repo_id={repo} "
                               "AND object_key LIKE '%.idx'").splitlines()
        assert len(failed_indexes) == 8
        assert all(f.s3("HEAD", key, ok=False).stdout == b"404" for key in failed_indexes)
        gateway.reset()
        # A second ref requires membership; unrelated short, valid grants
        # exceed 16 MiB if fetched in hex. Neither check may load that catalog.
        f.cli("access", "grant", slug, "alice", "group:stagers", "writer", "refs/tags/group/")
        f.sql(f"INSERT INTO git_rs.acl_grants SELECT {repo},'group:stagers','writer',"
              "convert_to('refs/heads/' || repeat(repeat('x',240)||'/',4) || i || '/','UTF8') "
              "FROM generate_series(1,9000) i;")
        # Replace the broad direct grant so the two ref names are independent.
        name = b"refs/tags/direct/new-\xff"
        grouped = b"refs/tags/group/second"
        f.cli("grant", slug, "alice", "importer", "writer", "refs/tags/direct/")
        f.cli("access", "member", "group:stagers", "importer", "remove")
        batch = pkt(zero + b" " + tip + b" " + name + b"\0report-status") + pkt(zero + b" " + tip + b" " + grouped)
        _, denied = post(port, batch + b"0000" + pack, slug=slug)
        assert b"ok refs/" not in denied
        unpublished(8)
        f.cli("access", "member", "group:stagers", "importer", "add")
        # Lose only the second grant between staging and index publication.
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            gateway.arm("pause-first-get")
            writer = pool.submit(raw_push, port, tip, [name, grouped], pack=pack, slug=slug)
            try:
                assert gateway.reached.wait(10)
                f.cli("access", "member", "group:stagers", "importer", "remove")
            finally:
                gateway.reset()
            denied = writer.result(timeout=15)
            assert b"ng " + grouped in denied and b"ok refs/" not in denied
            unpublished(9)
            indexes = f.sql(f"SELECT object_key FROM git_rs.staged_objects WHERE repo_id={repo} "
                            "AND object_key LIKE '%.idx'").splitlines()
            new_index, = set(indexes) - set(failed_indexes)
            assert f.s3("HEAD", new_index, ok=False).stdout == b"404"
        f.cli("access", "member", "group:stagers", "importer", "add")
        before = gateway.pack_gets
        accepted = raw_push(port, large_tip, [name, grouped], pack=large_pack, slug=slug)
        assert all(b"ok " + ref in accepted for ref in (name, grouped))
        idle()
        # Five parts for the pack checksum and five for final readback. Only
        # the two conflicting pages need reloading for each decode pass
        # (framing and object ID). The blob is a complete graph leaf and
        # index CRC must not add another pass.
        downloads = gateway.pack_gets - before
        assert downloads <= 5 + 5 + 2 * 2, downloads
        f.results["five_part_pack_gets"] = downloads
        oracle = f.base / "five-part.git"
        f.git(f.base, "init", "--bare", oracle)
        path = f.base / "five-part.pack"
        path.write_bytes(large_pack)
        f.git(oracle, "index-pack", "--strict", path)
        idx = f.sql(f"SELECT idx_key FROM git_rs.packs WHERE repo_id={repo}")
        assert f.s3("GET", idx).stdout == path.with_suffix(".idx").read_bytes()
        rows = f.sql(f"SELECT encode(name,'hex'),encode(oid,'hex') FROM git_rs.refs WHERE repo_id={repo}")
        assert set(rows.splitlines()) == {ref.hex() + "|" + large_tip.decode() for ref in (name, grouped)}
        assert f.sql(f"SELECT count(*) FROM git_rs.operations WHERE repo_id={repo}") == "1"
        changes = f.sql(f"SELECT ordinal,encode(name,'hex'),old_oid IS NULL,encode(new_oid,'hex') "
                        f"FROM git_rs.ref_updates JOIN git_rs.operations ON operation_id=id WHERE repo_id={repo} "
                        "ORDER BY ordinal")
        assert changes.splitlines() == [f"{n}|{ref.hex()}|t|{large_tip.decode()}"
                                        for n, ref in enumerate((name, grouped), 1)]
        f.results["staging_failure_isolation"] = "passed"
    finally:
        gateway.reset()
        f.stop("incomplete")


def streaming_bootstrap(f, gateway):
    """Stop the client mid-body: a private part must already be in flight."""
    slug = "team/streaming"
    f.cli("create", slug, "alice")
    source = f.base / "stream-source"
    f.git(f.base, "init", "-b", "main", source)
    (source / "large").write_bytes(random.Random(217).randbytes(10 << 20))
    for i in range(8):
        (source / "delta").write_bytes(b"a long common line\n" * 4000 + str(i).encode())
        f.git(source, "add", ".")
        f.git(source, "commit", "-m", str(i))
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    pack = f.git(source, "pack-objects", "--all", "--stdout", "--delta-base-offset").stdout
    cmd = pkt(b"0" * 40 + b" " + tip + b" refs/heads/main\0report-status") + b"0000"
    repo = "(SELECT id FROM git_rs.repositories WHERE slug='team/streaming')"
    f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"] = "multipart-bootstrap-v1"
    try:
        _, port = f.start("staging")
    finally:
        del f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"]
    try:
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=30)) as conn:
            conn.putrequest("POST", f"/{slug}.git/git-receive-pack")
            conn.putheader("Content-Type", "application/x-git-receive-pack-request")
            conn.putheader("Content-Length", str(len(cmd) + len(pack)))
            conn.endheaders()
            gateway.arm("pause-first-put")
            try:
                conn.send(cmd + pack[:8 << 20])
                assert gateway.reached.wait(5), "no S3 part until the entire body was buffered"
                url = f"http://127.0.0.1:{port}/{slug}.git"
                assert f.git(source, "ls-remote", url, ok=False).returncode, "bootstrap admitted a second owner"
                assert f.sql(f"SELECT count(*) FROM git_rs.staged_objects WHERE repo_id={repo} AND state='planned'") == "2"
                for table in ("packs", "refs", "operations"):
                    assert f.sql(f"SELECT count(*) FROM git_rs.{table} WHERE repo_id={repo}") == "0"
                assert f.sql("SELECT count(*) FROM git_rs.receive_closed_packs WHERE pack_key IN "
                             f"(SELECT object_key FROM git_rs.staged_objects WHERE repo_id={repo})") == "0"
            finally:
                gateway.reset()
            conn.send(pack[8 << 20:])
            response = conn.getresponse()
            assert response.status == 200 and b"ok refs/heads/main" in response.read()
        keys = f.sql(f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id={repo}").split("|")
        assert f.s3("GET", keys[0]).stdout == pack
        path = f.base / "stream.pack"
        path.write_bytes(pack)
        f.git(source, "index-pack", "--strict", path)
        assert f.s3("GET", keys[1]).stdout == path.with_suffix(".idx").read_bytes()
        restored = f.base / "stream-clone.git"
        f.git(source, "clone", "--mirror", f"http://127.0.0.1:{port}/{slug}.git", restored)
        f.git(restored, "fsck", "--strict", "--full")
        assert f.git(restored, "rev-parse", "HEAD").stdout.strip() == tip
        bundle = f.server / "stream.bundle"
        f.cli("backup", slug, "alice", "--output", bundle)
        recovered = f.base / "stream-recovered.git"
        f.git(f.base, "init", "--bare", recovered)
        f.git(recovered, "bundle", "verify", bundle)
        f.git(recovered, "fetch", bundle, "refs/heads/main:refs/heads/main")
        f.git(recovered, "fsck", "--strict", "--full")
        assert f.git(recovered, "rev-parse", "refs/heads/main").stdout.strip() == tip
        expected = set(f.git(source, "rev-list", "--objects", "--no-object-names", "--all").stdout.splitlines())
        for checkout in (restored, recovered):
            actual = f.git(checkout, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)").stdout
            assert set(actual.splitlines()) == expected
        f.results["staged_bundle_restored_objects"] = len(expected)
        f.results["staged_before_http_eof"] = len(pack)
    finally:
        f.stop("staging")


def repeated_blob_target(f, gateway):
    """Reusing a blob target must not add a whole-pack history scan."""
    slug = "team/blob-target"
    f.cli("create", slug, "alice")
    source = f.base / "blob-target"
    f.git(f.base, "init", "-b", "main", source)
    (source / "noise").write_bytes(random.Random(451).randbytes(9 << 20))
    (source / "target").write_text("tag target\n")
    f.git(source, "add", ".")
    f.git(source, "update-index", "--add", "--cacheinfo", "160000," + "1" * 40 + ",links/vendor")
    f.git(source, "commit", "-qm", "Initial")
    _, port = f.start("blob-writer")
    f.git(source, "push", f"http://127.0.0.1:{port}/{slug}.git", "main")
    for path, kind in (("target", "blob"), ("links", "gitlink_tree")):
        oid = f.git(source, "rev-parse", "HEAD:" + path).stdout.strip()
        reads = []
        for suffix in ("first", "second"):
            name = f"refs/tags/{path}-{suffix}".encode()
            gateway.arm("observe")
            try:
                assert b"ok " + name in raw_push(port, oid, [name], slug=slug)
                reads.append(gateway.pack_gets)
            finally:
                gateway.reset()
        assert 0 < reads[0] == reads[1], (kind, reads)
        f.results[f"uncached_{kind}_target_reads"] = reads
    f.stop("blob-writer")


def concurrent_push(f, port, peer, slug, body, name, oid, pack=None):
    """Wait for the first snapshot to finish, then commit a tag from a second process."""
    def snapshots():
        status, metrics = f.health("incremental-cold", "/metrics")
        assert status == 200
        return metric_value(metrics, 'git_rs_phase_duration_seconds_count{phase="snapshot"}')

    before = snapshots()
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=60)) as conn:
        conn.putrequest("POST", f"/{slug}.git/git-receive-pack")
        conn.putheader("Content-Type", "application/x-git-receive-pack-request")
        conn.putheader("Content-Length", str(len(body)))
        conn.endheaders()
        conn.send(body[:-1])
        wait_for(lambda: snapshots() > before, "first receive snapshot")
        assert b"ok " + name in raw_push(peer, oid, [name], pack=pack, slug=slug)
        conn.send(body[-1:])
        response = conn.getresponse()
        result = response.read()
        assert response.status == 200, result
        return result


def overlapping_receive(f, source, port, peer, slug, repo):
    """Keep the original main proof while another writer appends a different pack."""
    parent = f.git(source, "rev-parse", "main").stdout.strip()
    tip = f.git(source, "commit-tree", "main^{tree}", "-p", "main", "-m", "Concurrent update").stdout.strip()
    f.git(source, "update-ref", "refs/heads/main", tip.decode(), parent.decode())
    commit = f.git(source, "cat-file", "commit", "main").stdout
    # A historical tag without a tagger emits a warning. Only the tag is
    # ineligible for a proof, even though it points to the new commit.
    tag = b"object " + tip + b"\ntype commit\ntag old\n\n"
    tag_id = hashlib.sha1(b"tag %d\0" % len(tag) + tag).hexdigest().encode()
    body = (pkt(parent + b" " + tip + b" refs/heads/main\0report-status side-band-64k atomic")
            + pkt(b"0" * 40 + b" " + tag_id + b" refs/tags/old") + b"0000" + pack_objects([(1, commit), (4, tag)]))
    payload = b"independent tag"
    blob = hashlib.sha1(b"blob %d\0" % len(payload) + payload).hexdigest().encode()
    result = concurrent_push(f, port, peer, slug, body, b"refs/tags/parallel", blob, pack_objects([(3, payload)]))
    assert b"ok refs/heads/main" in result and b"ok refs/tags/old" in result, result
    for oid, count in ((tip, "1"), (blob, "1"), (tag_id, "0")):
        assert f.sql(f"SELECT count(*) FROM git_rs.receive_tips WHERE repo_id={repo} "
                     f"AND oid=decode('{oid.decode()}','hex')") == count


def incremental_history(f):
    """Cross the baseline graph bound through ordinary, independently checked pushes."""
    slug = "team/incremental"
    f.cli("create", slug, "alice")
    source = f.base / "incremental-source"
    f.git(f.base, "init", "-b", "main", source)
    stream = bytearray()
    for i in range(34_000):
        blob = f"synthetic {i:06d}\n".encode()
        stream.extend(b"commit refs/heads/main\n"
                      b"committer Fixture <fixture@example.invalid> 1577836800 +0000\n"
                      b"data 7\nfixture\nM 100644 inline file\n")
        stream.extend(f"data {len(blob)}\n".encode() + blob + b"\n\n")
    command(["git", "-C", source, "fast-import", "--quiet"], env=f.env, data=bytes(stream))
    repo = "(SELECT id FROM git_rs.repositories WHERE slug='team/incremental')"
    assert len(f.git(source, "rev-list", "--objects", "HEAD").stdout.splitlines()) == 102_000
    _, port = f.start("incremental-writer")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    for delta in (23_000, 12_000, 1):
        f.git(source, "push", url, f"HEAD~{delta}:refs/heads/main")
    assert f.sql(f"SELECT count(*) FROM git_rs.full_object_catalog WHERE repo_id={repo}") == "3"
    assert f.sql(f"SELECT count(*) FROM git_rs.receive_tips WHERE repo_id={repo}") == "3"
    assert f.sql(f"SELECT count(*) FROM git_rs.receive_closed_catalog WHERE repo_id={repo}") == "0"
    f.stop("incremental-writer")
    _, port = f.start("incremental-cold")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    # One new commit still crosses 100,000 objects without a valid proof.
    # Invalidate the whole set, check atomic failure, then restore exact bytes.
    before = f.git(source, "ls-remote", "--refs", url).stdout
    saved = f.sql(f"SELECT encode(manifest,'hex') FROM git_rs.receive_tip_catalog WHERE repo_id={repo}")
    f.sql(f"UPDATE git_rs.receive_tip_catalog SET manifest=decode(repeat('00',32),'hex') WHERE repo_id={repo}")
    failed = f.git(source, "push", url, "main", ok=False)
    assert failed.returncode and f.git(source, "ls-remote", "--refs", url).stdout == before
    assert f.sql(f"SELECT count(*) FROM git_rs.operations WHERE repo_id={repo}") == "3"
    f.sql(f"UPDATE git_rs.receive_tip_catalog SET manifest=decode('{saved}','hex') WHERE repo_id={repo}")
    # Fill the entire historical window with unrelated targets. They must
    # neither displace the active branch nor hide the stale-proof failure.
    labels = bytearray(b"commit refs/heads/labels\ncommitter Fixture <fixture@example.invalid> 1577836800 +0000\n"
                       b"data 6\nlabels\n")
    for i in range(4096):
        labels.extend(f"M 100644 inline v{i:04d}\ndata 8\ntag {i:04d}\n".encode())
    command(["git", "-C", source, "fast-import", "--quiet"], env=f.env, data=bytes(labels) + b"\n")
    tags = bytearray()
    for row in f.git(source, "ls-tree", "labels").stdout.splitlines():
        _, _, oid, tag = row.split()
        tags.extend(b"create refs/tags/" + tag + b" " + oid + b"\n")
    command(["git", "-C", source, "update-ref", "--stdin"], env=f.env, data=bytes(tags))
    f.git(source, "push", "--quiet", "--atomic", url, "refs/tags/*:refs/tags/*")
    assert f.sql(f"SELECT count(*) FROM git_rs.refs WHERE repo_id={repo}") == "4097"
    assert f.sql(f"SELECT count(*) FROM git_rs.receive_tips WHERE repo_id={repo}") == "4097"
    # A lightweight tag refreshes the only proof for the old main. Even
    # with an unchanged catalog, the first writer needs its original row.
    _, peer = f.start("incremental-peer")
    parent = f.git(source, "rev-parse", "main^").stdout.strip()
    tip = f.git(source, "rev-parse", "main").stdout.strip()
    pack = command(["git", "-C", source, "pack-objects", "--revs", "--stdout"],
                   env=f.env, data=tip + b"\n^" + parent + b"\n").stdout
    body = pkt(parent + b" " + tip + b" refs/heads/main\0report-status side-band-64k") + b"0000" + pack
    result = concurrent_push(f, port, peer, slug, body, b"refs/tags/alias", parent)
    assert b"ok refs/heads/main" in result, result
    assert f.sql(f"SELECT count(*) FROM git_rs.packs WHERE repo_id={repo}") == "5"
    assert f.git(source, "ls-remote", url, "refs/tags/alias").stdout == parent + b"\trefs/tags/alias\n"
    overlapping_receive(f, source, port, peer, slug, repo)
    f.stop("incremental-peer")
    f.git(source, "commit", "--allow-empty", "-qm", "After the mixed push")
    f.git(source, "push", url, "main")
    f.stop("incremental-cold")
    _, port = f.start("incremental-reader")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    restored = f.base / "incremental-restored.git"
    f.git(source, "clone", "--mirror", url, restored)
    f.git(restored, "fsck", "--strict", "--full")
    assert f.git(restored, "rev-parse", "HEAD").stdout == f.git(source, "rev-parse", "HEAD").stdout
    f.stop("incremental-reader")
    f.results["ordinary_receive_over_baseline"] = True


def proven_blob_boundary(f):
    """A verified tag target should not consume another graph slot on a fast-forward."""
    slug = "team/proven-blob"
    f.cli("create", slug, "alice")
    source = f.base / "blob-boundary"
    f.git(f.base, "init", "-b", "main", source)
    header = (b"commit refs/heads/main\ncommitter Fixture <fixture@example.invalid> 1577836800 +0000\n"
              b"data 6\nleaves\n")
    # 99,499 blobs + 498 subtrees + root and commit. Two new files
    # raise the next walk to 100,001 objects, excluding the proven parent.
    stream = bytearray(header)
    for i in range(99_499):
        stream.extend(f"M 100644 inline d{i // 200:03d}/f{i:05d}\ndata 5\n{i:05d}\n".encode())
    stream.extend(b"\n" + header + b"M 100644 inline a\ndata 1\na\nM 100644 inline b\ndata 1\nb\n\n")
    command(["git", "-C", source, "fast-import", "--quiet"], env=f.env, data=bytes(stream))
    assert f.git(source, "rev-list", "--objects", "HEAD^").stdout.count(b"\n") == 99_999
    _, port = f.start("blob-boundary")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    f.git(source, "-c", "pack.window=0", "push", url, "HEAD^:refs/heads/main")
    before = f.git(source, "ls-remote", "--refs", url).stdout
    assert f.git(source, "push", url, "main", ok=False).returncode
    assert f.git(source, "ls-remote", "--refs", url).stdout == before
    f.git(source, "tag", "held", "HEAD^:d000/f00000")
    f.git(source, "push", url, "refs/tags/held")
    f.git(source, "push", url, "main")
    tip = f.git(source, "rev-parse", "main").stdout.strip()
    assert f.git(source, "ls-remote", "--heads", url, "main").stdout == tip + b"\trefs/heads/main\n"
    f.stop("blob-boundary")
    f.results["proven_blob_at_graph_limit"] = True


def compact_truncated(f, slug, label, layout, *, duplicate=None):
    """Eight independent pushes must compact without touching the rewritten pack."""
    repo, generation = f.sql(f"SELECT id,generation FROM git_rs.repositories WHERE slug='{slug}'").split("|")
    cold = ("SELECT p.pack_key,p.idx_key,p.pack_digest,p.idx_digest FROM git_rs.packs p "
            f"JOIN git_rs.{layout} l USING(repo_id,pack_key,native_hash) "
            f"WHERE p.repo_id='{repo}' AND p.generation={generation}")
    original = f.sql(cold)
    assert original and len(original.splitlines()) == 1, original
    for table in ("receive_closed_catalog", "receive_tips"):
        assert f.sql(f"SELECT count(*) FROM git_rs.{table} WHERE repo_id='{repo}'") == "0"
    count = f"SELECT count(*) FROM git_rs.packs WHERE repo_id='{repo}'"
    assert f.sql(count) == "1"
    hot = f.base / (label + "-hot")
    f.git(f.base, "init", "-b", "hot", hot)
    _, port = f.start(label + "-writer")
    url = f"http://127.0.0.1:{port}/{slug}.git"
    if duplicate is not None:
        oid, data = duplicate
        (hot / "copy").write_bytes(data)
        f.git(hot, "add", "copy")
    for i in range(8):
        if duplicate is None:
            (hot / "hot").write_text(f"small independent change {i}\n")
        else:
            # Keep all eight inputs comparable in size despite the duplicate.
            (hot / "hot").write_bytes(random.Random(i).randbytes(len(data)))
        f.git(hot, "add", "hot")
        f.git(hot, "commit", "-qm", f"hot {i}")
        f.git(hot, "push", url, "hot")
        if i == 0 and duplicate is not None:
            idx = f.sql(f"SELECT idx_key FROM git_rs.packs WHERE repo_id='{repo}' AND generation>{generation}")
            entries = command(["git", "show-index"], env=f.env, data=f.s3("GET", idx).stdout).stdout
            assert oid in {row.split()[1] for row in entries.splitlines()}
    advertised = f.git(hot, "ls-remote", "--refs", url).stdout
    f.stop(label + "-writer")
    assert f.sql(count) == "9"
    # Dispatch the current generation, not an earlier trigger or a GC job.
    job = f.sql(f"UPDATE git_rs.maintenance_jobs SET priority=100 WHERE repo_id='{repo}' "
                "AND kind='compact' AND state='queued' AND payload=convert_to("
                f"(SELECT generation::text FROM git_rs.repositories WHERE id='{repo}'),'UTF8') RETURNING id")
    assert job and len(job.splitlines()) == 1, job
    f.cli("maintenance", "--scratch", f.server / (label + "-worker"), "--health", "127.0.0.1:0",
          "--once", "--wait", "30", env=dict(f.env, GIT_RS_POD_UID="fixture-" + uuid.uuid4().hex))
    assert f.sql(f"SELECT state FROM git_rs.maintenance_jobs WHERE id='{job}'") == "succeeded"
    assert f.sql(count) == "2" and f.sql(cold) == original
    assert f.sql(f"SELECT count(*) FROM git_rs.retired_objects WHERE repo_id='{repo}' AND reason='compaction'") == "16"
    _, port = f.start(label + "-cold")
    mirror = f.base / (label + "-cold.git")
    f.git(f.base, "clone", "--mirror", f"http://127.0.0.1:{port}/{slug}.git", mirror)
    f.stop(label + "-cold")
    f.git(mirror, "fsck", "--strict", "--full")
    assert f.git(mirror, "for-each-ref", "--format=%(objectname)%09%(refname)").stdout == advertised
    assert f.git(mirror, "rev-parse", "hot").stdout == f.git(hot, "rev-parse", "hot").stdout
    return mirror


def delta_truncate(f, commit_gateway):
    slug = "team/delta-truncate"
    f.cli("create", slug, "alice")
    source = f.base / "delta-source"
    f.git(f.base, "init", "-b", "main", source)
    f.git(source, "commit", "--allow-empty", "-qm", "discarded")
    payload = random.Random(971).randbytes(8192)
    for i in range(2):
        (source / "file").write_bytes(payload + bytes([i]))
        f.git(source, "add", "file")
        f.git(source, "commit", "-qm", f"version {i}")
    f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"] = "multipart-bootstrap-v1"
    try:
        _, port = f.start("delta-bootstrap")
    finally:
        del f.env["GIT_RS_RECEIVE_RESOURCE_PROFILE"]
    f.git(source, "-c", "pack.threads=1", "push", f"http://127.0.0.1:{port}/{slug}.git", "main")
    f.stop("delta-bootstrap")
    repo = f.sql(f"SELECT id FROM git_rs.repositories WHERE slug='{slug}'")
    packs = f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id='{repo}'"
    original = f.sql(packs)
    truncate = ("truncate", slug, "alice", "--keep", "2", "--backup")
    marker = b"INSERT INTO self_contained_delta_packs"
    commit_gateway.arm("before", operation=marker)
    assert f.cli(*truncate, f.server / "delta-rejected.bundle", ok=False).returncode
    assert commit_gateway.dropped.wait(2) and f.sql(packs) == original
    assert f.sql(f"SELECT count(*) FROM git_rs.receive_closed_catalog WHERE repo_id='{repo}'") == "1"
    commit_gateway.arm("after", operation=marker)
    backup = f.server / "delta-original.bundle"
    f.cli(*truncate, backup)
    assert commit_gateway.dropped.wait(2)
    restored = f.base / "delta-restored.git"
    f.git(f.base, "clone", "--mirror", backup, restored)
    f.git(restored, "fsck", "--strict", "--full")
    assert f.git(restored, "rev-parse", "main").stdout == f.git(source, "rev-parse", "main").stdout
    assert f.sql(f"SELECT count(*) FROM git_rs.full_object_catalog WHERE repo_id='{repo}'") == "0"
    pack, idx = f.sql(packs).split("|")
    (source / "rewrite.pack").write_bytes(f.s3("GET", pack).stdout)
    (source / "rewrite.idx").write_bytes(f.s3("GET", idx).stdout)
    entries = f.git(f.base, "verify-pack", "-v", source / "rewrite.idx").stdout.splitlines()
    deltas = [row.split()[0] for row in entries if len(row.split()) == 7 and row.split()[1] == b"blob"]
    assert deltas, entries
    assert f.sql("BEGIN; UPDATE git_rs.self_contained_delta_packs SET entry_digest=decode(repeat('00',32),'hex') "
                 f"WHERE pack_key='{pack}'; SELECT count(*) FROM git_rs.self_contained_delta_catalog "
                 f"WHERE repo_id='{repo}'; ROLLBACK;") == "0"
    data = f.git(source, "cat-file", "blob", deltas[0].decode()).stdout
    mirror = compact_truncated(f, slug, "delta-trim", "self_contained_delta_catalog", duplicate=(deltas[0], data))
    for rev in ("main", "main^"):
        assert f.git(mirror, "rev-parse", rev + "^{tree}").stdout == f.git(source, "rev-parse", rev + "^{tree}").stdout
    f.results["self_contained_delta_truncate_partial_swap"] = True


def large_incremental_export(f):
    """Full fetch and backup must still work beyond a million distinct objects."""
    slug = "team/incremental-export"
    f.cli("create", slug, "alice")
    source = f.base / "export-source"
    f.git(f.base, "init", "-b", "main", source)
    # The disposable root and its empty tree replace two blobs in the first
    # batch. Truncating this parent still leaves over one million objects.
    stream = bytearray(b"commit refs/heads/main\ncommitter Fixture <fixture@example.invalid> 1577836800 +0000\n"
                       b"data 4\nroot\n\n")
    # Each ordinary batch has 49,749 blobs in 249 subtrees plus a root tree
    # and commit. The last, tiny fast-forward crosses the old reader limit.
    for batch in range(21):
        stream.extend(b"commit refs/heads/main\ncommitter Fixture <fixture@example.invalid> 1577836800 +0000\n"
                      b"data 6\nexport\ndeleteall\n")
        blobs = 49_747 if batch == 0 else 49_749 if batch < 20 else 1
        for i in range(blobs):
            prefix = f"d{i // 200:03d}/" if batch < 20 else ""
            stream.extend(f"M 100644 inline {prefix}file-{i:05d}\ndata 9\n{batch:02d}-{i:06d}\n".encode())
        stream.extend(b"\n")
    command(["git", "-C", source, "fast-import", "--quiet"], env=f.env, data=bytes(stream))
    del stream
    count = f.git(source, "rev-list", "--objects", "--no-object-names", "HEAD").stdout.count(b"\n")
    assert count == 1_000_003
    _, port = f.start("export-publisher")
    for depth in reversed(range(21)):
        f.git(source, "-c", "pack.window=0", "push", f"http://127.0.0.1:{port}/{slug}.git",
              f"HEAD~{depth}:refs/heads/main")
    f.stop("export-publisher")
    _, port = f.start("export-reader")
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    mirror = f.base / "export-mirror.git"
    f.git(source, "clone", "--mirror", f"http://127.0.0.1:{port}/{slug}.git", mirror)
    f.git(mirror, "fsck", "--strict", "--full")
    assert f.git(mirror, "rev-parse", "HEAD").stdout.strip() == tip
    f.stop("export-reader")
    bundle = f.server / "incremental.bundle"
    f.cli("backup", slug, "alice", "--output", bundle)
    recovered = f.base / "export-recovered.git"
    f.git(f.base, "init", "--bare", recovered)
    f.git(recovered, "bundle", "verify", bundle)
    f.git(recovered, "fetch", bundle, "refs/heads/main:refs/heads/main")
    f.git(recovered, "fsck", "--strict", "--full")
    assert f.git(recovered, "rev-parse", "refs/heads/main").stdout.strip() == tip
    f.results["incremental_export_objects"] = count
    original = f.server / "large-original.bundle"
    f.cli("truncate", slug, "alice", "--keep", "21", "--backup", original)
    f.git(source, "bundle", "verify", original)
    assert tip + b" refs/heads/main" in f.git(source, "bundle", "list-heads", original).stdout.splitlines()
    trimmed = compact_truncated(f, slug, "large-trim", "full_object_catalog")
    assert f.git(trimmed, "rev-parse", "main").stdout.strip() != tip
    assert f.git(trimmed, "rev-parse", "main^{tree}").stdout == f.git(source, "rev-parse", "main^{tree}").stdout
    remaining = f.git(trimmed, "rev-list", "--objects", "--no-object-names", "main").stdout.count(b"\n")
    assert remaining == count - 2 > 1_000_000
    f.results["large_truncate_partial_swap_objects"] = remaining


def large_bootstrap(f, helper):
    """Real upload of a native repack above the baseline object-count limit."""
    f.cli("create", "team/bootstrap", "alice")
    server = f.server / "bootstrap"
    server.mkdir()
    log_path = f.base / "receive-bootstrap.log"
    log = log_path.open("xb")
    f.logs.append(log)
    env = {key: value for key, value in f.env.items() if not key.startswith("GIT_RS_CACHE_")}
    env.update(GIT_RS_RECEIVE_FIXTURE=str(server),
               GIT_RS_RECEIVE_RESOURCE_PROFILE="large-bootstrap-v1")
    program = "/usr/local/bin/tests/receive-fixture" if f.runtime else helper
    child = f.spawn(["--ignored", "--exact", "receive_fixture_process", "--nocapture"],
                    env=env, log=log, fixture_program=program)
    def ready():
        assert child.poll() is None, log_path.read_text()
        return re.search(r"development HTTP 127.0.0.1:(\d+)", log_path.read_text())
    wait_for(ready, "large bootstrap receive fixture")
    port = int(ready().group(1))
    url = f"http://127.0.0.1:{port}/team/bootstrap.git"
    repo = "(SELECT id FROM git_rs.repositories WHERE slug='team/bootstrap')"
    blob = b"synthetic blob for pack-only bootstrap tests\n"
    blob_id = hashlib.sha1(b"blob " + str(len(blob)).encode() + b"\0" + blob).hexdigest().encode()
    first = pkt(b"0" * 40 + b" " + blob_id + b" refs/tags/good\0report-status")
    second = pkt(b"0" * 40 + b" " + b"1" * 40 + b" refs/tags/absent")
    one_blob = pack_objects([(3, blob)])
    for request in [first + b"0000" + pack_objects([(3, blob), (3, blob)]),
                    first + second + b"0000" + one_blob,
                    first + b"0000" + one_blob + b"trailer"]:
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=20)) as conn:
            conn.request("POST", "/team/bootstrap.git/git-receive-pack", request,
                         {"Content-Type": "application/x-git-receive-pack-request"})
            response = conn.getresponse()
            assert response.status == 200 and b"ng refs/tags/good" in response.read()
        assert f.sql(f"SELECT count(*) FROM git_rs.refs WHERE repo_id={repo}") == "0"
        assert f.sql(f"SELECT count(*) FROM git_rs.staged_objects WHERE repo_id={repo}") == "0"
    source = f.base / "bootstrap-source"
    f.git(f.base, "init", "-b", "main", source)
    # Distinct commits, trees, and similar but unique blobs make ordinary Git
    # deltas useful; the uploaded pack is required to actually contain deltas.
    count = 34_000
    stream = bytearray()
    stable = b"large bootstrap fixture\n" * 12
    for i in range(count):
        blob = f"synthetic {i:06d}\n".encode() + stable
        stream.extend(b"commit refs/heads/main\n"
                      b"committer Fixture <fixture@example.invalid> 1577836800 +0000\n"
                      b"data 7\nfixture\nM 100644 inline file\n")
        stream.extend(f"data {len(blob)}\n".encode() + blob + b"\n\n")
    command(["git", "-C", source, "fast-import", "--quiet"], env=f.env, data=bytes(stream))
    f.git(source, "-c", "pack.threads=1", "repack", "-adf")
    tip = f.git(source, "rev-parse", "HEAD").stdout.strip()
    expected = sorted(line.split()[0] for line in f.git(source, "rev-list", "--objects", "HEAD").stdout.splitlines())
    assert len(expected) == 3 * count and len(expected) > 100_000
    f.git(source, "-c", "http.postBuffer=65536", "push", url, "HEAD:refs/heads/main")
    refs = f.git(source, "ls-remote", "--refs", url).stdout.splitlines()
    assert refs == [tip + b"\trefs/heads/main"], refs
    assert f.sql(f"SELECT count(*) FROM git_rs.operations WHERE repo_id={repo}") == "1"
    pack_key, idx_key = f.sql(f"SELECT pack_key,idx_key FROM git_rs.packs WHERE repo_id={repo}").split("|")
    received_pack = f.base / "bootstrap-received.pack"
    received_idx = f.base / "bootstrap-received.idx"
    received_pack.write_bytes(f.s3("GET", pack_key).stdout)
    received_idx.write_bytes(f.s3("GET", idx_key).stdout)
    canonical_idx = f.base / "bootstrap-native.idx"
    f.git(source, "index-pack", "--strict", "-o", canonical_idx, received_pack)
    assert canonical_idx.read_bytes() == received_idx.read_bytes()
    rows = f.git(source, "verify-pack", "-v", received_idx).stdout.splitlines()
    entries = [line.split() for line in rows if re.match(rb"^[0-9a-f]{40} ", line)]
    assert any(len(entry) == 7 for entry in entries), "native client sent no delta entries"
    assert sorted(entry[0] for entry in entries) == expected
    health_port = int(re.search(r"health 127.0.0.1:(\d+)", log_path.read_text()).group(1))
    with closing(http.client.HTTPConnection("127.0.0.1", health_port, timeout=5)) as conn:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        assert response.status == 200
        telemetry = response.read().decode().splitlines()
    assert 'git_rs_receive_bootstrap_stage_total{stage="publish",outcome="completed"} 1' in telemetry
    assert 'git_rs_receive_bootstrap_stage_total{stage="inventory",outcome="failed"} 2' in telemetry
    assert 'git_rs_receive_bootstrap_stage_total{stage="graph",outcome="failed"} 1' in telemetry
    f.results["native_large_bootstrap_exact_inventory"] = len(entries)


def run(args):
    require_assertions()
    assert args.provision and args.fixture_dir
    assert args.receive_fixture_binary or args.runtime_fixture_image, "a prebuilt receive fixture is required"
    base = args.fixture_dir
    assert base.parent.is_dir()
    base.mkdir(mode=0o700)
    def interrupted(signum, _):
        raise InterruptedError(f"receive fixture interrupted by {signum}")
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    f = Fixture(base, args.binary.resolve(), runtime_image=args.runtime_image,
                runtime_fixture_image=args.runtime_fixture_image, revision=args.revision)
    f.blame_core_resources = True  # reuse existing bounded disposable PG/S3 contract
    try:
        f.setup(True)
        from failures import CommitGateway, FaultGateway, OwnedGateway, close_gateways
        class CacheUnavailable(socketserver.BaseRequestHandler):
            def handle(self):
                self.server.connections += 1
                self.request.shutdown(socket.SHUT_RDWR)
        class CacheOutage(OwnedGateway, socketserver.TCPServer):
            connections = 0
        direct = f.env
        gateway = commit_gateway = cache_outage = None
        try:
            gateway = FaultGateway(direct["GIT_RS_S3_ENDPOINT"])
            commit_gateway = CommitGateway(int(direct["PGPORT"]))
            cache_outage = CacheOutage(("127.0.0.1", 0), CacheUnavailable)
            f.env = dict(direct, GIT_RS_S3_ENDPOINT=gateway.endpoint, PGPORT=str(commit_gateway.server_address[1]))
            bootstrap_publication(f, commit_gateway, gateway)
            streaming_bootstrap(f, gateway)
            staging_failures(f, gateway)
            regular = f.env.copy()
            f.env.update(GIT_RS_CACHE_NAMESPACE=str(uuid.uuid4()), GIT_RS_CACHE_OWNER=str(uuid.uuid4()),
                         GIT_RS_CACHE_PGPORT=str(cache_outage.server_address[1]))
            helper = str(args.receive_fixture_binary.resolve()) if args.receive_fixture_binary else None
            exercise(f, helper, gateway, commit_gateway, cache_outage)
            f.env = regular
            f.env["GIT_RS_CACHE_BYTES"] = "0"
            repeated_blob_target(f, gateway)
            f.env["GIT_RS_CACHE_BYTES"] = str(64 << 20)
            incremental_history(f)
            delta_truncate(f, commit_gateway)
        finally:
            f.env = direct
            close_gateways(cache_outage, commit_gateway, gateway)
        # Large transfers need no fault injection. A million-entry Git index
        # exceeds the fault gateway's deliberately bounded 16 MiB response.
        if os.environ.get("GIT_RS_TEST_LARGE_RECEIVE") == "1":
            f.env["GIT_RS_CACHE_BYTES"] = str(64 << 20)
            large_bootstrap(f, helper)
            proven_blob_boundary(f)
            f.env["GIT_RS_CACHE_BYTES"] = str(256 << 20)
            large_incremental_export(f)
        f.results["status"] = "passed"
    except Exception as error:
        f.results["error"] = repr(error)
        raise
    finally:
        try:
            f.close()
        finally:
            (base / "report.json").write_text(json.dumps(f.results, indent=2) + "\n")
    print(json.dumps(f.results, indent=2))
