#!/usr/bin/env python3
"""Exercise the installed Git command against an independent synthetic response."""
import gzip
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from threading import Thread


def exercise(binary, directory):
    if not __debug__:
        raise RuntimeError("rblame fixture requires Python assertions; disable -O/PYTHONOPTIMIZE")
    env = dict(PATH=os.environ["PATH"], HOME=str(directory),
               GIT_CONFIG_NOSYSTEM="1", GIT_TERMINAL_PROMPT="0", LC_ALL="C")
    helpers = directory / ".git" / "test-helpers"
    dispatch = dict(env, GIT_EXEC_PATH=str(helpers), PATH=str(helpers))

    def git(*args, fail=False):
        environment = dispatch if args[0] == "rblame" else env
        result = subprocess.run(["git", *args], cwd=directory, env=environment, capture_output=True, timeout=15)
        assert bool(result.returncode) == fail, result.stderr
        if fail:
            assert not result.stdout
        return result.stdout

    git("init", "-q", "-b", "main")
    # Git prepends its exec-path to PATH. Keep real `git rblame` dispatch but
    # give both lookups exactly one candidate, even if another copy is installed.
    helpers.mkdir()
    (helpers / "git").symlink_to(Path(shutil.which("git")).resolve(strict=True))
    (helpers / "git-rblame").symlink_to(binary)
    path = "name + space"
    blob = b"alpha\n\tbeta\ngamma"
    (directory / path).write_bytes(blob)
    git("add", path)
    git("-c", "user.name=Tester", "-c", "user.email=test@example.invalid", "commit", "-qm", "sample")
    commit = git("rev-parse", "HEAD").strip()
    flags = ("--root", "--line-porcelain")
    expected = git("blame", *flags, "HEAD", "--", path)
    group = expected.split(b"\n\t", 1)[0] + b"\n"
    digest = hashlib.sha256(commit + path.encode() + b"\0" + blob + b"\n").digest()
    wire = gzip.compress(group + b"end\n" + digest)
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            requests.append((self.path, self.headers.get("X-Git-Rs-Lines")))
            self.send_response(200)
            self.send_header("Content-Type", "application/vnd.git-rs.blame-groups-v1+gzip")
            self.end_headers()
            self.wfile.write(wire)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            git("config", "rblame.url", f"http://127.0.0.1:{server.server_port}/team/project.git")
            git("config", "rblame.anonymous", "true")
            assert git("rblame", "--require-server", *flags, "--", path) == expected
            args = (*flags, "-L", "2,2", "HEAD", "--", path)
            key = "rblame.maxOutputBytes"
            for value in ("", "268435455", "2147483649", "+268435456", "268435456 ", "2g"):
                git("config", key, value)
                git("rblame", "--require-server", *args, fail=True)
            assert git("rblame", *args) == git("blame", *args)
            url = f"/team/project.git/blame/{commit.decode()}?path=name%20%2B%20space"
            assert requests == [(url, None)], "invalid output limit reached the network"
            git("config", key, "268435456")
            for value in ("0", "3601", "1.5"):
                git("config", "rblame.timeoutSeconds", value)
                git("rblame", "--require-server", *args, fail=True)
            assert requests == [(url, None)], "invalid timeout reached the network"
            git("config", "rblame.timeoutSeconds", "3600")
            for value in ("268435456", "2147483648"):
                git("config", key, value)
                assert git("rblame", "--require-server", *args) == git("blame", *args)
            assert requests == [(url, None), (url, "2-2"), (url, "2-2")]
            # Even a complete gzip with a correct blob binding can fail after
            # the first valid group. Neither failure may leak a prefix.
            for wire in (wire[:-1], gzip.compress(group + group + b"end\n" + digest)):
                git("rblame", "--require-server", *args, fail=True)
                assert git("rblame", *args) == git("blame", *args)
            (directory / path).write_bytes(b"not published\n")
            assert git("rblame", *flags, "--", path) == git("blame", *flags, "--", path)
            git("rblame", "--require-server", "--", path, fail=True)
            assert len(requests) == 7, "dirty working tree reached the network"
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        exercise(Path(sys.argv[1]).resolve(strict=True), Path(work))
