#!/usr/bin/env python3
"""Offline release state transitions; never call a registry, Git or GitHub."""
from contextlib import chdir, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import release_metadata as release

TAG = "v1.2.3-rc.1"
SHA = "a" * 40
REF = f"{SHA}\trefs/tags/{TAG}\n"
DRAFT = {"tag_name": TAG, "draft": True, "published_at": None, "id": 71}


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, GITHUB_REPOSITORY="example/project",
                                     GITHUB_REF_NAME=TAG, GITHUB_SHA=SHA))
        self.read = self.enterContext(patch.object(subprocess, "check_output"))
        self.write = self.enterContext(patch.object(subprocess, "run"))

    def test_create_once_then_resume_same_draft(self):
        annotated = f"{'b' * 40}\trefs/tags/{TAG}\n{REF.rstrip()}^{{}}\n"
        inventory = json.dumps([DRAFT])
        self.read.side_effect = [annotated, "[]", annotated, inventory, annotated, inventory,
                                 annotated, inventory, annotated, inventory]
        for _ in range(2):
            with redirect_stdout(StringIO()) as output:
                release.draft(["--prepare"])
            self.assertEqual(output.getvalue(), "71\n")
            release.draft(["--require", "71"])
        self.write.assert_called_once()
        create = self.write.call_args.args[0]
        self.assertEqual(create[:4], ["gh", "release", "create", TAG])
        for flag in ("--draft", "--verify-tag", "--prerelease"):
            self.assertIn(flag, create)

    def test_only_missing_new_draft_can_wait_for_inventory_visibility(self):
        with patch.object(release.time, "sleep"):
            self.read.side_effect = [REF, "[]", REF, "[]", REF, json.dumps([DRAFT])]
            with redirect_stdout(StringIO()) as output:
                release.draft(["--prepare"])
            self.assertEqual(output.getvalue(), "71\n")
            self.write.assert_called_once()
            self.write.reset_mock()
            self.read.side_effect = [REF, "[]", REF, "[]", REF.replace(SHA, "c" * 40)]
            with self.assertRaisesRegex(SystemExit, "tag does not resolve"):
                release.draft(["--prepare"])
            self.write.assert_called_once()

    def test_ambiguous_or_published_never_authorizes_creation_or_publication(self):
        published = DRAFT | {"draft": False, "published_at": "2026-01-01T00:00:00Z"}
        valid = json.dumps([DRAFT])
        for response in (subprocess.CalledProcessError(1, "gh", output=b"[]"), "", "{}", "[{}]",
                         valid + "\nnull", json.dumps([DRAFT | {"draft": "true"}]), valid + "\n" + valid,
                         json.dumps([DRAFT, published]), json.dumps([published | {"draft": True}]),
                         json.dumps([published | {"tag_name": "other"}]) + "\n" + json.dumps([published])):
            for args in (["--prepare"], ["--require", "71"], ["--publish", "71"]):
                with self.subTest(response=response, args=args):
                    self.read.side_effect = [REF, response]
                    with self.assertRaises((SystemExit, ValueError, subprocess.CalledProcessError)):
                        release.draft(args)
        self.write.assert_not_called()

    def test_missing_replaced_or_retargeted_draft_stops_the_attempt(self):
        for ref, pages in ((REF, []), (REF, [DRAFT | {"id": 72}]),
                           (REF.replace(SHA, "c" * 40), [DRAFT])):
            self.read.side_effect = [ref, json.dumps(pages)]
            with self.assertRaises(SystemExit):
                release.draft(["--require", "71"])
        self.write.assert_not_called()

    def test_publish_uses_second_package_digest_and_same_id(self):
        version = tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"]
        with tempfile.TemporaryDirectory() as work, chdir(work):
            dist = Path("dist")
            dist.mkdir()
            (dist / "runtime-gitoxide.json").write_bytes((ROOT / "docs/gitoxide-source.json").read_bytes())
            (dist / "runtime-packages.tsv").write_bytes(b"inventory")
            (dist / f"git-rblame-{version}-linux-amd64.tar.gz").write_bytes(b"client")
            for digit in ("1", "2"):
                (dist / f"git-rs-{version}.tgz").write_bytes(digit.encode())
                with patch.object(sys, "argv", ["release_metadata.py", "--directory", "dist", "--repository",
                        "example/project", "--commit", SHA, "--image-digest", "sha256:" + "a" * 64,
                        "--chart-digest", "sha256:" + digit * 64]):
                    release.main()
            tag = f"v{version}"
            os.environ["GITHUB_REF_NAME"] = tag
            pages = json.dumps([DRAFT | {"tag_name": "other"}]) + "\n" + json.dumps([DRAFT | {"tag_name": tag}])
            self.read.side_effect = [REF.replace(TAG, tag), pages.encode()]
            release.draft(["--publish", "71"])
            self.write.assert_called_once()
            self.assertIn("repos/example/project/releases/71", self.write.call_args.args[0])
            payload = json.loads(self.write.call_args.kwargs["input"])
            self.assertIs(payload["draft"], False)
            digest = json.loads((dist / "release.json").read_text())["chart"]["digest"]
            self.assertEqual(digest, "sha256:" + "2" * 64)
            self.assertIn(digest, payload["body"])
            self.assertNotIn("sha256:" + "1" * 64, payload["body"])
            recent, legacy = payload["body"].split("**From 0.1.17 or older:**")
            self.assertIn("**From 0.1.18:** No schema migration is required.", recent)
            self.assertIn("Rewarm blame", recent)
            self.assertNotIn("`git-rs migrate`", recent)
            self.assertNotIn("`git-rs cache-migrate`", recent)
            self.assertIn("`git-rs migrate` as the source owner even on layout 3", legacy)
            self.assertIn("`git-rs cache-migrate` as the cache owner even on layout 4 or 5", legacy)
            self.assertIn("`maintenance.enabled=false` until `git-rs schema-ready` and a native Git smoke test pass", payload["body"])
            self.assertIn(f"/blob/{SHA}/OPERATIONS.md#elected-source-maintenance-and-schema-upgrade", payload["body"])


if __name__ == "__main__":
    unittest.main()
