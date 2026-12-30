#!/usr/bin/env python3
"""Guard a tagged draft and write public checksums and immutable OCI references."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import tomllib


def draft_id(repository, tag, commit):
    # Match the exact remote ref, peeling annotated tags to the smoke-tested commit.
    ref = f"refs/tags/{tag}"
    peeled = ref + "^{}"
    lines = subprocess.check_output(["git", "ls-remote", "--exit-code", "origin", ref, peeled],
                                    text=True, timeout=30).splitlines()
    refs = {name: oid for oid, name in (line.split("\t") for line in lines)}
    if (len(refs) != len(lines) or set(refs) not in ({ref}, {ref, peeled})
            or not all(re.fullmatch(r"[0-9a-f]{40}", oid) for oid in refs.values())
            or refs.get(peeled, refs[ref]) != commit):
        raise SystemExit("Release tag does not resolve to the verified commit")

    # The authenticated list includes drafts. A failed request (even on a later
    # page) or malformed response must never be treated as an absent release.
    # One compact JSON array per page, including on gh versions before --slurp.
    inventory = subprocess.check_output([
        "gh", "api", "--paginate", "--jq", "@json", f"repos/{repository}/releases?per_page=100"],
        timeout=60)
    if not inventory:
        raise SystemExit("Invalid release inventory")
    found = None
    for line in inventory.splitlines():
        page = json.loads(line)
        if not isinstance(page, list):
            raise SystemExit("Invalid release inventory")
        for release in page:
            if not isinstance(release, dict) or not isinstance(release.get("tag_name"), str):
                raise SystemExit("Missing release tag")
            if release["tag_name"] != tag:
                continue
            if (found is not None or release.get("draft") is not True or release.get("published_at", "") is not None
                    or type(release.get("id")) is not int or release["id"] <= 0):
                raise SystemExit("Refusing a published or ambiguous release")
            found = str(release["id"])
    return found


def draft(args):
    parser = argparse.ArgumentParser(prog="release_metadata.py draft")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare", action="store_true")
    mode.add_argument("--require", metavar="ID")
    mode.add_argument("--publish", metavar="ID")
    options = parser.parse_args(args)
    repository, tag, commit = (os.environ[key] for key in ("GITHUB_REPOSITORY", "GITHUB_REF_NAME", "GITHUB_SHA"))
    current = draft_id(repository, tag, commit)
    if options.prepare and current is None:
        flags = ["--prerelease"] if "-" in tag else []
        subprocess.run(["gh", "release", "create", tag, "--repo", repository, "--verify-tag", "--draft", *flags,
                        "--title", f"git-rs {tag[1:]}", "--notes", "Publication in progress."],
                       stdout=subprocess.DEVNULL, check=True, timeout=60)
        # A newly created draft may not be visible in the list yet. Never
        # repeat creation or retry an invalid inventory, moved tag or API error.
        for delay in (0, 1, 2, 4):
            if delay:
                time.sleep(delay)
            current = draft_id(repository, tag, commit)
            if current is not None:
                break
    if current is None or (not options.prepare and current != (options.require or options.publish)):
        raise SystemExit("Expected the same unpublished draft")
    if options.prepare:
        print(current)
    elif options.publish is not None:
        # A retry can have a different OCI digest. Publish this attempt's notes
        # and the draft flag in a single update to the checked release ID.
        payload = {"draft": False, "body": Path("dist/NOTES.md").read_text()}
        subprocess.run(["gh", "api", "--method", "PATCH", f"repos/{repository}/releases/{current}",
                        "--input", "-", "--silent"], input=json.dumps(payload), text=True, check=True, timeout=60)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--image-digest", required=True)
    parser.add_argument("--chart-digest", required=True)
    args = parser.parse_args()
    for digest in [args.image_digest, args.chart_digest]:
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
            parser.error("expected a SHA-256 OCI manifest digest")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", args.repository):
        parser.error("invalid GitHub owner/repository")
    if not re.fullmatch(r"[a-f0-9]{40}", args.commit):
        parser.error("expected a complete Git commit ID")
    inventory = args.directory / "runtime-packages.tsv"
    root = Path(__file__).resolve().parents[1]
    source = args.directory / "runtime-gitoxide.json"
    if source.read_bytes() != (root / "docs/gitoxide-source.json").read_bytes():
        parser.error("runtime Gitoxide provenance differs from the release source")
    version = tomllib.loads((root / "Cargo.toml").read_text())["package"]["version"]
    package = args.directory / f"git-rs-{version}.tgz"
    client = args.directory / f"git-rblame-{version}-linux-amd64.tar.gz"
    image = "ghcr.io/" + args.repository.lower()
    chart = "oci://ghcr.io/" + args.repository.split("/")[0].lower() + "/charts/git-rs"
    metadata = {
        "version": version,
        "git_commit": args.commit,
        "client": {"name": "git-rblame", "platform": "linux/amd64", "package": client.name,
                   "sha256": hashlib.sha256(client.read_bytes()).hexdigest()},
        "image": {"tag": image + ":" + version, "reference": image + "@" + args.image_digest,
                  "platform": "linux/amd64", "gitoxide": json.loads(source.read_text())["source"],
                  "package_inventory": {"file": inventory.name,
                                        "sha256": hashlib.sha256(inventory.read_bytes()).hexdigest()}},
        "chart": {"reference": chart, "version": version, "digest": args.chart_digest,
                  "package": package.name, "sha256": hashlib.sha256(package.read_bytes()).hexdigest()},
        "verification": (
            "Focused HTTP authentication and S3/TLS contracts, Helm 3/4 with operator schemas, "
            "native Git push/clone and git rblame parity at / on the release image, anonymous GHCR pulls"
        ),
        "limitations": (
            "Experimental software; full runtime qualification is separate. "
            "The release smoke is not production CNPG/Ceph HA certification."
        ),
    }
    report = args.directory / "release.json"
    report.write_text(json.dumps(metadata, indent=2) + "\n")
    (args.directory / "SHA256SUMS").write_text("".join(
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in [package, client, report, source, inventory]))
    (args.directory / "NOTES.md").write_text(
        f"## git-rs {version}\n\n"
        "Experimental stateless Git backend in safe Rust. PostgreSQL owns refs/catalog; "
        "S3 owns immutable native packs and requires HTTPS by default. "
        "The independent Helm chart has no dependencies and renders optional CNPG/Barman resources "
        "and an ObjectBucketClaim for existing Ceph. "
        "The HA profile bootstraps separate source/cache databases and continuously warms hot paths. "
        "The chart selects this release's runtime by digest.\n\n"
        "**Changes:** The parallel "
        f"[graph warmer](https://github.com/{args.repository}/blob/{args.commit}/docs/warm-reconcile-runtime.md#deep-merge-histories) "
        "starts long histories in the first wave. Set `repositoryWarmer.graphPublishSeconds` "
        "to allow more time for large cache writes within the path deadline, without extending reader holds.\n\n"
        "**From 0.1.15 or 0.1.16:** Upgrade readers and workers together and rewarm blame. "
        "The source and cache schemas are unchanged.\n\n"
        "**From 0.1.14 or earlier:** Drain old serving, maintenance and warming processes. "
        "Run `git-rs migrate` as the source owner even on layout 3. For an existing cache, run "
        "`git-rs cache-migrate` as the cache owner even on layout 4, then refresh worker bindings "
        f"[before restarting](https://github.com/{args.repository}/blob/{args.commit}/OPERATIONS.md#source-layout-3). "
        "On installations with a repository warmer keep "
        "`maintenance.enabled=false` until `git-rs schema-ready` and a native Git smoke test pass. "
        "Rewarm blame after the engine update. Migration preserves assignments and does not certify old histories. Check the "
        f"[receive limits](https://github.com/{args.repository}/blob/{args.commit}/docs/large-receive.md) "
        "and rehearse a follow-up push before truncating a writable repository.\n\n"
        f"- Image: `{image}@{args.image_digest}` (Linux amd64; tag `{version}`).\n"
        f"- Optional Git extension: `{client.name}` (Ubuntu 24.04 amd64, OpenSSL 3). "
        f"[Installation and usage](https://github.com/{args.repository}/blob/{args.commit}/docs/rblame.md).\n"
        f"- Chart: `{chart}`, version `{version}`, manifest `{args.chart_digest}`.\n"
        f"- Source commit: `{args.commit}`.\n"
        "- Attached chart archive, SHA256SUMS and release.json record exact published references.\n\n"
        "```sh\n"
        f"helm pull {chart} --version {version}\n"
        f"docker pull {image}@{args.image_digest}\n"
        "```\n\n"
        "The release gate covers Smart HTTP auth, S3/TLS, Helm schemas and one synthetic native push "
        "and clone at `/` on the exact image with PostgreSQL and S3. Full runtime qualification, "
        "including Kubernetes, Istio and failure recovery, is separate. Production CNPG failover, "
        "Ceph durability and coordinated PITR remain unverified. Read OPERATIONS.md before storing "
        "important data.\n")


if __name__ == "__main__":
    if sys.argv[1:2] == ["draft"]:
        draft(sys.argv[2:])
    else:
        main()
