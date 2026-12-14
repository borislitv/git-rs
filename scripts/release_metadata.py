#!/usr/bin/env python3
"""Write public release checksums and immutable OCI references after publication."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tomllib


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
            "Experimental prerelease; full runtime qualification is separate. "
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
    main()
