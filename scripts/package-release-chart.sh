#!/usr/bin/env bash
# Embed the registry manifest digest without modifying the source chart.
set -euo pipefail
if [[ $# != 2 || ! $1 =~ ^sha256:[a-f0-9]{64}$ ]]; then
  echo "usage: $0 sha256:<runtime manifest digest> <destination directory>" >&2
  exit 2
fi
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp -R "$(dirname "$0")/../charts/git-rs" "$stage/git-rs"
printf '%s\n' "$1" > "$stage/git-rs/release-image.digest"
"${HELM:-helm}" package "$stage/git-rs" --destination "$2"
