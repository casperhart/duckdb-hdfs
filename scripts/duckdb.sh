#!/usr/bin/env bash
# Download the DuckDB CLI the extension is built for, and print its path.
#
# The version is not written down here: it comes from the duckdb-rs commit
# pinned in Cargo.toml, so the two cannot drift apart.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
manifest="$(cargo metadata --locked --format-version 1 --manifest-path "$root/Cargo.toml" | python3 -c '
import json, sys
print(next(p["manifest_path"] for p in json.load(sys.stdin)["packages"] if p["name"] == "libduckdb-sys"))')"
# shellcheck source=/dev/null
source "$(dirname "$manifest")/.duckdb-release"

case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) dist=linux-amd64 ;;
    Linux-aarch64) dist=linux-arm64 ;;
    Darwin-x86_64) dist=osx-amd64 ;;
    Darwin-arm64) dist=osx-arm64 ;;
    *) echo "unsupported platform: $(uname -sm)" >&2; exit 1 ;;
esac

dir="$root/build/duckdb/$DUCKDB_RELEASE_VERSION"
if [ ! -x "$dir/duckdb" ]; then
    echo "==> Downloading DuckDB $DUCKDB_RELEASE_VERSION" >&2
    # Unpacked aside and moved, so an interrupted download is not mistaken for
    # a complete one.
    mkdir -p "$dir.partial"
    curl -fsSL "$DUCKDB_RELEASE_URL/duckdb-cli-$dist.tar.gz" | tar -C "$dir.partial" -xzf -
    mkdir -p "$dir"
    mv "$dir.partial/duckdb" "$dir/duckdb"
fi
echo "$dir/duckdb"
