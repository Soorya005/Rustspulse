#!/usr/bin/env bash
# Build a minimal benchmark image containing the release binaries + static SPA.
#
# Usage (from anywhere):
#   cargo build --release --workspace
#   ./benchmarks/scripts/build_image.sh
#
# The root .dockerignore excludes `target/`, so this stages only the four
# binaries into a small temporary build context instead of sending the whole
# Cargo target directory to the Docker daemon.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="${1:-cryptopulse-rust-bench}"
CTX="$(mktemp -d)"
trap 'rm -rf "$CTX"' EXIT

for bin in cryptopulse-producer cryptopulse-consumer \
           cryptopulse-anomaly-detector cryptopulse-api; do
  src="$ROOT/target/release/$bin"
  if [[ ! -x "$src" ]]; then
    echo "missing $src -- run: cargo build --release --workspace" >&2
    exit 1
  fi
  cp "$src" "$CTX/$bin"
done

cp -r "$ROOT/static" "$CTX/static"
cp "$ROOT/benchmarks/scripts/Dockerfile.rust" "$CTX/Dockerfile"

docker build -t "$IMAGE" "$CTX"
echo "built $IMAGE"
