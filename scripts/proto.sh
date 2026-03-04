#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if ! command -v protoc >/dev/null 2>&1; then
  echo "protoc is not installed; the repo currently uses handwritten gRPC bindings in proto/*.go"
  exit 0
fi

echo "Proto definitions are present under proto/, but runtime bindings are handwritten for this repository."
echo "If you switch to generated protobuf bindings later, update the server/client imports accordingly."
