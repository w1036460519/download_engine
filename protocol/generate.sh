#!/bin/sh
set -eu
cd "$(dirname "$0")"
out="${1:-../../download_app/lib/engine/generated}"
mkdir -p "$out"
"${PROTOC:-protoc}" --dart_out="$out" -I. engine.proto
"${PROTOC:-protoc}" --python_out=../scripts -I. engine.proto
