#!/usr/bin/env bash
# Run from the typescript-client/ directory.
# Requires protoc on PATH (brew install protobuf on macOS).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLIENT_DIR="$(dirname "$SCRIPT_DIR")"
PROTO_DIR="$(dirname "$CLIENT_DIR")/proto"
OUT_DIR="$CLIENT_DIR/src/generated"
PLUGIN="$CLIENT_DIR/node_modules/.bin/protoc-gen-ts_proto"

echo "Generating TypeScript stubs from $PROTO_DIR → $OUT_DIR"

mkdir -p "$OUT_DIR"

protoc \
  --plugin="$PLUGIN" \
  --ts_proto_out="$OUT_DIR" \
  --ts_proto_opt=outputServices=grpc-js,env=node,useOptionals=messages,esModuleInterop=true \
  -I"$PROTO_DIR" \
  "$PROTO_DIR/fdb_gateway.proto"

echo "Done."
