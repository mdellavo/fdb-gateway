#!/bin/bash
# Run from the python-client/ directory
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLIENT_DIR="$(dirname "$SCRIPT_DIR")"
PROTO_DIR="$(dirname "$CLIENT_DIR")/proto"
OUT_DIR="$CLIENT_DIR/fdb_gateway/proto"

echo "Generating proto stubs from $PROTO_DIR → $OUT_DIR"

python -m grpc_tools.protoc \
    -I"$PROTO_DIR" \
    --python_out="$OUT_DIR" \
    --grpc_python_out="$OUT_DIR" \
    "$PROTO_DIR/fdb_gateway.proto"

# grpc_tools generates absolute imports; fix to relative for package use
sed -i.bak 's/^import fdb_gateway_pb2/from . import fdb_gateway_pb2/' \
    "$OUT_DIR/fdb_gateway_pb2_grpc.py"
rm -f "$OUT_DIR/fdb_gateway_pb2_grpc.py.bak"

echo "Done."
