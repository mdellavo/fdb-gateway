#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")" && pwd)"
CLIENT_DIR="$REPO_ROOT/python-client"
OUT_DIR="$CLIENT_DIR/docs/_build/html"

echo "Installing docs dependencies..."
pip install -q -e "$CLIENT_DIR[docs]"

echo "Building Sphinx documentation..."
sphinx-build -b html "$CLIENT_DIR/docs" "$OUT_DIR"

echo ""
echo "Docs built: $OUT_DIR/index.html"
