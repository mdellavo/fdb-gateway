# Development

[Back to README](../README.md)

## Testing

**Rust integration tests** — run inside Docker (FDB advertises its internal Docker IP, which is not reachable from the macOS host):

```bash
# Build the test image (first time or after source changes)
docker compose build rust-test

# Run all integration tests
docker compose --profile test run --rm rust-test

# Run a single test
docker compose --profile test run --rm rust-test cargo test --test integration_test test_set_get_roundtrip
```

**Python e2e tests** — testcontainers spins up the full stack automatically:

```bash
cd python-client
pip install -e ".[test]"
bash scripts/generate_proto.sh   # stubs are gitignored
pytest tests/ -v
```

**TypeScript e2e tests** — testcontainers spins up the full stack automatically:

```bash
cd typescript-client
npm ci
npm test
```

Both Python and TypeScript test suites require `docker compose build` before the first run.

## Building natively (macOS)

Requires the FDB client library (`libfdb_c`). Install from the [FDB 7.3.29 release](https://github.com/apple/foundationdb/releases/tag/7.3.29).

```bash
RUSTFLAGS="-L /usr/local/lib" cargo build
```

## Pre-commit hooks

```bash
pip install pre-commit
pre-commit install      # installs hooks into .git/hooks/pre-commit
pre-commit run --all-files  # run manually against all files
```

Hooks: **ruff** (Python lint + autofix), **ruff-format** (Python format), **prettier** (TypeScript format), **eslint** (TypeScript lint), **rustfmt** (Rust format), **clippy** (Rust lint, `-D warnings`).

## Regenerating proto stubs

```bash
# Python
cd python-client && bash scripts/generate_proto.sh

# TypeScript
cd typescript-client && npm run generate
```

TypeScript stubs (`typescript-client/src/generated/`) are committed — regenerate and commit them after changing `proto/fdb_gateway.proto`. Python stubs (`python-client/fdb_gateway/proto/*_pb2*.py`) are gitignored and must be generated after every fresh checkout. Rust code is generated at build time by `build.rs`.

## Generating documentation

**Rust** (rustdoc):

```bash
cargo doc --open                        # open in browser
cargo doc --no-deps                     # skip dependency docs (faster)
```

Docs are written inline as `///` doc comments and built into `target/doc/`.

**TypeScript** (TypeDoc):

```bash
cd typescript-client
npm run docs          # generate into typescript-client/docs/
npm run docs -- --watch  # watch mode
```

TypeDoc reads `tsconfig.json` and emits HTML to `typescript-client/docs/`. The `docs/` directory is gitignored.

**Python** (Sphinx + autodoc):

```bash
cd python-client
pip install -e ".[docs]"   # installs sphinx, furo, sphinx-autodoc-typehints
make -C docs html          # output: python-client/docs/_build/html/index.html
open docs/_build/html/index.html
```

Live-reload while editing docs (requires `sphinx-autobuild`):

```bash
pip install sphinx-autobuild
make -C docs livehtml      # serves on http://127.0.0.1:8000
```

The docs source lives in `python-client/docs/` (`conf.py`, `index.rst`, `api.rst`, `quickstart.rst`). The build output (`_build/`) is gitignored.

## Gateway Explorer

`examples/explorer/` is a zero-dependency static HTML page that lets you call every fdb-gateway method interactively through the HTTP+JSON transcoding endpoint — no tooling or library needed.

**Start:**

```bash
docker compose up          # gateway HTTP+JSON is on localhost:8080
open examples/explorer/index.html  # or just double-click in Finder
```

The page connects to `http://localhost:8080` by default. Features:

- **Operation dropdown** grouped by category (lifecycle, reads, writes, streaming, admin)
- **Dynamic field rendering** per operation — only relevant fields are shown
- **JSON syntax-highlighted responses** with collapsible sections
- **SSE streaming display** for `GetRange`, `GetMappedRange`, and `Watch` — events appear in real time
- **Base64 decode hints** for byte fields
- **JWT token config** — paste a token once and it's attached to all subsequent requests
- **Copy-to-clipboard** for responses

The gateway adds CORS headers (`Access-Control-Allow-Origin: *`) on the HTTP+JSON listener, so the page works when opened from a `file://` URL or from a different port.
