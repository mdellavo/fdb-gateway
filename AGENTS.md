# AGENTS.md

Guidance for AI coding agents (Claude Code, Codex, etc.) working on this repository.

---

## Project Overview

**fdb-gateway** is a Rust/tonic gRPC gateway that exposes FoundationDB operations over gRPC. Clients never talk to FDB directly — they call the gateway.

The repo is a monorepo with four Rust crates and two language clients:

| Component | Path | Description |
|---|---|---|
| Gateway server | `src/` | Rust tonic gRPC server + FDB integration |
| Rust client | `client/` | Sync + async Rust client library |
| CLI | `cli/` | Command-line tool using the Rust client |
| Bench | `bench/` | Write and ping benchmarking tools |
| Python client | `python-client/` | gRPC client with FDB tuple encoding |
| TypeScript client | `typescript-client/` | Node.js gRPC client |
| Proto | `proto/fdb_gateway.proto` | Single source of truth for the service API |

FDB version is **7.3.29** everywhere (Docker images, client lib, cluster). Do not bump it casually — all three must stay in sync.

---

## Repository Layout

```
src/                    # Gateway binary (server.rs, auth.rs, metrics.rs, otel.rs)
client/src/             # Rust client library
client/tests/           # Rust client integration tests (run inside Docker)
tests/                  # Gateway-level integration tests (run inside Docker)
cli/src/                # CLI binary
bench/src/              # Benchmark binaries
proto/                  # Protobuf definitions
python-client/
  fdb_gateway/          # Python package
    proto/              # Generated gRPC stubs — gitignored, must regenerate
  tests/                # Python e2e tests (testcontainers)
  scripts/              # generate_proto.sh
typescript-client/
  src/
    generated/          # Generated gRPC stubs — gitignored, must regenerate
  tests/                # TypeScript e2e tests (testcontainers)
  scripts/              # generate_proto.sh
docker/                 # Dockerfiles for all services
.github/workflows/      # CI pipeline
```

---

## Building

### Rust

```bash
cargo build
RUSTFLAGS="-L /usr/local/lib" cargo build   # macOS if libfdb_c not on default path
cargo build --release
```

Requires: FDB 7.3.29 C client library (`libfdb_c.dylib` on macOS — install from the [FDB 7.3.29 macOS package](https://github.com/apple/foundationdb/releases/tag/7.3.29)) and `protoc`.

### Docker images

Required before running any e2e tests:

```bash
docker compose build              # fdb, gateway, status-exporter
docker compose build rust-test    # test runner image
```

### Proto stubs

After editing `proto/fdb_gateway.proto`:

- **Rust**: nothing to do — `build.rs` regenerates at compile time; do not commit generated Rust files
- **Python**: `cd python-client && bash scripts/generate_proto.sh` → commit the output under `fdb_gateway/proto/`
- **TypeScript**: `cd typescript-client && bash scripts/generate_proto.sh` → commit the output under `src/generated/`

---

## Testing

### Rust integration tests — MUST run inside Docker

FDB's coordinator advertises its internal Docker IP, which is unreachable from the macOS host. Running Rust tests outside Docker causes them to **hang indefinitely**. This applies to both `tests/integration_test.rs` and `client/tests/integration_test.rs`.

```bash
# Build the test image (first time or after source changes)
docker compose build rust-test

# Run all Rust integration tests
docker compose --profile test run --rm rust-test

# Run a single test
docker compose --profile test run --rm rust-test cargo test --test integration_test <test_name>
```

### Python e2e tests

testcontainers spins up the full Docker Compose stack automatically. Images must be pre-built.

```bash
docker compose build                        # pre-build images
cd python-client
pip install -e ".[test]"
bash scripts/generate_proto.sh              # if stubs are missing or proto changed
pytest tests/ -v
pytest tests/test_basic.py::test_set_get -v  # single test
pytest tests/test_async.py -v               # async tests only
```

### TypeScript e2e tests

testcontainers spins up the full Docker Compose stack automatically. Images must be pre-built.

```bash
docker compose build    # pre-build images
cd typescript-client
npm ci
npm test
```

---

## Linting & Formatting

Always run from the **repo root**:

```bash
pre-commit run --all-files          # run all hooks

# Individual hooks
pre-commit run ruff                  # Python lint (auto-fix)
pre-commit run ruff-format           # Python format (auto-fix)
pre-commit run rustfmt               # Rust format (auto-fix)
pre-commit run clippy                # Rust lint (-D warnings)
pre-commit run prettier-typescript   # TypeScript format
pre-commit run eslint-typescript     # TypeScript lint
```

Config locations:
- Python: `python-client/pyproject.toml` (`[tool.ruff]`)
- Rust: workspace `Cargo.toml` (`[lints.clippy]`)
- TypeScript: `typescript-client/.prettierrc` and `typescript-client/eslint.config.mjs`

---

## CI Pipeline

`.github/workflows/ci.yml` runs these jobs:

| Job | Depends on | What it does |
|---|---|---|
| `lint` | — | ruff, prettier, eslint, rustfmt, clippy (no Docker) |
| `build` | — | Builds `fdb`, `gateway`, `rust-test` images; saves as `images.tar.gz` artifact |
| `test-rust` | `build` | Loads images; `docker compose --profile test run --rm rust-test` |
| `test-python` | `build` | Loads images; generates Python proto stubs; `pytest python-client/tests/` |
| `test-typescript` | `build` | Loads images; `npm test` in `typescript-client/` |

`test-rust`, `test-python`, and `test-typescript` run in parallel after `build`.

---

## Docker Compose Profiles

```bash
# Default — starts fdb, fdb-init, gateway, status-exporter, prometheus, grafana
docker compose up

# Add Rust test runner
docker compose --profile test run --rm rust-test

# Add Jaeger for distributed tracing (UI at localhost:16686)
docker compose --profile tracing up
```

---

## Environment Variables

### Gateway binary (`fdb-gateway`)

| Variable | Default | Purpose |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | FDB cluster file path |
| `LISTEN_ADDR` | `0.0.0.0:50051` | gRPC listen address |
| `METRICS_ADDR` | `0.0.0.0:9090` | Prometheus `/metrics` + `/healthz/*` HTTP |
| `RUST_LOG` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `TLS_CERT_FILE` / `TLS_KEY_FILE` | (none) | Enables TLS when both are set |
| `JWT_SECRET` | (none) | Enables JWT auth when set |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | OpenTelemetry OTLP endpoint |
| `OTEL_SERVICE_NAME` | `fdb-gateway` | Trace service name |
| `OTEL_SDK_DISABLED` | `false` | Set `true` to disable distributed tracing |

### Status exporter binary (`fdb-status-exporter`)

| Variable | Default | Purpose |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | FDB cluster file path |
| `METRICS_ADDR` | `0.0.0.0:9091` | Prometheus HTTP listen address |
| `SCRAPE_INTERVAL_SECS` | `15` | Seconds between FDB status polls |
| `RUST_LOG` | `info` | Log level |

---

## Architecture

### Core design

**Server-side stateful transactions** — every FDB transaction lives on the gateway server, stored in a `DashMap<String, Arc<Mutex<TxnState>>>`. Clients receive a UUID at `BeginTransaction` and pass it in every subsequent call. `Option<Transaction>` inside the state enables consuming the transaction for commit/rollback.

**Key encoding is client-side only** — `Key(list)` in Python packs components with `fdb.tuple.pack()`; the TypeScript client has a parallel implementation; the Rust client uses the `fdb_tuple` crate. The server receives and returns key bytes opaquely — no tuple logic on the server.

**`GetRange` streaming** — server-streaming RPC. The Rust server spawns a tokio task that fetches FDB pages in a loop, advancing the range boundary after each page (`current_low = last_key + \x00` for ascending; `current_high = last_key` for descending), and sends each page over an `mpsc` channel wrapped as a `ReceiverStream`.

**`@transactional` decorator (Python)** — `FdbGatewayClient.transactional` inspects the first argument: if it is already a `Transaction`/`AsyncTransaction` it passes through (enables composing decorated functions); otherwise it creates a new transaction and retries on `ABORTED` gRPC status (FDB conflict).

### Service definition

`proto/fdb_gateway.proto` defines the `FdbGateway` service:
- `BeginTransaction` / `Commit` / `Rollback` — transaction lifecycle
- `Get` / `Set` / `Delete` — batch unary operations
- `GetRange` — `returns (stream GetRangePage)` for pagination
- `Mutate` — atomic mutations (add, bit ops, set_versionstamped_key/value, etc.)
- `GetMappedRange`, `Watch`, `Ping`, `Pipeline` — additional operations

### tonic-build `google.protobuf.Empty` mapping

tonic-build 0.12 maps `google.protobuf.Empty` return types to Rust's unit type `()`, not `prost_types::Empty`. Use `Response::new(())` for any RPC method that returns `Empty` in the proto.

### Python client structure

```
python-client/fdb_gateway/
  types.py             # Key(list) + Value — all FDB tuple encoding lives here
  transaction.py       # Sync Transaction — wraps gRPC stub calls
  async_transaction.py # Async AsyncTransaction — same interface with await
  client.py            # FdbGatewayClient — channel lifecycle + @transactional
  async_client.py      # AsyncFdbGatewayClient — grpc.aio variant
  proto/               # Generated gRPC stubs — commit after regenerating, do not edit manually
```

---

## Key Gotchas

1. **Rust tests must run inside Docker.** FDB's coordinator advertises its internal Docker IP; tests hang indefinitely if run from the macOS host.

2. **Python and TypeScript proto stubs are gitignored.** Regenerate them with the `scripts/generate_proto.sh` scripts after any proto change, then commit the output. Rust stubs are never committed — they are generated at compile time by `build.rs`.

3. **FDB version is pinned at 7.3.29.** The client library, Docker image, and cluster file must all match.

4. **`result_large_err` clippy lint is suppressed project-wide.** `tonic::Status` is intentionally large; all service methods return `Result<_, Status>`. This is configured in the workspace `Cargo.toml`.

5. **Docker disk full breaks FDB silently.** When the Docker VM disk fills up, FDB throttles all client transactions and tests hang without a clear error. Diagnose with `docker exec <fdb-container> df -h /`; free space with `docker system prune -f --volumes`.

6. **Key encoding is client-side only.** The gateway treats all key bytes as opaque. FDB tuple packing/unpacking happens entirely in the client libraries (Python uses `fdb.tuple`, TypeScript has a custom implementation, Rust uses `fdb_tuple`).

7. **`get_versionstamp()` only resolves for versionstamp-mutation transactions.** Calling it on a plain write or read-only transaction causes the future to never resolve (hang). The server tracks `has_vs_mutations` per transaction in `TxnState` to guard this call.

8. **testcontainers requires pre-built Docker images.** Python and TypeScript tests pull the local images at test time. Always run `docker compose build` before running e2e tests.

9. **`fdb-init` must complete before the gateway starts.** The init container configures the cluster and sets `tenant_mode=optional_experimental`. The gateway service has `depends_on: fdb-init: condition: service_completed_successfully`.

10. **Docker BuildKit layer caching can serve stale binaries.** If code changes appear not to take effect in Docker tests, clear the cache: `docker builder prune --all -f && docker rmi fdb-gateway-rust-test`.
