# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Run

The Rust build requires the FDB client library. On macOS it's at `/usr/local/lib/libfdb_c.dylib` (installed via the [FDB macOS package](https://github.com/apple/foundationdb/releases/tag/7.3.29)). Pass `RUSTFLAGS="-L /usr/local/lib"` if the linker can't find it.

```bash
# Build Rust gateway
cargo build
RUSTFLAGS="-L /usr/local/lib" cargo build  # macOS if fdb_c not on default path
cargo build --release

# Build Docker images (required before running Python e2e tests)
docker-compose build

# Start full stack (FDB + gateway)
docker-compose up

# Regenerate Python protobuf stubs after proto changes
cd python-client && bash scripts/generate_proto.sh
```

## Linting & Formatting

```bash
pre-commit run --all-files   # run all hooks
pre-commit run ruff          # Python lint (autofix)
pre-commit run ruff-format   # Python format
pre-commit run rustfmt       # Rust format
pre-commit run clippy        # Rust lint
```

Hooks are defined in `.pre-commit-config.yaml`. Ruff config lives in `python-client/pyproject.toml` under `[tool.ruff]`. Clippy runs with `-D warnings`; `result_large_err` is suppressed project-wide in `Cargo.toml` `[lints.clippy]` because `tonic::Status` is intentionally large.

## Testing

**Rust integration tests** — must run inside Docker because the FDB coordinator
advertises its internal Docker IP, which is not reachable from the macOS host:
```bash
# Build the test image (first time or after source changes)
docker compose build rust-test

# Run all integration tests (starts FDB if not already running)
docker compose --profile test run --rm rust-test

# Run a single test
docker compose --profile test run --rm rust-test cargo test --test integration_test test_set_get_roundtrip
```

**Python e2e tests** — testcontainers spins up the full stack automatically (images must be pre-built):
```bash
cd python-client
pip install -e ".[test]"
pytest tests/ -v
# Run a single test
pytest tests/test_basic.py::test_set_get -v
# Run async tests only
pytest tests/test_async.py -v
```

## Architecture

This is a **Rust/tonic gRPC gateway** that exposes FoundationDB operations over gRPC. The Python client communicates only with the Rust gateway — it never talks to FDB directly.

### Key Design Decisions

**Server-side stateful transactions**: Every FDB transaction lives on the gateway server, stored in a `DashMap<String, Arc<Mutex<Option<Transaction>>>>`. Clients receive a UUID and use it in subsequent calls. `Option<Transaction>` enables consuming the transaction for commit/rollback.

**Key encoding**: Python `Key(list)` packs its components with `fdb.tuple.pack()`. The server receives and returns these bytes opaquely — no server-side tuple logic. This keeps keys sortable with FDB's lexicographic ordering.

**`get_range` streaming**: The gateway uses a server-streaming RPC. The Rust server spawns a tokio task that fetches FDB pages in a loop, advancing the range boundary after each page (`current_low = last_key + \x00` for ascending; `current_high = last_key` for descending), and sends each page over an `mpsc` channel wrapped as a `ReceiverStream`.

**`@transactional` decorator**: The Python `FdbGatewayClient.transactional` decorator inspects the first argument — if it's already a `Transaction`/`AsyncTransaction`, it passes through (enables composing decorated functions). Otherwise it creates a new transaction and retries on `ABORTED` gRPC status (FDB conflict).

### Service Definition

`proto/fdb_gateway.proto` defines the `FdbGateway` service:
- `BeginTransaction` / `Commit` / `Rollback` — transaction lifecycle
- `Get` / `Set` / `Delete` — batch unary operations
- `GetRange` — `returns (stream GetRangePage)` for pagination

### `google.protobuf.Empty` returns

tonic-build 0.12 maps `google.protobuf.Empty` return types to Rust's unit type `()`, not `prost_types::Empty`. Use `Response::new(())` for methods that return `Empty` in the proto.

### Python client structure

```
python-client/fdb_gateway/
  types.py             # Key(list) + Value — all FDB tuple encoding lives here
  transaction.py       # Sync Transaction — wraps gRPC stub calls
  async_transaction.py # Async AsyncTransaction — same interface with await
  client.py            # FdbGatewayClient — channel lifecycle + @transactional
  async_client.py      # AsyncFdbGatewayClient — grpc.aio variant
  proto/               # Committed generated stubs (do not edit manually)
```

### Environment Variables (gateway binary)

| Variable | Default | Purpose |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | FDB cluster file path |
| `LISTEN_ADDR` | `0.0.0.0:50051` | gRPC listen address |
| `METRICS_ADDR` | `0.0.0.0:9090` | Prometheus `/metrics` HTTP listen address |
| `RUST_LOG` | `info` | Log level filter |

### Environment Variables (fdb-status-exporter binary)

| Variable | Default | Purpose |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | FDB cluster file path |
| `METRICS_ADDR` | `0.0.0.0:9091` | Prometheus `/metrics` HTTP listen address |
| `SCRAPE_INTERVAL_SECS` | `15` | Seconds between status JSON polls |
| `RUST_LOG` | `info` | Log level filter |
