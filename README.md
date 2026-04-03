# fdb-gateway

A gRPC gateway for [FoundationDB](https://www.foundationdb.org/) written in Rust (Tokio + Tonic). Clients interact with FDB through a stateful transaction API without needing the FDB client library installed locally.

## How it works

```
Python client  ──gRPC──►  fdb-gateway (Rust)  ──FDB C API──►  FoundationDB
```

The gateway holds server-side FDB transactions identified by UUID. Clients open a transaction, perform reads/writes using that ID, then commit or roll back. Keys use [FDB tuple encoding](https://github.com/apple/foundationdb/blob/main/design/tuple.md) for lexicographic ordering — the gateway treats them as opaque bytes.

## Quick start

```bash
# Build images (once, or after any code change)
docker-compose build

# Start FDB + gateway
docker-compose up
```

The gateway listens on `localhost:50051`.

## Python client

```bash
cd python-client
pip install -e .
```

```python
from fdb_gateway import FdbGatewayClient, Key, Value

with FdbGatewayClient("localhost:50051") as client:

    # Write
    with client.start_transaction() as tr:
        tr.set([
            (Key(["users", 42, "name"]), Value(b"Alice")),
            (Key(["users", 42, "age"]),  Value(b"\x1e")),
        ])

    # Read
    with client.start_transaction() as tr:
        results = tr.get([Key(["users", 42, "name"])])
        print(results[0][1].value)  # b"Alice"

    # Range scan (transparent pagination)
    with client.start_transaction() as tr:
        for key, val in tr.get_range(Key(["users"]), Key(["users\x00"])):
            print(key, val.value)
```

### `Key` and `Value`

`Key` is a `list` subclass whose elements can be `str`, `int`, `float`, `bytes`, `bool`, `uuid.UUID`, or `None`. Components are packed with `fdb.tuple.pack()` so keys sort correctly without any server-side knowledge of their structure.

`Value` wraps raw bytes in a `.value` attribute.

### Context manager and `@transactional`

```python
# Context manager — commits on success, rolls back on exception
with client.start_transaction() as tr:
    tr.set([(Key(["k"]), Value(b"v"))])

# @transactional — creates a transaction, commits, retries on FDB conflict
@client.transactional
def increment(tr, key):
    result = tr.get([key])[0][1]
    n = int.from_bytes(result.value, "big") if result else 0
    tr.set([(key, Value((n + 1).to_bytes(8, "big")))])

increment(Key(["counter"]))

# Pass an existing transaction to compose decorated functions
@client.transactional
def write_two(tr, ns):
    increment(tr, Key([ns, "a"]))  # reuses tr, no extra transaction
    increment(tr, Key([ns, "b"]))
```

### Async client

```python
from fdb_gateway import AsyncFdbGatewayClient, Key, Value

async with AsyncFdbGatewayClient("localhost:50051") as client:
    async with await client.start_transaction() as tr:
        await tr.set([(Key(["k"]), Value(b"v"))])
        results = await tr.get([Key(["k"])])

    async with await client.start_transaction() as tr:
        async for key, val in tr.get_range(Key(["prefix"]), Key(["prefix\x00"])):
            print(key, val.value)
```

## Development

### Environment variables (gateway)

| Variable | Default | Description |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | Path to FDB cluster file |
| `LISTEN_ADDR` | `0.0.0.0:50051` | gRPC listen address |
| `RUST_LOG` | `info` | Log level (`trace`, `debug`, `info`, `warn`, `error`) |

### Building natively (macOS)

Requires the FDB client library (`libfdb_c`). Install from the [FDB 7.3.29 release](https://github.com/apple/foundationdb/releases/tag/7.3.29).

```bash
RUSTFLAGS="-L /usr/local/lib" cargo build
```

### Pre-commit hooks

```bash
pip install pre-commit
pre-commit install      # installs hooks into .git/hooks/pre-commit
pre-commit run --all-files  # run manually against all files
```

Hooks: **ruff** (Python lint + autofix), **ruff-format** (Python format), **rustfmt** (Rust format), **clippy** (Rust lint, `-D warnings`).

### Regenerating Python proto stubs

```bash
cd python-client && bash scripts/generate_proto.sh
```

Stubs are committed to `python-client/fdb_gateway/proto/` — only regenerate after changing `proto/fdb_gateway.proto`.

## fdbcli

Connect to the FDB cluster running inside the compose stack:

```bash
docker compose exec fdb fdbcli
```

Common commands inside `fdbcli`:

```
status                  # cluster health and configuration
status json             # full status as JSON
writemode on            # enable writes in fdbcli
set mykey myvalue       # write a key
get mykey               # read a key
getrange "" \xff        # scan all keys
clear mykey             # delete a key
exit
```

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
pytest tests/ -v
```

Requires `docker compose build` before the first run.

## Requirements

- Rust 1.82+ (uses `edition = "2021"`, requires `getrandom` v0.4 which needs Rust 1.82+)
- FoundationDB 7.3.29
- Docker + Docker Compose
- Python 3.10+ (client)
