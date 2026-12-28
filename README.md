# fdb-gateway

A gRPC gateway for [FoundationDB](https://www.foundationdb.org/) written in Rust (Tokio + Tonic). Clients use a stateful transaction API over the network without installing the FDB client library.

```
TypeScript/Python/Rust client  ──gRPC / gRPC-Web──►  fdb-gateway (Rust)  ──FDB C API──►  FoundationDB
Browser / curl                 ──HTTP+JSON────────►  (HTTP_ADDR)
```

The gateway holds server-side FDB transactions identified by UUID. Clients open a transaction, read and write with that ID, then commit or roll back. Keys use [FDB tuple encoding](https://github.com/apple/foundationdb/blob/main/design/tuple.md), packed client-side; the gateway treats them as opaque bytes.

## Features

- 15 RPCs (`proto/fdb_gateway.proto`): transactions, get/set/delete, range and mapped-range scans (streaming), clear range, 12 atomic mutations, pipelined transactions in one round-trip, key watches, read-version pinning, transaction options, ping
- Snapshot reads, keyspace prefixes, FDB tenants, versionstamps and per-transaction metrics returned from commit
- gRPC and gRPC-Web on one port; optional HTTP+JSON transcoding with SSE for streaming RPCs
- TLS, mTLS, HS256 JWT auth with tenant RBAC and transaction ownership checks
- Circuit breaker, optional concurrency limit, idle-transaction reaper (5.5 s), graceful shutdown
- Prometheus metrics, health endpoints, structured access logs, OpenTelemetry tracing, gzip/zstd compression
- Clients for TypeScript, Python (sync + asyncio) and Rust, plus a CLI, benchmarks, a browser explorer, Grafana dashboards and a Terraform module for AWS EKS

## Quick start

Requires Docker with Docker Compose.

```bash
docker compose build   # once, or after code changes
docker compose up      # FDB + gateway + status exporter + Prometheus + Grafana + Jaeger
```

| Service | Address |
|---|---|
| Gateway gRPC / gRPC-Web | `localhost:50051` |
| Gateway HTTP+JSON | `localhost:8080` |
| Gateway metrics and health | `localhost:9090` |
| Status exporter metrics | `localhost:9091` |
| Prometheus | `localhost:9092` |
| Grafana (`admin` / `admin`) | `localhost:3000` |
| Jaeger UI | `localhost:16686` |

Smoke test:

```bash
curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" -d '{"sentAt": 0}'
```

## Repository layout

| Path | What it is | Docs |
|---|---|---|
| `src/` | Gateway server (`fdb-gateway`) and FDB status exporter (`fdb-status-exporter`) | [Configuration](docs/configuration.md), [Operations](docs/operations.md) |
| `proto/` | Service definition, the source of truth for all clients | |
| `typescript-client/` | Node.js client | [README](typescript-client/README.md) |
| `python-client/` | Python client (sync and asyncio) | [README](python-client/README.md) |
| `client/` | Rust client (sync and async) | [README](client/README.md) |
| `cli/` | `fdb-gateway-cli` command-line tool | [README](cli/README.md) |
| `bench/` | Write and ping benchmarks | [Operations](docs/operations.md#benchmarks) |
| `examples/explorer/` | Static HTML page for calling every RPC over HTTP+JSON | [Development](docs/development.md#gateway-explorer) |
| `docker/`, `docker-compose.yml` | Images, Prometheus and Grafana provisioning | |
| `infra/` | Terraform for AWS EKS | [README](infra/README.md) |
| `tests/`, `client/tests/` | Rust integration tests (run in Docker) | [Development](docs/development.md#testing) |

More: [roadmap](docs/roadmap.md), [FDB status JSON reference](docs/fdb-status-json.md), and the `/fdb-status` Claude Code command in `.claude/commands/`.

## Development

```bash
docker compose build rust-test
docker compose --profile test run --rm rust-test   # Rust integration tests (must run in Docker)
pre-commit run --all-files                         # ruff, prettier, eslint, rustfmt, clippy
```

Python and TypeScript tests use testcontainers against the pre-built images; see [docs/development.md](docs/development.md). CI (`.github/workflows/ci.yml`) runs lint plus all three test suites.

Requirements for native builds: Rust 1.89+ (Docker images use 1.100), `protoc`, and the FoundationDB 7.3.29 client library. Clients need Python 3.10+ or Node.js (the TypeScript tests need 22.22+; CI uses 26).

## Changelog

See [CHANGELOG.md](CHANGELOG.md). It is maintained by hand: add a bullet under today's date for notable changes.

## License

Licensed under the GNU General Public License v3.0 or later. See [LICENSE](LICENSE).
