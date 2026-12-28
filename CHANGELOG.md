# Changelog

Notable changes by date. Add an entry under the date when you make a notable change.

## 2026-12-28

- Upgraded tonic, tonic-web, prost and prost-reflect to the 0.14/0.16 releases, with protobuf codegen moving to tonic-prost-build
- Upgraded OpenTelemetry to 0.33 and tracing-opentelemetry to 0.34
- Upgraded jsonwebtoken to 12 with unchanged validation rules, and added unit tests for token validation; an empty `JWT_SECRET` now rejects every token
- Upgraded rand to 0.10 in the benchmarks and applied the Cargo minor and patch updates
- Moved the Docker build images to Rust 1.100 (uuid 1.30 needs 1.89) and fixed new clippy and rustls deprecation warnings

## 2026-12-26

- Upgraded TypeScript client dependencies to clear npm advisories, including `@grpc/grpc-js` and `protobufjs`; moved to testcontainers 12 and removed the unused `grpc-tools`
- Regenerated the TypeScript gRPC stubs with ts-proto 2.25
- Updated GitHub Actions to current major versions, moved CI to Node 26 and pinned ruff to 0.17.8 in CI and pre-commit
- Added the gateway unit tests (`cargo test -p fdb-gateway --lib`) to CI
- Added Dependabot for GitHub Actions, Cargo, npm and pip with grouped minor and patch updates
- Split the README into a short overview plus per-package READMEs and `docs/` pages for configuration, operations, development and the roadmap
- Updated AGENTS.md with the full list of gateway environment variables, corrected proto stub guidance, and verification and safety notes
- Added a GitHub Pages landing page in `site/` with a deploy workflow
- Ignored `node_modules/` and `.env.*` files
- Licensed the project under the GNU General Public License v3.0 or later

## 2026-12-18

- Ignored Terraform state and variable files, which can contain secrets

## 2026-12-02

- Added an optional soft concurrency limit (`MAX_CONCURRENT_RPCS`) that rejects RPCs beyond the cap with `RESOURCE_EXHAUSTED`
- Added `fdb_gateway_rpc_in_flight` and `fdb_gateway_rpc_concurrency_rejected_total` metrics

## 2026-04-27

- Added custom encoders for `Key` and `Value` in all clients so application types can be stored without a separate serialization step

## 2026-04-22

- Added transaction options on `BeginTransaction` (17 FDB option flags such as `causal_read_risky`, `priority_batch` and `tags`) across all three clients
- Added logging
- Updated the README for Jaeger-by-default and the Explorer UI, and expanded the roadmap

## 2026-04-18

- Added the Gateway Explorer, a static HTML page for calling every RPC over HTTP+JSON, with CORS support on the HTTP+JSON listener
- Exposed the HTTP+JSON gateway on port 8080 in Docker Compose

## 2026-04-17

- Added gRPC-Web on the gRPC port and optional HTTP+JSON transcoding (`HTTP_ADDR`) with Server-Sent Events for streaming RPCs
- Added tenant RBAC through a `tenants` JWT claim
- Fixed security gaps: transactions are now restricted to the principal that opened them, `ExecutePipeline` checks tenant access, and `JWT_AUDIENCE` / `JWT_ISSUER` are validated when set
- Added structured access logs for every RPC under the `fdb_gateway::access` target
- Made Jaeger run by default with gateway tracing wired up, and stopped OTLP export errors when no endpoint is set
- Added Grafana panels for every gateway metric, including the circuit breaker

## 2026-04-15

- Added mTLS: the gateway can require client certificates signed by `TLS_CLIENT_CA_FILE`, with matching Rust client and CLI support
- Added a sliding-window circuit breaker that returns `UNAVAILABLE` during FDB brownouts
- Added gzip/zstd gRPC message compression on the server and all clients
- Added the `status` CLI command and a `scan` alias for `get-range`
- Fixed flaky tests caused by random keys starting with `\xFF`

## 2026-04-14

- Added graceful shutdown that drains in-flight RPCs and rolls back open transactions
- Fixed TypeScript tenant tests under testcontainers

## 2026-04-13

- Added `GetReadVersion` / `SetReadVersion` RPCs for pinning transactions to a shared snapshot
- Added the committed versionstamp to commit and pipeline commit results
- Added a streaming `Watch` RPC for key-change notifications
- Added FDB tenant support through `tenant_name` on `BeginTransaction`
- Added AGENTS.md with build, test and lint guidance for coding agents, merging in the former CLAUDE.md
- Added `.dockerignore`

## 2026-04-12

- Added `GetMappedRange` for server-side secondary-index lookups in one round-trip
- Added 12 atomic mutations through a `Mutate` RPC and pipeline command
- Documented delete, clear range, range-prefix scans, ping and the `/fdb-status` command, and expanded the roadmap

## 2026-04-11

- Added snapshot reads as an optional per-call flag on get and range reads
- Added per-transaction metrics returned from `commit()` (keys read, written and deleted, range results, commit latency, conflict retries)
- Added `get_range_prefix`, `clear_range` and `clear_range_prefix` to all clients
- Fixed the Python `transactional()` decorator committing a second time after a retry

## 2026-04-10

- Added keyspace prefix support to all three clients

## 2026-04-08

- Added distributed tracing with W3C `traceparent` propagation and OpenTelemetry spans
- Added a 5.5-second idle-transaction reaper with a `fdb_gateway_transactions_reaped_total` metric
- Added a roadmap to the README

## 2026-04-06

- Added the GitHub Actions CI workflow with lint, Docker image build, and Rust, Python and TypeScript test jobs
- Fixed CI lint and Docker builds for the new `bench` workspace member
- Expanded the Python pipeline example in the README

## 2026-04-05

- Added the TypeScript/Node.js client with transactions, range scans, pipelines and TLS/JWT support
- Added FDB tuple encoding to the Rust client (`Key::from_tuple`)
- Added the `bench` crate with Rust write and ping benchmarks
- Added rustdoc, TSDoc, TypeDoc and Sphinx documentation tooling
- Added ESLint and Prettier pre-commit hooks for the TypeScript client
- Documented the concurrency model and throughput tuning

## 2026-04-04

- Added the Rust client crate (sync and async) and the `fdb-gateway-cli` tool
- Added the `ExecutePipeline` RPC for single-round-trip transactions
- Added opt-in TLS and HS256 JWT authentication, with dev cert and token scripts
- Added `/healthz/live` and `/healthz/ready` endpoints to the gateway and status exporter
- Added a Terraform module that deploys the stack to AWS EKS
- Added the `/fdb-status` Claude Code command for cluster health reports

## 2026-04-03

- Added a key-prefix write heatmap metric and Grafana panel, plus a Python ping benchmark
- Added a `--value-size` benchmark flag and the FDB status JSON reference in `docs/`

## 2026-04-02

- Added the gateway Grafana dashboard and a Python write benchmark, and fixed the Grafana datasource UID

## 2026-04-01

- Added Prometheus and Grafana to the Compose stack and expanded the status exporter's FDB metrics
- Moved Rust integration tests into Docker

## 2026-03-31

- Released the initial Rust/tonic gRPC gateway for FoundationDB with sync and async Python clients
