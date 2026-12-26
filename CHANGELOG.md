# Changelog

Changes by date, generated from the git history by `scripts/changelog.sh`.

## 2026-12-18

- Ignore Terraform state and variable files (f966059)

## 2026-12-02

- Commit pending work in progress (3e3fa9c)

## 2026-04-27

- feat: add custom encoder facility to Key and Value in all client libraries (6c98367)

## 2026-04-22

- feat: transaction options via BeginTransaction (501926d)
- docs: update README for Jaeger-by-default, Explorer UI, and expanded roadmap (7f520c2)
- add logging (8412748)

## 2026-04-18

- feat: expose HTTP+JSON gateway on port 8080 in docker compose (d8ece2e)
- feat: add FDB Gateway Explorer static UI + CORS support (d666797)

## 2026-04-17

- feat: run Jaeger by default and wire gateway tracing (cbe0fe6)
- fix(otel): silence BatchSpanProcessor export errors when OTLP not configured (ba4b1b8)
- feat(grafana): add panels for all missing metrics (cc30609)
- docs: update README for gRPC-Web and HTTP+JSON transcoding (326aa71)
- feat: gRPC-Web support and HTTP+JSON transcoding (741a2af)
- feat: structured access logs for every RPC (178079a)
- fix(security): enforce transaction ownership and JWT audience/issuer validation (319bff7)
- feat: tenant RBAC via JWT tenants claim (6427dc4)

## 2026-04-15

- feat(cli): add status command, scan alias, and CLI reference docs (7e5f92e)
- docs+test: add compression to feature list; add large-value compression tests (668e579)
- feat: add gzip/zstd gRPC message compression (68a0048)
- docs: add Operations section and fix client integration test compile error (5004b0c)
- Add sliding-window circuit breaker for FDB brownout protection (212c515)
- Add mTLS: clients present certificates validated against a CA (3001601)

## 2026-04-14

- Fix TypeScript tenant tests: use container ID for docker exec in testcontainers environment (f671f00)
- Update README: add read-version pinning examples and mark completed roadmap items (cb76833)
- Add graceful shutdown: drain in-flight RPCs and roll back open transactions (75c3d33)

## 2026-04-13

- Add GetReadVersion / SetReadVersion RPCs for snapshot pinning (ca415fa)
- Add versionstamp support to pipeline Commit (64632f0)
- remove CLAUDE.md (357c12c)
- Merge CLAUDE.md into AGENTS.md; replace CLAUDE.md with redirect (0a56246)
- Add AGENTS.md: build, test, lint, CI, and gotchas for AI agents (539fd3d)
- docs: document versionstamp in TransactionMetrics and mark roadmap item done (e40886b)
- Return committed versionstamp from Commit RPC across all clients (a54c85a)
- docs: document Watch key support in README for all three clients (ebdbb0c)
- Add Watch RPC: streaming key-change notifications via FDB watch API (7e53180)
- Update README: document tenant support, mark roadmap item done (153b3b6)
- Add FDB tenant support (tenant_name on BeginTransaction) (1391c5e)

## 2026-04-12

- README: expand roadmap with hot shard detection, observability, and ops items (6c2ecf0)
- README: document /fdb-status Claude slash command (822801a)
- README: document delete, clearRange, getRangePrefix, and ping across all clients (a6f6bff)
- Update README: document GetMappedRange for all three clients (477c9d8)
- Add GetMappedRange: server-side secondary index lookup in one round-trip (8e975be)
- Update README: document atomic mutations, mark roadmap item done (18d8db8)
- Add atomic mutations: 12 named ops across all three clients (301dd4a)

## 2026-04-11

- Add get_range_prefix, clear_range, and clear_range_prefix across all clients (2813370)
- Update README: document snapshot reads, metrics, mark roadmap items done (8e289d5)
- Add snapshot reads: optional per-call flag to skip conflict tracking (f2dc5ed)
- Add per-transaction metrics returned from commit() (0dd8f76)

## 2026-04-10

- Add keyspace prefix support to all three clients (79e2299)

## 2026-04-08

- Add distributed tracing: W3C traceparent + OpenTelemetry spans (bae30a4)
- Add transaction TTL reaper (5.5s) with metrics and tests (57803b8)
- Add Roadmap section to README (850c887)

## 2026-04-06

- Fix status-exporter Dockerfile: add bench/ to dep-cache and source layers (fa49144)
- Fix Python CI: generate proto stubs before pytest, silence Node 20 warnings (8d042ff)
- Fix Dockerfiles: copy bench/src/ in real-source layer (e9b7d19)
- Fix CI lint and docker build failures (832cb47)
- Expand Python pipeline example in README (fe669e5)
- Add GitHub Actions CI workflow (7396f68)

## 2026-04-05

- Document concurrency model and throughput tuning in README (fd42e21)
- Port Python benchmarks to Rust (bench crate) (13a119f)
- Add Sphinx docs Makefile for Python client and update README (ce0da54)
- Add documentation generation instructions and TypeDoc setup (1bee92c)
- Add ESLint + Prettier pre-commit hooks for TypeScript client (b482b47)
- Update README and rustdoc to use Key::from_tuple throughout (c822a52)
- Add FDB tuple layer encoding to Rust client via fdb_tuple (6c31ecb)
- Add TSDoc to TypeScript client (c4bd4af)
- Add rustdoc to fdb-gateway-client (98550f7)
- Update README with Python, Rust, and TypeScript client examples (753ed7f)
- Add TypeScript/Node.js client for fdb-gateway (37a4b64)

## 2026-04-04

- Add ExecutePipeline RPC for single-round-trip transactions (13cf252)
- Add fdb-gateway-cli: command-line tool for fdb-gateway (d8506b7)
- Add fdb-gateway-client Rust crate (sync + async) (e88740d)
- Bump status-exporter Dockerfile to rust:1.88 (fef8dee)
- Add liveness and readiness HTTP endpoints to gateway and status-exporter (e5e029d)
- Update README: document TLS, JWT auth, and missing env vars (170c69f)
- Remove .terraform cache from git, add to .gitignore (0afe1b8)
- Add infra/ Terraform module: fdb-gateway on EKS (31ce630)
- Add JWT authentication and TLS support to fdb-gateway (944a0ca)
- Add /fdb-status Claude skill for cluster health analysis (d74a61d)

## 2026-04-03

- Add key-bucket heatmap metric and ping benchmark (8e5e6e8)
- Add value-size flag to benchmark, add FDB status JSON docs (bdcc025)

## 2026-04-02

- Add gateway dashboard, write benchmark, fix Grafana datasource UID (87970d2)

## 2026-04-01

- Add Prometheus/Grafana, expand status-exporter metrics, fix Docker stack, run Rust tests in Docker (5f83083)

## 2026-03-31

- Initial commit: Rust/Python FDB gateway with Sphinx docs (828a770)
