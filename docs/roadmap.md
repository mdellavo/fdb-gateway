# Roadmap

[Back to README](../README.md)

## Transactions & API
- [x] **Watch keys** — streaming RPC that resolves when a watched key changes, eliminating polling
- [x] **Atomic mutations** — 12 named ops (`add`, `bit_and/or/xor`, `compare_and_clear`, `set_versionstamped_key/value`, etc.) via a `Mutate` RPC and pipeline command
- [x] **Snapshot reads** — optional flag on `Get`/`GetRange` to skip conflict tracking for read-heavy workloads
- [x] **Mapped-range scans** — `GetMappedRange` RPC exposes FDB 7.1+ `fdb_transaction_get_mapped_range` for server-side secondary-index lookups in one round-trip
- [x] **Tenant support** — FDB 7.1+ tenant field on `BeginTransaction` to partition the keyspace per tenant
- [x] **Versionstamp read** — `commit()` returns the 10-byte committed versionstamp (8-byte version + 2-byte batch order); `None`/`null` for read-only transactions; enables building monotonic event cursors
- [x] **Read-version pinning** — `SetReadVersion` / `GetReadVersion` RPCs to share a consistent snapshot across multiple gateway transactions
- [x] **Transaction options** — pass FDB transaction option flags (`causal_read_risky`, `read_your_writes_disable`, `priority_batch`, `timeout_ms`, `tags`, and 13 others) via `BeginTransaction` for fine-grained latency / consistency trade-offs; supported on all three clients
- [ ] **Key selectors** — expose FDB key selectors (`last_less_than`, `first_greater_or_equal`, etc.) on `GetRange` for precise range boundary control without application-side key arithmetic
- [ ] **Conflict range inspection** — `GetReadConflictRange` / `GetWriteConflictRange` RPCs so clients can introspect which keys a transaction has tracked; useful for debugging retry storms
- [ ] **Estimated range size** — `GetEstimatedRangeSizeBytes` RPC to estimate storage footprint for a key range, enabling application-level sharding and split decisions
- [ ] **Cursor-based pagination** — stateless page-token alternative to streaming `GetRange` for clients that need resumable, non-streaming pagination

## Observability
- [x] **Distributed tracing** — propagate W3C `traceparent` through gRPC metadata; emit OpenTelemetry spans; Jaeger starts by default with `docker compose up`
- [x] **Per-transaction metrics** — read/write counts, conflict retries, and commit latency returned by `commit()`
- [x] **Structured access logs** — log each RPC with transaction ID, key count, latency, and outcome
- [ ] **Per-key-range access counters** — track read and write frequency per configurable key prefix bucket; expose as Prometheus metrics for identifying access hotspots before they saturate a shard
- [ ] **Hot shard detection** — detect storage shards with disproportionate read or write traffic by correlating gateway access counters with `fdb-status-exporter` per-process `query_queue_max` and `run_loop_busy` metrics; emit a warning log and a `fdb_gateway_hot_shard_detected` Prometheus gauge when a shard exceeds configurable thresholds
- [ ] **Hot shard remediation hints** — when a hot shard is detected, emit structured log events with the offending key prefix and a suggested mitigation strategy (key scatter via hash prefix, workload-based split hint for FDB operators, or read fan-out via replica reads)
- [ ] **Key access heatmap endpoint** — `GET /metrics/hotkeys` HTTP endpoint that returns the top-N most-accessed key prefixes (reads and writes separately) over a rolling 60-second window; useful for diagnosing hot spots without a full distributed tracing setup
- [ ] **OpenTelemetry metrics export** — emit gateway metrics via OTLP in addition to Prometheus, enabling native Grafana Alloy / OpenTelemetry Collector pipelines without a Prometheus scrape config
- [ ] **Trace sampling configuration** — environment variables (`OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`) to configure head-based sampling rate; default to always-on in dev and ratio-based in production

## Reliability & Operations
- [x] **Transaction TTL reaper** — background task to expire and roll back transactions idle for more than 5.5 seconds, bounding `DashMap` memory growth
- [x] **Graceful shutdown** — drain in-flight RPCs and roll back open transactions before process exit
- [x] **Circuit breaker** — trip to an open state when FDB error rates exceed a threshold; return `UNAVAILABLE` immediately rather than queuing RPCs that will time out, preventing cascade overload during FDB brownouts
- [ ] **Rate limiting** — per-client / per-JWT-subject token-bucket rate limiting via Tower middleware
- [ ] **Write-path health check** — extend `/healthz/ready` to verify the write path, not just read version
- [ ] **Adaptive back-pressure** — monitor `cluster.qos.worst_queue_bytes_storage_server` via the status exporter and automatically apply per-client write throttling at the gateway before FDB's ratekeeper is forced to reject transactions
- [ ] **Configurable transaction TTL** — make the 5.5-second idle transaction timeout configurable via `TRANSACTION_TTL_SECS`; allow per-tenant overrides for workloads with legitimately long read phases
- [x] **Soft concurrency limit** — configurable max in-flight RPCs (`MAX_CONCURRENT_RPCS`) before the gateway returns `RESOURCE_EXHAUSTED`, providing explicit backpressure without relying on OS-level TCP queuing

## Security
- [x] **mTLS** — mutual TLS so clients present certificates validated against a CA
- [x] **RBAC** — `tenants` JWT claim maps tokens to allowed FDB tenants; enforced at `BeginTransaction`, `ExecutePipeline`, and `Watch`
- [x] **Transaction ownership** — data-plane RPCs (`Get`, `Set`, `Commit`, `Rollback`, etc.) enforce that the caller's JWT `sub` matches the principal that opened the transaction, preventing cross-principal transaction hijacking
- [x] **JWT audience/issuer validation** — optional `JWT_AUDIENCE` and `JWT_ISSUER` env vars reject tokens minted for other services sharing the same secret
- [ ] **RS256 / JWKS endpoint** — accept RS256-signed JWTs and validate public keys against a configurable `JWKS_URL`, enabling plug-in integration with Auth0, Keycloak, and other OAuth2/OIDC providers without sharing a symmetric secret
- [ ] **Value encryption** — transparent AES-256-GCM encryption of values at the gateway layer; keys never hit FDB in plaintext
- [ ] **Audit log** — append-only log of every write and delete with timestamp, JWT subject, key, and operation; supports compliance requirements without FDB-level auditing
- [ ] **IP allowlist** — optional `ALLOWED_CIDR` environment variable to restrict client connections to a configurable address range at the gateway layer

## Developer Experience
- [x] **gRPC-Web / HTTP+JSON transcoding** — gRPC-Web on the existing port; HTTP+JSON on configurable `HTTP_ADDR` with SSE for streaming, JWT, TLS, and mTLS; enabled by default on port 8080 in the Compose stack
- [x] **Gateway Explorer UI** — zero-dependency static HTML page (`examples/explorer/`) to call every method interactively via the HTTP+JSON endpoint; CORS headers allow opening from `file://`
- [x] **Compression** — gRPC message compression (`gzip`/`zstd`) for large-value workloads via tonic `CompressionEncoding`
- [x] **CLI tool** — a `fdb-gateway-cli` binary wrapping common operations (get, set, scan, delete, ping, status) for use in scripts and CI without writing code
- [ ] **Additional language SDKs** — Go, Java, Ruby clients following the existing pattern
- [ ] **Schema registry** — optional key-to-protobuf-schema mapping stored in a reserved FDB keyspace; gateway validates and decodes values on read for debugging and introspection
- [ ] **OpenAPI / Swagger spec** — auto-generate an OpenAPI 3.1 spec from the proto definitions for the HTTP+JSON endpoint, enabling client generation, interactive docs, and `curl` snippet export
- [ ] **Explorer persistence** — save/load Explorer session state (server address, JWT, last operation, recent responses) to/from `localStorage` so settings survive page reloads
- [ ] **grpcurl / grpc-client-cli integration guide** — document common grpcurl one-liners for every RPC with reflection enabled, so operators can inspect the live gateway without installing the CLI tool
