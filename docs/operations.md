# Operations

[Back to README](../README.md)

## Health checks

The gateway exposes two HTTP health endpoints on `METRICS_ADDR` (default `0.0.0.0:9090`), the same address that serves Prometheus metrics:

| Path | Purpose |
|---|---|
| `/healthz/live` | Liveness — returns `200 OK` immediately while the process is running. |
| `/healthz/ready` | Readiness — attempts `GetReadVersion` against FDB; returns `200 OK` when reachable, `503` otherwise. |

```bash
curl -sf http://localhost:9090/healthz/live && echo ok
curl -sf http://localhost:9090/healthz/ready && echo ok
```

Kubernetes probe configuration:

```yaml
livenessProbe:
  httpGet:
    path: /healthz/live
    port: 9090
readinessProbe:
  httpGet:
    path: /healthz/ready
    port: 9090
  failureThreshold: 3
  periodSeconds: 10
```

## Graceful shutdown

The gateway handles `SIGTERM` and `SIGINT` with a two-phase shutdown:

1. **Stop accepting new RPCs** — the gRPC server stops accepting new connections immediately.
2. **Drain in-flight RPCs** — waits for all executing handlers to complete.
3. **Roll back open transactions** — any server-side FDB transaction still open is dropped (FDB C client aborts it automatically).
4. **Flush OTel spans** — the OTLP batch exporter flushes buffered spans before exit.

The metrics/health HTTP server shuts down after the gRPC drain completes. A `docker stop` or Kubernetes rolling restart will not silently discard committed work.

## Distributed tracing (OpenTelemetry)

The gateway propagates W3C `traceparent` headers through gRPC metadata and exports spans via OTLP gRPC. Tracing is optional — if the OTLP endpoint is unreachable at startup, the gateway logs a warning and continues without distributed tracing.

**Jaeger runs by default** with every `docker compose up`. Open the Jaeger UI at `http://localhost:16686` to explore traces — no extra flags needed.

```bash
docker compose up
# Jaeger UI: http://localhost:16686
# Grafana (with Jaeger datasource pre-wired): http://localhost:3000
```

To disable tracing entirely, set `OTEL_SDK_DISABLED=true` in the gateway service environment.

For a custom collector, override the endpoint:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://my-collector:4317
OTEL_SERVICE_NAME=fdb-gateway
```

## Compression

The gateway accepts and sends compressed gRPC messages using gzip and zstd. Compression is negotiated automatically at the HTTP/2 layer — no configuration required.

**How it works:**

- The server accepts compressed requests from any client that sends them (gzip or zstd).
- The server compresses responses when the client advertises it can accept compression via the `grpc-accept-encoding` request header.
- The Rust client sends requests compressed with gzip and accepts both gzip and zstd responses.
- The Python and TypeScript clients request gzip compression channel-wide.

Compression is most effective for large values (multi-KB blobs, serialised protobuf, JSON payloads). For small keys and values the overhead may outweigh the savings.

## Prometheus metrics

All metrics are served at `http://<METRICS_ADDR>/metrics` (default `http://localhost:9090/metrics`).

| Metric | Type | Labels | Description |
|---|---|---|---|
| `fdb_gateway_rpc_duration_seconds` | Histogram | `method`, `status` | gRPC handler latency. Buckets: 0.1ms–1s. |
| `fdb_gateway_active_transactions` | Gauge | — | Server-side transactions currently open. |
| `fdb_gateway_fdb_errors_total` | Counter | `method` | FoundationDB errors by RPC method. |
| `fdb_gateway_keys_read_total` | Counter | — | Keys fetched via `Get`. |
| `fdb_gateway_keys_written_total` | Counter | — | Key-value pairs written via `Set`. |
| `fdb_gateway_keys_deleted_total` | Counter | — | Keys deleted via `Delete`. |
| `fdb_gateway_range_pages_total` | Counter | — | Stream pages sent by `GetRange`. |
| `fdb_gateway_range_results_total` | Counter | — | Key-value pairs yielded by `GetRange`. |
| `fdb_gateway_key_writes_total` | Counter | `bucket` | Writes by 2-byte key-prefix bucket (hex). Used for heatmap dashboards. |
| `fdb_gateway_transactions_reaped_total` | Counter | — | Transactions expired by the TTL reaper (idle > 5.5 s). |
| `fdb_gateway_watches_fired_total` | Counter | — | Key-change events delivered to `Watch` stream clients. |
| `fdb_gateway_circuit_breaker_state` | Gauge | — | Circuit breaker state: 0 = closed, 1 = half-open, 2 = open. |
| `fdb_gateway_circuit_breaker_rejections_total` | Counter | — | Requests rejected while the circuit is open. |
| `fdb_gateway_circuit_breaker_trips_total` | Counter | — | Times the circuit has tripped to open. |
| `fdb_gateway_rpc_in_flight` | Gauge | — | RPCs currently executing (streams count until they end). |
| `fdb_gateway_rpc_concurrency_rejected_total` | Counter | — | RPCs rejected because all `MAX_CONCURRENT_RPCS` slots were in use. |

## Concurrency and throughput

### Threading model

`#[tokio::main]` uses the default multi-thread scheduler: **one worker thread per logical CPU**. This can be overridden at runtime without code changes:

```bash
TOKIO_WORKER_THREADS=16 fdb-gateway
```

Because almost all work is I/O-bound (waiting on FDB), the default is usually sufficient. The real ceiling is the FDB network thread (see below).

### Bottlenecks

| Layer | Behaviour | How to address |
|---|---|---|
| **FDB network thread** | The FDB C library runs a **single** background thread per process regardless of Tokio thread count. All `get`, `set`, `commit` calls funnel through it. This is the dominant bottleneck under heavy write load. | Run multiple gateway instances behind a load balancer — each process gets its own FDB network thread. |
| **HTTP/2 flow-control windows** | tonic defaults to 65,535-byte initial window sizes. Under many concurrent small RPCs these windows stay open, but bulk workloads can stall. | Raise `initial_stream_window_size` / `initial_connection_window_size` on `Server::builder()` (e.g. 4 MB / 16 MB). |
| **Pipeline vs stateful API** | Each stateful RPC (`Begin`, `Get`, `Set`, `Commit`) is a separate round-trip. | Use `ExecutePipeline` to collapse a full transaction into one RPC — the single highest-impact change available without server modification. |
| **Active transaction map** | Open transactions live in a `DashMap` until commit/rollback. | A TTL reaper rolls back transactions idle for more than 5.5 s (`fdb_gateway_transactions_reaped_total`). |
| **Request concurrency limit** | Unlimited by default — all incoming RPCs are dispatched immediately. | Set `MAX_CONCURRENT_RPCS` to reject excess RPCs with `RESOURCE_EXHAUSTED`. |

### Tuning the HTTP/2 windows

The gateway uses tonic's defaults. To raise them, extend the `Server::builder()` chain in `src/main.rs`:

```rust
tonic::transport::Server::builder()
    .initial_stream_window_size(4 * 1024 * 1024)       // 4 MB per stream
    .initial_connection_window_size(16 * 1024 * 1024)   // 16 MB per connection
    .add_service(...)
```

### Scaling out

Because each gateway process owns one FDB network thread, the simplest way to multiply throughput is to run several gateway instances and load-balance gRPC connections across them. All state (FDB transactions) lives on the server that opened it — clients must send follow-up RPCs to the same instance for the lifetime of a transaction. Stateless pipeline RPCs (`ExecutePipeline`) can be freely spread across instances.

## Benchmarks

Two benchmark binaries are in the `bench/` crate. Build with `cargo build -p fdb-gateway-bench --release` or run directly with `cargo run`.

**Write benchmark** — concurrent workers, each writing batches of UUID keys with random values:

```bash
cargo run -p fdb-gateway-bench --release --bin fdb-gateway-bench-write -- \
  --workers 20 --duration 30 --batch-size 10 --value-size 1024

# Options:
#   --address   http://localhost:50051  Gateway gRPC address (env: FDB_GATEWAY_ADDR)
#   --workers   10                      Concurrent worker tasks
#   --duration  30.0                    Seconds to run
#   --batch-size 10                     Key-value pairs per transaction
#   --value-size 1024                   Value size in bytes
```

**Ping benchmark** — concurrent workers sending Ping RPCs as fast as possible:

```bash
cargo run -p fdb-gateway-bench --release --bin fdb-gateway-bench-ping -- \
  --workers 20 --duration 30

# Options:
#   --address   http://localhost:50051  Gateway gRPC address (env: FDB_GATEWAY_ADDR)
#   --workers   10                      Concurrent worker tasks
#   --duration  30.0                    Seconds to run
```

Both benchmarks report throughput and a latency summary table (mean, p50, p95, p99, max).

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

## Claude command: `/fdb-status`

The project ships a custom Claude Code slash command that fetches the live cluster status JSON and produces a structured health report directly in your conversation.

**Usage** — in any Claude Code session with this repo as the working directory:

```
/fdb-status
```

**What it does:**

1. Runs `docker compose exec fdb fdbcli --exec "status json"` to fetch the live cluster status.
2. Evaluates seven signal areas in priority order: reachability, fault tolerance, data health, latency, transaction conflict rate, QoS / ratekeeper throttling, and per-process health (CPU, disk, memory, data lag).
3. Assigns each triggered condition a severity: **CRITICAL**, **WARNING**, or **INFO**.
4. Determines an overall status: **HEALTHY**, **DEGRADED**, or **CRITICAL**.
5. Maps every issue to a concrete remediation step.

**Example output:**

```
## FDB Cluster Health Report

**Status:** HEALTHY

### Issues
None

### Remediation
None required

### Key Metrics
| Metric                        | Value                              |
|-------------------------------|------------------------------------|
| Database available            | true                               |
| Database healthy              | true                               |
| Fault tolerance (availability)| 0 zone failures                    |
| Fault tolerance (data)        | 0 zone failures                    |
| Commit latency                | 1.23 ms                            |
| Read latency                  | 0.45 ms                            |
| Transaction start latency     | 0.12 ms                            |
| Transaction rate              | 42/s started, 40/s committed, 0/s conflicted |
| Conflict rate                 | 0.0%                               |
| Data state                    | healthy                            |
| Data moving                   | 0.0 MB in flight                   |
| Degraded processes            | 0                                  |
| Processes                     | 1 total                            |
| TPS limit (ratekeeper)        | 1000000                            |
| Performance limited by        | workload                           |
| Min storage free space        | 45.2 GB                            |
| Min log free space            | 45.2 GB                            |
```

The command definition lives in `.claude/commands/fdb-status.md`. It requires the compose stack to be running (`docker compose up`). See `docs/fdb-status-json.md` for the full schema of the FDB status JSON document.
