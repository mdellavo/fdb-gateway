# Configuration, security and protocols

[Back to README](../README.md)

## Environment variables (gateway)

| Variable | Default | Description |
|---|---|---|
| `FDB_CLUSTER_FILE` | `/etc/foundationdb/fdb.cluster` | Path to FDB cluster file |
| `LISTEN_ADDR` | `0.0.0.0:50051` | gRPC listen address |
| `METRICS_ADDR` | `0.0.0.0:9090` | Prometheus `/metrics` HTTP listen address |
| `TLS_CERT_FILE` | _(unset)_ | Path to TLS certificate PEM. Must be set together with `TLS_KEY_FILE` to enable TLS. |
| `TLS_KEY_FILE` | _(unset)_ | Path to TLS private key PEM. |
| `TLS_CLIENT_CA_FILE` | _(unset)_ | Path to PEM CA that client certificates must be signed by. Requires `TLS_CERT_FILE`/`TLS_KEY_FILE`. When set, mTLS is enforced — clients that do not present a valid cert are rejected. |
| `JWT_SECRET` | _(unset)_ | HS256 signing secret. When set, every gRPC call must carry `Authorization: Bearer <token>`. |
| `JWT_AUDIENCE` | _(unset)_ | Expected `aud` claim. When set, tokens that do not include this audience are rejected. |
| `JWT_ISSUER` | _(unset)_ | Expected `iss` claim. When set, tokens from a different issuer are rejected. |
| `CB_ERROR_THRESHOLD` | `5` | FDB errors within the rolling window before the circuit trips to open. |
| `CB_WINDOW_SECS` | `10` | Duration of the rolling error window in seconds. |
| `CB_OPEN_SECS` | `30` | Seconds to stay open before probing (transitioning to half-open). |
| `RUST_LOG` | `info` | Log level (`trace`, `debug`, `info`, `warn`, `error`). Access log events use target `fdb_gateway::access` and can be filtered independently — e.g. `RUST_LOG=warn,fdb_gateway::access=info` to suppress all other output. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | OpenTelemetry OTLP gRPC endpoint. Set to `http://jaeger:4317` when using the tracing Compose profile. |
| `OTEL_SERVICE_NAME` | `fdb-gateway` | Service name reported in distributed traces. |
| `OTEL_SDK_DISABLED` | `false` | Set `true` to disable distributed tracing entirely. |
| `MAX_CONCURRENT_RPCS` | `0` | Soft cap on in-flight RPCs. `0` = unlimited; when positive, new RPCs beyond the cap fail with `RESOURCE_EXHAUSTED` (a streaming RPC holds a slot for the life of the stream). |
| `HTTP_ADDR` | _(unset)_ | When set (e.g. `0.0.0.0:8080`), starts the HTTP+JSON transcoding server on this address. Reads the same `TLS_CERT_FILE`/`TLS_KEY_FILE`/`TLS_CLIENT_CA_FILE` env vars for TLS/mTLS. Leave unset to disable. |

## Access logs

Every RPC emits a structured `tracing::info!` event on completion with target `fdb_gateway::access`. The event includes:

| Field | Description |
|---|---|
| `method` | RPC name (`get`, `set`, `commit`, `get_range`, …) |
| `transaction_id` | UUID of the FDB transaction (`""` for stateless RPCs) |
| `keys_count` | Number of keys in the request (0 for range/pipeline/lifecycle RPCs) |
| `tenant` | FDB tenant name (`""` for the root keyspace) |
| `sub` | JWT `sub` claim of the caller (`"-"` when auth is disabled or the token has no `sub`) |
| `peer` | Client IP and port (`"-"` when ConnectInfo is not available) |
| `latency_ms` | End-to-end handler latency in milliseconds |
| `ok` | `true` on success, `false` on any gRPC error |
| `status_code` | `"ok"` on success, gRPC status description on error (e.g. `"not found"`) |

Example log line (default text format):
```
2025-01-01T00:00:00Z  INFO fdb_gateway::access: method="get" transaction_id="abc-123" keys_count=2 tenant="myapp" sub="alice" peer="-" latency_ms=0.82 ok=true status_code="ok"
```

To see only access logs (suppress all other output):
```bash
RUST_LOG=warn,fdb_gateway::access=info cargo run
```

To include access logs alongside normal gateway output:
```bash
RUST_LOG=info cargo run  # access logs included at INFO level
```

## TLS and mTLS

TLS is opt-in. Set both `TLS_CERT_FILE` and `TLS_KEY_FILE` to enable it; omit both for plaintext. Setting only one is an error.

The server uses rustls, which requires certificates to include a Subject Alternative Name (SAN). Generate self-signed dev certs with the included script:

```bash
bash scripts/gen-dev-certs.sh
# writes certs/ca.crt, certs/server.crt, certs/server.key,
#        certs/client.crt, certs/client.key  (certs/ is gitignored)
```

**One-way TLS** — server authenticates to client:

```bash
TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key cargo run
```

**Mutual TLS (mTLS)** — server also requires clients to present a certificate signed by a trusted CA:

```bash
TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key \
TLS_CLIENT_CA_FILE=certs/ca.crt cargo run
```

When `TLS_CLIENT_CA_FILE` is set, the server rejects any connection that does not present a valid client certificate.

Connect from the clients (one-way TLS):

```python
# Python
import grpc
from fdb_gateway import FdbGatewayClient
creds = grpc.ssl_channel_credentials(open("certs/ca.crt", "rb").read())
with FdbGatewayClient("localhost:50051", credentials=creds) as client: ...
```

```typescript
// TypeScript
import { FdbGatewayClient } from "fdb-gateway-client";
import * as fs from "fs";
const client = FdbGatewayClient.connect("localhost:50051", { tlsCa: fs.readFileSync("certs/ca.crt") });
```

```rust
// Rust
let client = AsyncFdbGatewayClient::connect_tls("https://localhost:50051", include_bytes!("../../certs/ca.crt")).await?;
```

Connect with mTLS (Rust client and CLI):

```rust
// Rust — present client cert + key alongside the CA
let client = AsyncFdbGatewayClient::connect_mtls(
    "https://localhost:50051",
    include_bytes!("../../certs/ca.crt"),
    include_bytes!("../../certs/client.crt"),
    include_bytes!("../../certs/client.key"),
).await?;
```

```bash
# CLI
fdb-gateway-cli \
  --tls-ca certs/ca.crt \
  --tls-cert certs/client.crt \
  --tls-key certs/client.key \
  ping
# or via environment variables:
# FDB_GATEWAY_CA=certs/ca.crt FDB_GATEWAY_CERT=certs/client.crt FDB_GATEWAY_KEY=certs/client.key
```

## JWT authentication

JWT auth is opt-in. Set `JWT_SECRET` to enable it; leave it unset to allow unauthenticated access. When enabled, every gRPC call must include an `Authorization: Bearer <token>` metadata header. Tokens are validated as HS256 JWTs with expiry (`exp`) checked on every request.

For defence-in-depth, also set `JWT_AUDIENCE` and `JWT_ISSUER` to reject tokens minted for other services that happen to share the same secret:

```bash
JWT_SECRET=mysecret JWT_AUDIENCE=fdb-gateway JWT_ISSUER=https://auth.example.com cargo run
```

Tokens that do not carry the expected `aud` or `iss` claims are rejected with `UNAUTHENTICATED`.

Generate a dev token:

```bash
pip install PyJWT  # or: pip install -e 'python-client[dev]'
JWT_SECRET=mysecret python scripts/gen-dev-token.py
JWT_SECRET=mysecret python scripts/gen-dev-token.py --ttl 86400 --sub alice
```

Start the gateway with auth enabled:

```bash
JWT_SECRET=mysecret cargo run
```

Pass the token from the clients:

```python
# Python (sync and async use the same kwargs)
with FdbGatewayClient("localhost:50051", token="<jwt>") as client: ...
# TLS + JWT
with FdbGatewayClient("localhost:50051", credentials=creds, token="<jwt>") as client: ...
```

```typescript
// TypeScript
const client = FdbGatewayClient.connect("localhost:50051", { token: "<jwt>" });
// TLS + JWT
const client = FdbGatewayClient.connect("localhost:50051", { tlsCa: fs.readFileSync("certs/ca.crt"), token: "<jwt>" });
```

```rust
// Rust
let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?.with_token("<jwt>");
// TLS + JWT
let client = AsyncFdbGatewayClient::connect_tls("https://localhost:50051", ca_pem).await?.with_token("<jwt>");
```

## Tenant RBAC

When JWT auth is enabled, you can restrict a token to a subset of tenants by including a `tenants` claim in the payload.

| `tenants` claim | Root keyspace | Named tenant `"alice"` |
|---|---|---|
| Absent (omitted) | ✅ | ✅ — backward compat; no restriction |
| `["alice"]` | ❌ | ✅ |
| `["", "alice"]` | ✅ — `""` = root | ✅ |
| `[]` | ❌ | ❌ — no access at all |

The tenant check runs at `BeginTransaction`, `ExecutePipeline`, and `Watch`. All subsequent data-plane RPCs (`Get`, `Set`, `Commit`, `Rollback`, `GetRange`, …) additionally enforce **transaction ownership**: a request is rejected unless its JWT `sub` matches the `sub` of the token that opened the transaction. This prevents one authenticated principal from reading, writing, or committing another principal's in-flight transaction. Violations return gRPC status `PERMISSION_DENIED`.

**Example token payloads:**

```json
// Unrestricted admin token (no tenants claim)
{ "sub": "admin", "exp": 9999999999 }

// Token scoped to a single tenant
{ "sub": "alice-service", "exp": 9999999999, "tenants": ["alice"] }

// Token allowed to use root keyspace + one named tenant
{ "sub": "legacy", "exp": 9999999999, "tenants": ["", "alice"] }
```

Generate a scoped dev token:

```bash
JWT_SECRET=mysecret python scripts/gen-dev-token.py --sub alice-service \
  --extra '{"tenants": ["alice"]}'
```

## gRPC-Web

The gateway speaks native gRPC (HTTP/2 + binary protobuf) **and** [gRPC-Web](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md) on the same port (`LISTEN_ADDR`). gRPC-Web is the binary-framed variant that works over HTTP/1.1 and through HTTP proxies that don't support HTTP/2.

Browser clients and environments that terminate HTTP/2 at a load balancer can connect without any proxy or translation layer.

All 15 RPCs are supported, including the three server-streaming ones (`GetRange`, `GetMappedRange`, `Watch`). JWT authentication, TLS, and mTLS all apply identically.

## HTTP+JSON transcoding

When `HTTP_ADDR` is set, the gateway starts a second listener that exposes every RPC as a plain JSON endpoint — no protobuf library needed. This is useful for quick scripting, CLI tools, and environments where gRPC tooling is unavailable.

**URL convention** — `POST /fdb_gateway.v1.FdbGateway/<MethodName>`

**Request**: `Content-Type: application/json`  
**Response**: JSON-encoded protobuf response (proto3 JSON mapping — bytes are base64url, enums are strings)  
**Errors**: JSON body `{"code": <int>, "message": "..."}` with an appropriate HTTP status code

**Streaming RPCs** (`GetRange`, `GetMappedRange`, `Watch`): add `Accept: text/event-stream` to receive responses as [Server-Sent Events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events). Each page/event is a `data:` line with a JSON-encoded protobuf message.

### Smoke test (no auth)

```bash
HTTP_ADDR=0.0.0.0:8080 cargo run &

# Ping
curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" -d '{"sentAt": 0}' | jq .

# Transaction lifecycle
TXN=$(curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/BeginTransaction \
  -H "Content-Type: application/json" -d '{"tenantName": ""}' | jq -r .transactionId)

curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Set \
  -H "Content-Type: application/json" \
  -d "{\"transactionId\": \"$TXN\", \"entries\": [{\"key\": {\"packed\": \"\"}, \"value\": \"aGVsbG8=\"}]}"

curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Commit \
  -H "Content-Type: application/json" -d "{\"transactionId\": \"$TXN\"}" | jq .
```

### With JWT

```bash
JWT_SECRET=mysecret HTTP_ADDR=0.0.0.0:8080 cargo run &
TOKEN=$(JWT_SECRET=mysecret python scripts/gen-dev-token.py)

curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"sentAt": 0}' | jq .
```

### With TLS

```bash
TLS_CERT_FILE=certs/server.crt TLS_KEY_FILE=certs/server.key \
HTTP_ADDR=0.0.0.0:8443 cargo run &

curl --cacert certs/ca.crt -s -X POST \
  https://localhost:8443/fdb_gateway.v1.FdbGateway/Ping \
  -H "Content-Type: application/json" -d '{"sentAt": 0}' | jq .
```

### Streaming with SSE

```bash
TXN=$(curl -s -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/BeginTransaction \
  -H "Content-Type: application/json" -d '{"tenantName": ""}' | jq -r .transactionId)

# GetRange — each SSE event is a GetRangePage JSON object
curl -s -N -X POST http://localhost:8080/fdb_gateway.v1.FdbGateway/GetRange \
  -H "Content-Type: application/json" \
  -H "Accept: text/event-stream" \
  -d "{\"transactionId\": \"$TXN\", \"low\": {\"packed\": \"\"}, \"high\": {\"packed\": \"/w==\"}}"
```

## Circuit breaker

The gateway includes a sliding-window circuit breaker that protects against FDB brownouts. When the FDB error rate exceeds a threshold the circuit trips to **open** and all FDB-touching RPCs return `UNAVAILABLE` immediately, preventing clients from queuing requests that would time out.

State machine:

```
Closed  ──(≥ CB_ERROR_THRESHOLD errors in CB_WINDOW_SECS)──►  Open
Open    ──(CB_OPEN_SECS elapsed)──────────────────────────►  HalfOpen
HalfOpen ──(FDB call succeeds)────────────────────────────►  Closed
HalfOpen ──(FDB call fails)───────────────────────────────►  Open
```

RPCs that do **not** touch FDB (`Ping`, `Rollback`, `Set`, `Delete`, `ClearRange`, `Mutate`, `SetReadVersion`) bypass the circuit breaker and always pass through.

Three Prometheus metrics track the breaker:

| Metric | Type | Description |
|--------|------|-------------|
| `fdb_gateway_circuit_breaker_state` | Gauge | 0 = closed, 1 = half-open, 2 = open |
| `fdb_gateway_circuit_breaker_rejections_total` | Counter | Requests rejected while open |
| `fdb_gateway_circuit_breaker_trips_total` | Counter | Times the circuit has tripped to open |

Tune the defaults via environment variables:

```bash
CB_ERROR_THRESHOLD=5 CB_WINDOW_SECS=10 CB_OPEN_SECS=30 cargo run
```
