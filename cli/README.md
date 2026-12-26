# fdb-gateway-cli

`fdb-gateway-cli` is a single binary for interacting with the gateway from the shell or CI pipelines — no client library needed.

## Installation

```bash
cargo install --path cli
```

## Global flags

| Flag | Env var | Default | Description |
|------|---------|---------|-------------|
| `--addr` | `FDB_GATEWAY_ADDR` | `http://localhost:50051` | Gateway address |
| `--tls-ca` | `FDB_GATEWAY_CA` | _(unset)_ | Path to PEM CA; enables TLS |
| `--tls-cert` | `FDB_GATEWAY_CERT` | _(unset)_ | Client cert (mTLS) |
| `--tls-key` | `FDB_GATEWAY_KEY` | _(unset)_ | Client key (mTLS) |
| `--token` | `FDB_GATEWAY_TOKEN` | _(unset)_ | JWT bearer token |
| `--output` | | `text` | Output format: `text` or `json` |
| `--encoding` | | `hex` | Key/value encoding: `hex`, `utf8`, or `raw` |

## Commands

### `status` — check gateway and FDB health

Exits 0 if the gateway is reachable and FDB is healthy, 1 otherwise. Useful as a liveness check in CI or `docker-compose` `depends_on` scripts.

```bash
fdb-gateway-cli status
# gateway  ok  fdb  ok  rtt=1.23ms

fdb-gateway-cli --output json status
# {"gateway":"ok","fdb":"ok","rtt_ms":1.23,"ok":true}
```

### `ping` — measure round-trip latency

```bash
fdb-gateway-cli ping                   # one ping
fdb-gateway-cli ping --count 5         # 5 pings with stats summary
fdb-gateway-cli ping --duration 10s    # ping for 10 seconds
fdb-gateway-cli ping --interval 500ms  # custom inter-ping delay
```

### `get` — fetch keys

```bash
fdb-gateway-cli get 6b657931 6b657932
# or with UTF-8 encoding:
fdb-gateway-cli --encoding utf8 get key1 key2
```

### `set` — write key=value pairs

```bash
fdb-gateway-cli set 6b657931=76616c31 6b657932=76616c32
fdb-gateway-cli --encoding utf8 set key1=val1 key2=val2
```

### `delete` — delete keys

```bash
fdb-gateway-cli delete 6b657931 6b657932
fdb-gateway-cli --encoding utf8 delete key1 key2
```

### `get-range` / `scan` — range scan

`scan` is an alias for `get-range`.

```bash
fdb-gateway-cli get-range --low 6100 --high 6200
fdb-gateway-cli scan --low 6100 --high 6200 --limit 100 --reverse
fdb-gateway-cli --encoding utf8 scan --low a --high z
```

### `pipeline` — multiple ops in one round-trip

```bash
fdb-gateway-cli pipeline \
  set 6b31=7631 6b32=7632 \
  get 6b31 6b32 \
  commit
```

## JSON output

All commands support `--output json` for machine-readable output; each line is a self-contained JSON object (newline-delimited JSON).

```bash
fdb-gateway-cli --output json get 6b657931
# {"key":"6b657931","value":"76616c31"}
```

[Back to README](../README.md)
