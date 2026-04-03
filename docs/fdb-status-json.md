# FoundationDB Status JSON

FoundationDB exposes a rich cluster status document as a JSON blob accessible via the special key `\xff\xff/status/json`. The `fdb-status-exporter` binary reads this document every `SCRAPE_INTERVAL_SECS` seconds and maps its fields to Prometheus metrics.

## Accessing the status document

**fdbcli:**
```bash
fdbcli --exec "status json" | python3 -m json.tool
```

**Rust (requires `ReadSystemKeys` transaction option):**
```rust
let tx = db.create_trx()?;
tx.set_option(TransactionOption::ReadSystemKeys)?;
let key = b"\xff\xff/status/json";
let raw = tx.get(key, false).await?.unwrap();
let status: serde_json::Value = serde_json::from_slice(&raw)?;
```

---

## Top-level structure

```
status
├── client      — local client's view (reachability, coordinator connectivity)
└── cluster     — full cluster state (health, workload, processes, QoS, data)
```

---

## `client`

The client section reflects what the local FDB client library can observe without requiring a healthy cluster.

### `client.database_status`

| Field | Type | Description |
|---|---|---|
| `available` | bool | `true` if the database is accepting transactions |
| `healthy` | bool | `true` if the database is healthy from the client's perspective |

### `client.coordinators.coordinators[]`

Array of coordinator objects.

| Field | Type | Description |
|---|---|---|
| `address` | string | `host:port` of the coordinator |
| `reachable` | bool | `true` if the coordinator is currently reachable |

---

## `cluster`

### Top-level cluster fields

| Field | Type | Description |
|---|---|---|
| `database_available` | bool | `true` if the cluster's database is available |
| `degraded_processes` | number | Count of processes running in a degraded state |
| `generation` | number | Coordinator generation — increments on each recovery |

### `cluster.fault_tolerance`

| Field | Type | Description |
|---|---|---|
| `max_zone_failures_without_losing_availability` | number | How many zone failures can be tolerated before losing availability |
| `max_zone_failures_without_losing_data` | number | How many zone failures can be tolerated before losing data |

### `cluster.latency_probe`

Internally-sampled latencies measured by FDB's own probe transactions. All values are in seconds.

| Field | Type | Description |
|---|---|---|
| `read_seconds` | number | Sampled read latency |
| `commit_seconds` | number | Sampled commit latency |
| `transaction_start_seconds` | number | Sampled transaction-start latency |
| `immediate_priority_transaction_start_seconds` | number | Immediate-priority transaction start latency |
| `batch_priority_transaction_start_seconds` | number | Batch-priority transaction start latency |

### `cluster.workload`

All workload metrics use a `{"hz": ..., "counter": ...}` sub-object where `hz` is the current rate (events/s) and `counter` is the cumulative total since process start.

#### `cluster.workload.transactions`

| Field | Description |
|---|---|
| `started` | Transactions started |
| `committed` | Transactions successfully committed |
| `conflicted` | Transactions that conflicted and were retried or failed |
| `rejected_for_queued_too_long` | Transactions rejected by the ratekeeper for queuing too long |

#### `cluster.workload.operations`

| Field | Description |
|---|---|
| `reads` | Individual key reads |
| `writes` | Individual key writes |
| `read_requests` | Read requests (may differ from reads for range operations) |

#### `cluster.workload.bytes`

| Field | Description |
|---|---|
| `read` | Bytes read |
| `written` | Bytes written |

#### `cluster.workload.keys`

| Field | Description |
|---|---|
| `read` | Keys read |

### `cluster.data`

| Field | Type | Description |
|---|---|---|
| `total_kv_size_bytes` | number | Total size of all key-value data in the cluster |
| `total_disk_used_bytes` | number | Total disk space consumed by the cluster |
| `average_partition_size_bytes` | number | Average shard/partition size |
| `least_operating_space_bytes_log_server` | number | Minimum free space across all log servers |
| `least_operating_space_bytes_storage_server` | number | Minimum free space across all storage servers |
| `state.healthy` | bool | `true` if data distribution is in a healthy state |

#### `cluster.data.moving_data`

Active data movement (rebalancing / recovery).

| Field | Type | Description |
|---|---|---|
| `in_flight_bytes` | number | Bytes currently being moved between storage servers |
| `in_queue_bytes` | number | Bytes queued for movement |
| `total_written_bytes` | number | Total bytes written by data movement since last recovery |

### `cluster.qos`

Ratekeeper (QoS controller) metrics.

| Field | Type | Description |
|---|---|---|
| `transactions_per_second_limit` | number | Current transaction rate limit enforced by the ratekeeper |
| `released_transactions_per_second` | number | Transactions actually released per second |
| `worst_queue_bytes_storage_server` | number | Largest in-memory queue on any storage server (bytes) |
| `worst_queue_bytes_log_server` | number | Largest in-memory queue on any log server (bytes) |

### `cluster.processes`

Object keyed by process ID (opaque string). Each value is a process object.

#### Process — top-level fields

| Field | Type | Description |
|---|---|---|
| `address` | string | `host:port` of the process — used as the `address` Prometheus label |
| `excluded` | bool | `true` if the process has been excluded from the cluster |
| `run_loop_busy` | number | Fraction of time the run loop is busy (0.0–1.0) |
| `roles` | array | List of role objects (see below) |

#### Process — `cpu`

| Field | Type | Description |
|---|---|---|
| `usage_cores` | number | CPU cores consumed by this process |

#### Process — `memory`

| Field | Type | Description |
|---|---|---|
| `used_bytes` | number | RSS memory used by the process |
| `available_bytes` | number | Memory available to the process |
| `limit_bytes` | number | Memory limit configured for the process |

#### Process — `disk`

| Field | Type | Description |
|---|---|---|
| `busy` | number | Disk busy fraction (0.0–1.0) |
| `free_bytes` | number | Free disk space on the process's data volume |
| `total_bytes` | number | Total disk space on the process's data volume |
| `reads` | `{hz, counter}` | Disk read operations |
| `writes` | `{hz, counter}` | Disk write operations |

#### Process — `network`

| Field | Type | Description |
|---|---|---|
| `megabits_sent.hz` | number | Outbound network throughput (Mbit/s) |
| `megabits_received.hz` | number | Inbound network throughput (Mbit/s) |
| `current_connections` | number | Number of open TCP connections |
| `connections_established.hz` | number | New connections per second |
| `connections_closed.hz` | number | Closed connections per second |
| `connection_errors.hz` | number | Connection errors per second |

#### Process — `roles[]`

Each process can carry multiple roles. The `role` field identifies the type.

**Common role fields:**

| Field | Type | Description |
|---|---|---|
| `role` | string | Role name: `"storage"`, `"log"`, `"master"`, `"proxy"`, `"resolver"`, `"coordinator"`, etc. |

**Storage role additional fields:**

| Field | Type | Description |
|---|---|---|
| `stored_bytes` | number | Bytes of key-value data stored |
| `kvstore_available_bytes` | number | Free space in the KV store |
| `kvstore_total_bytes` | number | Total KV store capacity |
| `data_lag.seconds` | number | Lag between durable state and the mutation log |
| `durability_lag.seconds` | number | Lag for making data fully durable |
| `query_queue_max` | number | Maximum observed query queue depth |
| `input_bytes` | `{hz, counter}` | Bytes ingested by this storage server |
| `durable_bytes` | `{hz, counter}` | Bytes made durable by this storage server |

**Log role additional fields:**

| Field | Type | Description |
|---|---|---|
| `kvstore_available_bytes` | number | Free space in the log KV store |
| `kvstore_total_bytes` | number | Total log KV store capacity |
| `input_bytes` | `{hz, counter}` | Bytes written to the mutation log |
| `durable_bytes` | `{hz, counter}` | Bytes made durable in the mutation log |

---

## Annotated example

Minimal representative document (fields omitted from the exporter are not shown):

```json
{
  "client": {
    "database_status": {
      "available": true,
      "healthy": true
    },
    "coordinators": {
      "coordinators": [
        { "address": "172.18.0.2:4500", "reachable": true }
      ]
    }
  },
  "cluster": {
    "database_available": true,
    "degraded_processes": 0,
    "generation": 1,
    "fault_tolerance": {
      "max_zone_failures_without_losing_availability": 0,
      "max_zone_failures_without_losing_data": 0
    },
    "latency_probe": {
      "read_seconds": 0.000249,
      "commit_seconds": 0.003,
      "transaction_start_seconds": 0.000249,
      "immediate_priority_transaction_start_seconds": 0.000249,
      "batch_priority_transaction_start_seconds": 0.000249
    },
    "workload": {
      "transactions": {
        "started":     { "hz": 12.3, "counter": 1500 },
        "committed":   { "hz": 10.1, "counter": 1200 },
        "conflicted":  { "hz": 0.1,  "counter": 5    },
        "rejected_for_queued_too_long": { "hz": 0.0, "counter": 0 }
      },
      "operations": {
        "reads":         { "hz": 45.2, "counter": 9100 },
        "writes":        { "hz": 30.1, "counter": 6200 },
        "read_requests": { "hz": 45.2, "counter": 9100 }
      },
      "bytes": {
        "read":    { "hz": 4520.0, "counter": 910000 },
        "written": { "hz": 30100.0, "counter": 6200000 }
      },
      "keys": {
        "read": { "hz": 45.2, "counter": 9100 }
      }
    },
    "data": {
      "total_kv_size_bytes": 6291456,
      "total_disk_used_bytes": 33554432,
      "average_partition_size_bytes": 6291456,
      "least_operating_space_bytes_log_server": 53687091200,
      "least_operating_space_bytes_storage_server": 53687091200,
      "moving_data": {
        "in_flight_bytes": 0,
        "in_queue_bytes": 0,
        "total_written_bytes": 0
      },
      "state": { "healthy": true }
    },
    "qos": {
      "transactions_per_second_limit": 1000000.0,
      "released_transactions_per_second": 10.1,
      "worst_queue_bytes_storage_server": 0,
      "worst_queue_bytes_log_server": 0
    },
    "processes": {
      "a1b2c3d4e5f6a1b2": {
        "address": "172.18.0.2:4500",
        "excluded": false,
        "run_loop_busy": 0.003,
        "cpu": { "usage_cores": 0.012 },
        "memory": {
          "used_bytes": 134217728,
          "available_bytes": 8589934592,
          "limit_bytes": 8589934592
        },
        "disk": {
          "busy": 0.001,
          "free_bytes": 53687091200,
          "total_bytes": 107374182400,
          "reads":  { "hz": 0.0, "counter": 120 },
          "writes": { "hz": 2.1, "counter": 800 }
        },
        "network": {
          "megabits_sent":              { "hz": 0.12 },
          "megabits_received":          { "hz": 0.08 },
          "current_connections":        4,
          "connections_established":    { "hz": 0.0 },
          "connections_closed":         { "hz": 0.0 },
          "connection_errors":          { "hz": 0.0 }
        },
        "roles": [
          {
            "role": "storage",
            "stored_bytes": 6291456,
            "kvstore_available_bytes": 53687091200,
            "kvstore_total_bytes": 107374182400,
            "data_lag":        { "seconds": 0.0 },
            "durability_lag":  { "seconds": 0.0 },
            "query_queue_max": 0,
            "input_bytes":     { "hz": 30100.0, "counter": 6200000 },
            "durable_bytes":   { "hz": 29900.0, "counter": 6150000 }
          },
          {
            "role": "log",
            "kvstore_available_bytes": 53687091200,
            "kvstore_total_bytes": 107374182400,
            "input_bytes":   { "hz": 30100.0, "counter": 6200000 },
            "durable_bytes": { "hz": 29900.0, "counter": 6150000 }
          }
        ]
      }
    }
  }
}
```

---

## Notes

**`hz` vs `counter`:** Most workload and per-process I/O metrics include both a `hz` field (exponentially-weighted moving average rate) and a `counter` field (cumulative total since process start). The `counter` resets when the process restarts.

**Process IDs:** The keys of `cluster.processes` are opaque hex strings assigned by FDB. Use `address` for stable identification across restarts.

**`roles` ordering:** A process may carry multiple roles simultaneously (common in a single-node deployment where one process is both storage and log). The exporter iterates all roles and emits role-specific metrics for each.

**Boolean fields:** FDB represents booleans as JSON `true`/`false`. The exporter converts these to `1.0`/`0.0` for Prometheus gauges.

**Missing fields:** FDB omits fields that are not applicable or not yet measured. The exporter silently skips any missing path — metric values are not updated for that scrape cycle if a field is absent.
