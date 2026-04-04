Fetch the FoundationDB cluster status JSON and produce a structured health report.

## Step 1 — Fetch status JSON

Run this bash command and capture stdout:

```bash
docker compose exec fdb fdbcli --exec "status json" 2>/dev/null
```

If the command fails (non-zero exit, container not running, timeout), report **CRITICAL: Cannot reach FDB cluster — fdbcli unavailable** and stop.

Strip any non-JSON prefix lines (fdbcli sometimes emits connection messages before the JSON blob). Parse the JSON. If parsing fails, report **CRITICAL: status JSON malformed** and print the raw output.

## Step 2 — Evaluate each signal area in priority order

Work through each area below. Collect every triggered condition as an issue with severity (CRITICAL / WARNING / INFO) and the raw metric value that triggered it.

### Area 1: Reachability (highest priority)
- `client.database_status.available == false` → **CRITICAL**: Database not accepting transactions
- `client.database_status.healthy == false` → **CRITICAL**: Database unhealthy from client perspective
- Any coordinator in `client.coordinators.coordinators[]` with `reachable == false` → **WARNING**: Coordinator unreachable — include the address
- `cluster.database_available == false` → **CRITICAL**: Cluster reports database unavailable
- `cluster.degraded_processes > 0` → **WARNING**: N processes degraded

### Area 2: Fault tolerance
- `cluster.fault_tolerance.max_zone_failures_without_losing_availability == 0` → **WARNING**: Zero fault tolerance — single failure loses availability
- `cluster.fault_tolerance.max_zone_failures_without_losing_data == 0` → **CRITICAL** if `max_zone_failures_without_losing_availability` is also 0, else **WARNING**: Zero data redundancy

### Area 3: Data health
- `cluster.data.state.healthy == false` → **CRITICAL**: Data distribution unhealthy — include `cluster.data.state.name` (e.g. `missing_data`, `healing`)
- `cluster.data.moving_data.in_flight_bytes > 0` → **INFO**: Data movement in progress — show bytes in flight and in queue
- `cluster.data.least_operating_space_bytes_storage_server < 10_000_000_000` (< 10 GB) → **WARNING**: Storage server low on disk space
- `cluster.data.least_operating_space_bytes_log_server < 10_000_000_000` → **WARNING**: Log server low on disk space

### Area 4: Latency
- `cluster.latency_probe.commit_seconds > 0.100` → **CRITICAL**: Severe commit latency (show ms)
- `cluster.latency_probe.commit_seconds > 0.010` → **WARNING**: High commit latency (show ms)
- `cluster.latency_probe.read_seconds > 0.005` → **WARNING**: High read latency
- `cluster.latency_probe.transaction_start_seconds > 0.010` → **WARNING**: High transaction start latency

### Area 5: Workload / conflicts
- `conflicted.hz / started.hz > 0.30` → **CRITICAL**: Conflict rate > 30% — show rate and percentage
- `conflicted.hz / started.hz > 0.10` → **WARNING**: Conflict rate > 10%
- `rejected_for_queued_too_long.hz > 0` → **WARNING**: Transactions rejected by ratekeeper

### Area 6: QoS / throttling
- `cluster.qos.performance_limited_by.name` present and not `"workload"` → **WARNING**: Ratekeeper throttling — include the limiting factor name
- `cluster.qos.throttled_tags` present and non-empty → **WARNING**: Tag throttling active — list tag names
- `cluster.qos.worst_queue_bytes_storage_server > 1_000_000_000` → **WARNING**: Storage server write queue saturated (> 1 GB)
- `cluster.qos.worst_queue_bytes_log_server > 1_000_000_000` → **WARNING**: Log server queue saturated

### Area 7: Per-process health
Iterate `cluster.processes` (keyed by opaque process ID; use `address` for display). Flag:
- `excluded == true` → **WARNING**: Process excluded — show address
- `cpu.usage_cores > 0.8` → **WARNING**: High CPU — show address and value
- `run_loop_busy > 0.5` → **WARNING**: Run loop saturated — show address and value
- `disk.busy > 0.9` → **WARNING**: Disk saturated — show address and value
- `disk.free_bytes / disk.total_bytes < 0.10` → **WARNING**: < 10% disk free — show address, free/total GB
- Storage roles: `data_lag.seconds > 5` → **WARNING**: Storage data lag — show address and lag
- Storage roles: `durability_lag.seconds > 5` → **WARNING**: Storage durability lag
- `memory.used_bytes / memory.limit_bytes > 0.90` → **WARNING**: Process near memory limit — show address

## Step 3 — Determine overall status

- Any CRITICAL issue → **CRITICAL**
- No CRITICAL but any WARNING → **DEGRADED**
- No issues → **HEALTHY**

## Step 4 — Build remediation steps

For each distinct issue type triggered, map to the remediation below. Order: CRITICAL first, then WARNING, then INFO. Within same severity, preserve area order.

| Issue matches | Remediation |
|---|---|
| Database not accepting / unhealthy | Check coordinator connectivity; run `fdbcli` → `status minimal`; inspect `docker compose logs fdb` for crashes |
| Coordinator unreachable | Verify coordinator process is running; check network; restart fdb service if needed |
| Cluster reports database unavailable | Check for process crashes: `docker compose logs fdb`; verify cluster file is valid |
| processes degraded | Run `fdbcli` → `status` to identify degraded processes; check `docker compose logs` for errors |
| Zero fault tolerance | Dev/single-node: expected, no action. Production: add processes/zones and run `fdbcli --exec "configure double"` |
| Zero data redundancy | Dev/single-node: expected. Production: configure replication and add storage servers immediately |
| Data distribution unhealthy | Do not restart processes; monitor `fdbcli` → `status`; check for excluded processes; restore from backup if data is missing |
| Data movement in progress | Monitor until complete; avoid adding/removing processes during movement |
| Storage server low on disk | Free disk space or expand volume; target > 20 GB headroom |
| Log server low on disk | Free disk space or expand volume; log servers are write-critical — low space causes availability loss |
| Severe commit latency | Check storage disk saturation and `qos.worst_queue_bytes_storage_server`; reduce write rate |
| High commit latency | Check storage server disk busy; reduce transaction batch sizes; look for conflict hot-spots |
| High read latency | Check storage server CPU and query queue depth (`query_queue_max` per-process role) |
| High transaction start latency | Check GRV proxy load; look for ratekeeper throttling |
| conflict rate | Identify conflicting key ranges; redesign hot key access patterns; use `@transactional` with exponential backoff |
| Transactions rejected by ratekeeper | Reduce transaction rate; scale up FDB processes; check `qos.transactions_per_second_limit` |
| Ratekeeper throttling | Identify the `performance_limited_by` factor; reduce write rate or add storage capacity |
| Tag throttling | Reduce rate for throttled tag; run `fdbcli --exec "throttle list"` |
| Storage server write queue saturated | Reduce write rate; check storage disk throughput; add storage servers |
| Log server queue saturated | Check log disk throughput; reduce mutation rate |
| Process excluded | Run `fdbcli --exec "include <address>"` after fixing the underlying cause; check why the process was excluded |
| High CPU | Profile the saturated process; reduce read/write load; add more FDB processes |
| Run loop saturated | Reduce per-process workload; check for thread starvation; add more FDB processes |
| Disk saturated | Reduce write rate; check for compaction storms; move to faster storage |
| Less than 10% disk free | Expand volume immediately; disk full causes immediate data unavailability |
| Process near memory limit | Increase container memory limit; check FDB version release notes for memory leaks |
| Storage data lag | Check disk write throughput; lag > 30s precedes data unavailability; do not restart the process |
| Storage durability lag | Check disk throughput on lagging process; investigate write amplification |

## Step 5 — Output

Print the report in this exact format:

```
## FDB Cluster Health Report

**Status:** HEALTHY | DEGRADED | CRITICAL

### Issues  (highest impact first)
1. [CRITICAL] <description> — <metric: value>
2. [WARNING]  <description> — <metric: value>
...
(print "None" if no issues)

### Remediation  (address in this order)
1. <action> — <why>
...
(print "None required" if HEALTHY)

### Key Metrics
| Metric | Value |
|---|---|
| Database available | true/false |
| Database healthy | true/false |
| Fault tolerance (availability) | N zone failures |
| Fault tolerance (data) | N zone failures |
| Commit latency | X.XX ms |
| Read latency | X.XX ms |
| Transaction start latency | X.XX ms |
| Transaction rate | X/s started, X/s committed, X/s conflicted |
| Conflict rate | X.X% |
| Data state | healthy / <state name> |
| Data moving | X.X MB in flight |
| Degraded processes | N |
| Processes | N total |
| TPS limit (ratekeeper) | N |
| Performance limited by | <name> |
| Min storage free space | X.X GB |
| Min log free space | X.X GB |
```

Format latency as milliseconds (seconds × 1000, 2 decimal places). Format byte values as human-readable GB/MB. Show "N/A" for any field absent from the JSON.
