//! FDB Status Exporter
//!
//! Periodically reads `\xff\xff/status/json` from FoundationDB and exposes
//! cluster health and performance data as Prometheus metrics on `/metrics`.
//!
//! Environment variables:
//!   FDB_CLUSTER_FILE      path to fdb.cluster   (default: /etc/foundationdb/fdb.cluster)
//!   METRICS_ADDR          HTTP listen address    (default: 0.0.0.0:9091)
//!   SCRAPE_INTERVAL_SECS  poll interval          (default: 15)

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use axum::http::StatusCode;
use axum::routing::get;
use foundationdb::options::TransactionOption;
use foundationdb::Database;
use prometheus::{Counter, Gauge, GaugeVec, Opts, Registry, TextEncoder};
use serde_json::Value;

// ---- Metrics registry -------------------------------------------------------

struct StatusMetrics {
    // Client / connectivity
    client_available: Gauge,
    client_healthy: Gauge,
    client_coordinator_reachable: Gauge,
    client_coordinator_unreachable: Gauge,

    // Cluster health
    database_available: Gauge,
    degraded_processes: Gauge,
    generation: Gauge,

    // Fault tolerance
    fault_tolerance_zone_failures_without_losing_availability: Gauge,
    fault_tolerance_zone_failures_without_losing_data: Gauge,

    // Latency probes
    read_latency_seconds: Gauge,
    commit_latency_seconds: Gauge,
    transaction_start_latency_seconds: Gauge,
    immediate_priority_transaction_start_seconds: Gauge,
    batch_priority_transaction_start_seconds: Gauge,

    // Workload — transactions
    transactions_started_hz: Gauge,
    transactions_started_count: Gauge,
    transactions_committed_hz: Gauge,
    transactions_committed_count: Gauge,
    transactions_conflicted_hz: Gauge,
    transactions_conflicted_count: Gauge,
    transactions_rejected_for_queued_too_long_hz: Gauge,
    transactions_rejected_for_queued_too_long_count: Gauge,

    // Workload — operations
    reads_hz: Gauge,
    reads_count: Gauge,
    writes_hz: Gauge,
    writes_count: Gauge,
    read_requests_hz: Gauge,
    read_requests_count: Gauge,

    // Workload — bytes
    read_bytes_hz: Gauge,
    read_bytes_count: Gauge,
    written_bytes_hz: Gauge,
    written_bytes_count: Gauge,

    // Workload — keys
    keys_read_hz: Gauge,
    keys_read_count: Gauge,

    // Data storage
    data_total_kv_size_bytes: Gauge,
    data_total_disk_used_bytes: Gauge,
    data_average_partition_size_bytes: Gauge,
    data_least_operating_space_bytes_log_server: Gauge,
    data_least_operating_space_bytes_storage_server: Gauge,
    data_moving_data_in_flight_bytes: Gauge,
    data_moving_data_in_queue_bytes: Gauge,
    data_moving_data_total_written_bytes: Gauge,
    data_state_healthy: Gauge,

    // QoS
    qos_transactions_per_second_limit: Gauge,
    qos_released_transactions_per_second: Gauge,
    qos_worst_queue_bytes_storage_server: Gauge,
    qos_worst_queue_bytes_log_server: Gauge,

    // Per-process metrics, labelled by `address` and `role`
    process_cpu_cores: GaugeVec,
    process_memory_used_bytes: GaugeVec,
    process_memory_available_bytes: GaugeVec,
    process_memory_limit_bytes: GaugeVec,
    process_disk_busy: GaugeVec,
    process_disk_free_bytes: GaugeVec,
    process_disk_total_bytes: GaugeVec,
    process_disk_reads_hz: GaugeVec,
    process_disk_reads_count: GaugeVec,
    process_disk_writes_hz: GaugeVec,
    process_disk_writes_count: GaugeVec,
    process_network_megabits_sent_hz: GaugeVec,
    process_network_megabits_received_hz: GaugeVec,
    process_network_current_connections: GaugeVec,
    process_network_connections_established_hz: GaugeVec,
    process_network_connections_closed_hz: GaugeVec,
    process_network_connection_errors_hz: GaugeVec,
    process_run_loop_busy: GaugeVec,
    process_excluded: GaugeVec,

    // Per-process storage-role metrics
    storage_stored_bytes: GaugeVec,
    storage_kvstore_available_bytes: GaugeVec,
    storage_kvstore_total_bytes: GaugeVec,
    storage_data_lag_seconds: GaugeVec,
    storage_durability_lag_seconds: GaugeVec,
    storage_query_queue_max: GaugeVec,
    storage_input_bytes_hz: GaugeVec,
    storage_durable_bytes_hz: GaugeVec,

    // Per-process log-role metrics
    log_kvstore_available_bytes: GaugeVec,
    log_kvstore_total_bytes: GaugeVec,
    log_input_bytes_hz: GaugeVec,
    log_durable_bytes_hz: GaugeVec,

    // Scrape health
    scrape_duration_seconds: Gauge,
    scrape_errors_total: Counter,
}

impl StatusMetrics {
    fn new(registry: &Registry) -> Result<Self, prometheus::Error> {
        let g = |name: &str, help: &str| -> Result<Gauge, prometheus::Error> {
            let gauge = Gauge::with_opts(Opts::new(name, help))?;
            registry.register(Box::new(gauge.clone()))?;
            Ok(gauge)
        };
        let gv = |name: &str, help: &str| -> Result<GaugeVec, prometheus::Error> {
            let gv = GaugeVec::new(Opts::new(name, help), &["address", "role"])?;
            registry.register(Box::new(gv.clone()))?;
            Ok(gv)
        };

        let scrape_errors_total = Counter::with_opts(Opts::new(
            "fdb_status_scrape_errors_total",
            "Failed status JSON reads",
        ))?;
        registry.register(Box::new(scrape_errors_total.clone()))?;

        Ok(Self {
            // Client
            client_available: g(
                "fdb_client_available",
                "1 if the client sees the database as available",
            )?,
            client_healthy: g(
                "fdb_client_healthy",
                "1 if the client sees the database as healthy",
            )?,
            client_coordinator_reachable: g(
                "fdb_client_coordinator_reachable",
                "Number of coordinators reachable by the client",
            )?,
            client_coordinator_unreachable: g(
                "fdb_client_coordinator_unreachable",
                "Number of coordinators unreachable by the client",
            )?,

            // Cluster health
            database_available: g(
                "fdb_cluster_database_available",
                "1 if the database is available, 0 otherwise",
            )?,
            degraded_processes: g(
                "fdb_cluster_degraded_processes",
                "Number of processes running at reduced capacity",
            )?,
            generation: g(
                "fdb_cluster_generation",
                "Cluster coordinator generation number",
            )?,

            // Fault tolerance
            fault_tolerance_zone_failures_without_losing_availability: g(
                "fdb_cluster_fault_tolerance_zone_failures_without_losing_availability",
                "Max zone failures the cluster can sustain without losing availability",
            )?,
            fault_tolerance_zone_failures_without_losing_data: g(
                "fdb_cluster_fault_tolerance_zone_failures_without_losing_data",
                "Max zone failures the cluster can sustain without losing data",
            )?,

            // Latency probes
            read_latency_seconds: g(
                "fdb_cluster_read_latency_seconds",
                "Sampled read latency (FDB internal probe)",
            )?,
            commit_latency_seconds: g(
                "fdb_cluster_commit_latency_seconds",
                "Sampled commit latency (FDB internal probe)",
            )?,
            transaction_start_latency_seconds: g(
                "fdb_cluster_transaction_start_latency_seconds",
                "Sampled transaction-start latency (FDB internal probe)",
            )?,
            immediate_priority_transaction_start_seconds: g(
                "fdb_cluster_latency_probe_immediate_priority_transaction_start_seconds",
                "Immediate-priority transaction start latency probe",
            )?,
            batch_priority_transaction_start_seconds: g(
                "fdb_cluster_latency_probe_batch_priority_transaction_start_seconds",
                "Batch-priority transaction start latency probe",
            )?,

            // Workload — transactions
            transactions_started_hz: g(
                "fdb_cluster_workload_transactions_started_hz",
                "Transactions started per second",
            )?,
            transactions_started_count: g(
                "fdb_cluster_workload_transactions_started_count",
                "Transactions started (cumulative counter)",
            )?,
            transactions_committed_hz: g(
                "fdb_cluster_workload_transactions_committed_hz",
                "Transactions committed per second",
            )?,
            transactions_committed_count: g(
                "fdb_cluster_workload_transactions_committed_count",
                "Transactions committed (cumulative counter)",
            )?,
            transactions_conflicted_hz: g(
                "fdb_cluster_workload_transactions_conflicted_hz",
                "Transactions that conflicted per second",
            )?,
            transactions_conflicted_count: g(
                "fdb_cluster_workload_transactions_conflicted_count",
                "Transactions that conflicted (cumulative counter)",
            )?,
            transactions_rejected_for_queued_too_long_hz: g(
                "fdb_cluster_workload_transactions_rejected_for_queued_too_long_hz",
                "Transactions rejected because queued too long, per second",
            )?,
            transactions_rejected_for_queued_too_long_count: g(
                "fdb_cluster_workload_transactions_rejected_for_queued_too_long_count",
                "Transactions rejected because queued too long (cumulative counter)",
            )?,

            // Workload — operations
            reads_hz: g(
                "fdb_cluster_workload_operations_reads_hz",
                "Read operations per second",
            )?,
            reads_count: g(
                "fdb_cluster_workload_operations_reads_count",
                "Read operations (cumulative counter)",
            )?,
            writes_hz: g(
                "fdb_cluster_workload_operations_writes_hz",
                "Write operations per second",
            )?,
            writes_count: g(
                "fdb_cluster_workload_operations_writes_count",
                "Write operations (cumulative counter)",
            )?,
            read_requests_hz: g(
                "fdb_cluster_workload_operations_read_requests_hz",
                "Read request operations per second",
            )?,
            read_requests_count: g(
                "fdb_cluster_workload_operations_read_requests_count",
                "Read request operations (cumulative counter)",
            )?,

            // Workload — bytes
            read_bytes_hz: g(
                "fdb_cluster_workload_bytes_read_hz",
                "Bytes read per second",
            )?,
            read_bytes_count: g(
                "fdb_cluster_workload_bytes_read_count",
                "Bytes read (cumulative counter)",
            )?,
            written_bytes_hz: g(
                "fdb_cluster_workload_bytes_written_hz",
                "Bytes written per second",
            )?,
            written_bytes_count: g(
                "fdb_cluster_workload_bytes_written_count",
                "Bytes written (cumulative counter)",
            )?,

            // Workload — keys
            keys_read_hz: g("fdb_cluster_workload_keys_read_hz", "Keys read per second")?,
            keys_read_count: g(
                "fdb_cluster_workload_keys_read_count",
                "Keys read (cumulative counter)",
            )?,

            // Data storage
            data_total_kv_size_bytes: g(
                "fdb_cluster_data_total_kv_size_bytes",
                "Total size of all key-value pairs in the database",
            )?,
            data_total_disk_used_bytes: g(
                "fdb_cluster_data_total_disk_used_bytes",
                "Total disk space used by the database",
            )?,
            data_average_partition_size_bytes: g(
                "fdb_cluster_data_average_partition_size_bytes",
                "Average partition size in bytes",
            )?,
            data_least_operating_space_bytes_log_server: g(
                "fdb_cluster_data_least_operating_space_bytes_log_server",
                "Least free operating space on any log server",
            )?,
            data_least_operating_space_bytes_storage_server: g(
                "fdb_cluster_data_least_operating_space_bytes_storage_server",
                "Least free operating space on any storage server",
            )?,
            data_moving_data_in_flight_bytes: g(
                "fdb_cluster_data_moving_data_in_flight_bytes",
                "Bytes currently being relocated between storage servers",
            )?,
            data_moving_data_in_queue_bytes: g(
                "fdb_cluster_data_moving_data_in_queue_bytes",
                "Bytes queued for relocation",
            )?,
            data_moving_data_total_written_bytes: g(
                "fdb_cluster_data_moving_data_total_written_bytes",
                "Total bytes written during data movement",
            )?,
            data_state_healthy: g(
                "fdb_cluster_data_state_healthy",
                "1 if the data distribution state is healthy",
            )?,

            // QoS
            qos_transactions_per_second_limit: g(
                "fdb_cluster_qos_transactions_per_second_limit",
                "Ratekeeper transaction rate limit",
            )?,
            qos_released_transactions_per_second: g(
                "fdb_cluster_qos_released_transactions_per_second",
                "Transactions released per second by the ratekeeper",
            )?,
            qos_worst_queue_bytes_storage_server: g(
                "fdb_cluster_qos_worst_queue_bytes_storage_server",
                "Largest storage server queue size in bytes",
            )?,
            qos_worst_queue_bytes_log_server: g(
                "fdb_cluster_qos_worst_queue_bytes_log_server",
                "Largest log server queue size in bytes",
            )?,

            // Per-process
            process_cpu_cores: gv("fdb_cluster_processes_cpu_cores", "CPU usage in cores")?,
            process_memory_used_bytes: gv(
                "fdb_cluster_processes_memory_used_bytes",
                "Process memory used in bytes",
            )?,
            process_memory_available_bytes: gv(
                "fdb_cluster_processes_memory_available_bytes",
                "Process memory available in bytes",
            )?,
            process_memory_limit_bytes: gv(
                "fdb_cluster_processes_memory_limit_bytes",
                "Process memory limit in bytes",
            )?,
            process_disk_busy: gv(
                "fdb_cluster_processes_disk_busy",
                "Disk busy fraction (0 = idle, 1 = fully busy)",
            )?,
            process_disk_free_bytes: gv(
                "fdb_cluster_processes_disk_free_bytes",
                "Free disk space in bytes",
            )?,
            process_disk_total_bytes: gv(
                "fdb_cluster_processes_disk_total_bytes",
                "Total disk space in bytes",
            )?,
            process_disk_reads_hz: gv(
                "fdb_cluster_processes_disk_reads_hz",
                "Disk reads per second",
            )?,
            process_disk_reads_count: gv(
                "fdb_cluster_processes_disk_reads_count",
                "Disk reads (cumulative counter)",
            )?,
            process_disk_writes_hz: gv(
                "fdb_cluster_processes_disk_writes_hz",
                "Disk writes per second",
            )?,
            process_disk_writes_count: gv(
                "fdb_cluster_processes_disk_writes_count",
                "Disk writes (cumulative counter)",
            )?,
            process_network_megabits_sent_hz: gv(
                "fdb_cluster_processes_network_megabits_sent_hz",
                "Network megabits sent per second",
            )?,
            process_network_megabits_received_hz: gv(
                "fdb_cluster_processes_network_megabits_received_hz",
                "Network megabits received per second",
            )?,
            process_network_current_connections: gv(
                "fdb_cluster_processes_network_current_connections",
                "Current open network connections",
            )?,
            process_network_connections_established_hz: gv(
                "fdb_cluster_processes_network_connections_established_hz",
                "Network connections established per second",
            )?,
            process_network_connections_closed_hz: gv(
                "fdb_cluster_processes_network_connections_closed_hz",
                "Network connections closed per second",
            )?,
            process_network_connection_errors_hz: gv(
                "fdb_cluster_processes_network_connection_errors_hz",
                "Network connection errors per second",
            )?,
            process_run_loop_busy: gv(
                "fdb_cluster_processes_run_loop_busy",
                "Run loop busy fraction (0 = idle, 1 = fully busy)",
            )?,
            process_excluded: gv(
                "fdb_cluster_processes_excluded",
                "1 if the process is excluded from the cluster",
            )?,

            // Storage-role metrics
            storage_stored_bytes: gv(
                "fdb_cluster_processes_storage_stored_bytes",
                "Bytes stored on this storage server",
            )?,
            storage_kvstore_available_bytes: gv(
                "fdb_cluster_processes_storage_kvstore_available_bytes",
                "KV store available bytes on this storage server",
            )?,
            storage_kvstore_total_bytes: gv(
                "fdb_cluster_processes_storage_kvstore_total_bytes",
                "KV store total bytes on this storage server",
            )?,
            storage_data_lag_seconds: gv(
                "fdb_cluster_processes_storage_data_lag_seconds",
                "Data lag in seconds on this storage server",
            )?,
            storage_durability_lag_seconds: gv(
                "fdb_cluster_processes_storage_durability_lag_seconds",
                "Durability lag in seconds on this storage server",
            )?,
            storage_query_queue_max: gv(
                "fdb_cluster_processes_storage_query_queue_max_bytes",
                "Maximum query queue size on this storage server",
            )?,
            storage_input_bytes_hz: gv(
                "fdb_cluster_processes_storage_input_bytes_hz",
                "Input bytes per second on this storage server",
            )?,
            storage_durable_bytes_hz: gv(
                "fdb_cluster_processes_storage_durable_bytes_hz",
                "Durable bytes per second on this storage server",
            )?,

            // Log-role metrics
            log_kvstore_available_bytes: gv(
                "fdb_cluster_processes_log_kvstore_available_bytes",
                "KV store available bytes on this log server",
            )?,
            log_kvstore_total_bytes: gv(
                "fdb_cluster_processes_log_kvstore_total_bytes",
                "KV store total bytes on this log server",
            )?,
            log_input_bytes_hz: gv(
                "fdb_cluster_processes_log_input_bytes_hz",
                "Input bytes per second on this log server",
            )?,
            log_durable_bytes_hz: gv(
                "fdb_cluster_processes_log_durable_bytes_hz",
                "Durable bytes per second on this log server",
            )?,

            scrape_duration_seconds: g(
                "fdb_status_scrape_duration_seconds",
                "Time taken to read and parse the FDB status JSON key",
            )?,
            scrape_errors_total,
        })
    }
}

// ---- FDB status JSON helpers ------------------------------------------------

/// Navigate a JSON value by a sequence of object keys, returning the f64 leaf.
fn getf(v: &Value, path: &[&str]) -> Option<f64> {
    let mut cur = v;
    for key in path {
        cur = cur.get(key)?;
    }
    cur.as_f64()
}

/// Navigate a JSON value by a sequence of object keys, returning a bool as 1.0/0.0.
fn getb(v: &Value, path: &[&str]) -> Option<f64> {
    let mut cur = v;
    for key in path {
        cur = cur.get(key)?;
    }
    Some(if cur.as_bool()? { 1.0 } else { 0.0 })
}

/// Return the primary role string for a process (first role entry, or "").
fn primary_role(proc: &Value) -> &str {
    proc["roles"]
        .as_array()
        .and_then(|r| r.first())
        .and_then(|r| r["role"].as_str())
        .unwrap_or("")
}

/// Read `\xff\xff/status/json` and parse it as JSON.
async fn fetch_status(db: &Database) -> anyhow::Result<Value> {
    let trx = db.create_trx().context("create transaction")?;
    trx.set_option(TransactionOption::ReadSystemKeys)
        .context("set ReadSystemKeys option")?;
    let bytes = trx
        .get(b"\xff\xff/status/json", true)
        .await
        .context("read FDB status JSON key")?
        .context("FDB status JSON key not present")?;
    serde_json::from_slice(&bytes).context("parse status JSON")
}

/// Apply all values from a freshly-fetched status JSON to the metric gauges.
fn update_metrics(metrics: &StatusMetrics, status: &Value) {
    // ---- Client section ----
    let cl = &status["client"];
    if let Some(v) = getb(cl, &["database_status", "available"]) {
        metrics.client_available.set(v);
    }
    if let Some(v) = getb(cl, &["database_status", "healthy"]) {
        metrics.client_healthy.set(v);
    }
    let (reachable, unreachable) = cl["coordinators"]["coordinators"]
        .as_array()
        .map(|arr| {
            arr.iter().fold((0u32, 0u32), |(r, u), c| {
                if c["reachable"].as_bool().unwrap_or(false) {
                    (r + 1, u)
                } else {
                    (r, u + 1)
                }
            })
        })
        .unwrap_or((0, 0));
    metrics.client_coordinator_reachable.set(reachable as f64);
    metrics
        .client_coordinator_unreachable
        .set(unreachable as f64);

    // ---- Cluster section ----
    let c = &status["cluster"];

    // Cluster health
    if let Some(v) = c.get("database_available").and_then(Value::as_bool) {
        metrics.database_available.set(if v { 1.0 } else { 0.0 });
    }
    if let Some(v) = getf(c, &["degraded_processes"]) {
        metrics.degraded_processes.set(v);
    }
    if let Some(v) = getf(c, &["generation"]) {
        metrics.generation.set(v);
    }

    // Fault tolerance
    if let Some(v) = getf(
        c,
        &[
            "fault_tolerance",
            "max_zone_failures_without_losing_availability",
        ],
    ) {
        metrics
            .fault_tolerance_zone_failures_without_losing_availability
            .set(v);
    }
    if let Some(v) = getf(
        c,
        &["fault_tolerance", "max_zone_failures_without_losing_data"],
    ) {
        metrics
            .fault_tolerance_zone_failures_without_losing_data
            .set(v);
    }

    // Latency probes
    if let Some(v) = getf(c, &["latency_probe", "read_seconds"]) {
        metrics.read_latency_seconds.set(v);
    }
    if let Some(v) = getf(c, &["latency_probe", "commit_seconds"]) {
        metrics.commit_latency_seconds.set(v);
    }
    if let Some(v) = getf(c, &["latency_probe", "transaction_start_seconds"]) {
        metrics.transaction_start_latency_seconds.set(v);
    }
    if let Some(v) = getf(
        c,
        &[
            "latency_probe",
            "immediate_priority_transaction_start_seconds",
        ],
    ) {
        metrics.immediate_priority_transaction_start_seconds.set(v);
    }
    if let Some(v) = getf(
        c,
        &["latency_probe", "batch_priority_transaction_start_seconds"],
    ) {
        metrics.batch_priority_transaction_start_seconds.set(v);
    }

    // Workload — transactions
    if let Some(v) = getf(c, &["workload", "transactions", "started", "hz"]) {
        metrics.transactions_started_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "transactions", "started", "counter"]) {
        metrics.transactions_started_count.set(v);
    }
    if let Some(v) = getf(c, &["workload", "transactions", "committed", "hz"]) {
        metrics.transactions_committed_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "transactions", "committed", "counter"]) {
        metrics.transactions_committed_count.set(v);
    }
    if let Some(v) = getf(c, &["workload", "transactions", "conflicted", "hz"]) {
        metrics.transactions_conflicted_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "transactions", "conflicted", "counter"]) {
        metrics.transactions_conflicted_count.set(v);
    }
    if let Some(v) = getf(
        c,
        &[
            "workload",
            "transactions",
            "rejected_for_queued_too_long",
            "hz",
        ],
    ) {
        metrics.transactions_rejected_for_queued_too_long_hz.set(v);
    }
    if let Some(v) = getf(
        c,
        &[
            "workload",
            "transactions",
            "rejected_for_queued_too_long",
            "counter",
        ],
    ) {
        metrics
            .transactions_rejected_for_queued_too_long_count
            .set(v);
    }

    // Workload — operations
    if let Some(v) = getf(c, &["workload", "operations", "reads", "hz"]) {
        metrics.reads_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "operations", "reads", "counter"]) {
        metrics.reads_count.set(v);
    }
    if let Some(v) = getf(c, &["workload", "operations", "writes", "hz"]) {
        metrics.writes_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "operations", "writes", "counter"]) {
        metrics.writes_count.set(v);
    }
    if let Some(v) = getf(c, &["workload", "operations", "read_requests", "hz"]) {
        metrics.read_requests_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "operations", "read_requests", "counter"]) {
        metrics.read_requests_count.set(v);
    }

    // Workload — bytes
    if let Some(v) = getf(c, &["workload", "bytes", "read", "hz"]) {
        metrics.read_bytes_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "bytes", "read", "counter"]) {
        metrics.read_bytes_count.set(v);
    }
    if let Some(v) = getf(c, &["workload", "bytes", "written", "hz"]) {
        metrics.written_bytes_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "bytes", "written", "counter"]) {
        metrics.written_bytes_count.set(v);
    }

    // Workload — keys
    if let Some(v) = getf(c, &["workload", "keys", "read", "hz"]) {
        metrics.keys_read_hz.set(v);
    }
    if let Some(v) = getf(c, &["workload", "keys", "read", "counter"]) {
        metrics.keys_read_count.set(v);
    }

    // Data storage
    if let Some(v) = getf(c, &["data", "total_kv_size_bytes"]) {
        metrics.data_total_kv_size_bytes.set(v);
    }
    if let Some(v) = getf(c, &["data", "total_disk_used_bytes"]) {
        metrics.data_total_disk_used_bytes.set(v);
    }
    if let Some(v) = getf(c, &["data", "average_partition_size_bytes"]) {
        metrics.data_average_partition_size_bytes.set(v);
    }
    if let Some(v) = getf(c, &["data", "least_operating_space_bytes_log_server"]) {
        metrics.data_least_operating_space_bytes_log_server.set(v);
    }
    if let Some(v) = getf(c, &["data", "least_operating_space_bytes_storage_server"]) {
        metrics
            .data_least_operating_space_bytes_storage_server
            .set(v);
    }
    if let Some(v) = getf(c, &["data", "moving_data", "in_flight_bytes"]) {
        metrics.data_moving_data_in_flight_bytes.set(v);
    }
    if let Some(v) = getf(c, &["data", "moving_data", "in_queue_bytes"]) {
        metrics.data_moving_data_in_queue_bytes.set(v);
    }
    if let Some(v) = getf(c, &["data", "moving_data", "total_written_bytes"]) {
        metrics.data_moving_data_total_written_bytes.set(v);
    }
    if let Some(v) = getb(c, &["data", "state", "healthy"]) {
        metrics.data_state_healthy.set(v);
    }

    // QoS
    if let Some(v) = getf(c, &["qos", "transactions_per_second_limit"]) {
        metrics.qos_transactions_per_second_limit.set(v);
    }
    if let Some(v) = getf(c, &["qos", "released_transactions_per_second"]) {
        metrics.qos_released_transactions_per_second.set(v);
    }
    if let Some(v) = getf(c, &["qos", "worst_queue_bytes_storage_server"]) {
        metrics.qos_worst_queue_bytes_storage_server.set(v);
    }
    if let Some(v) = getf(c, &["qos", "worst_queue_bytes_log_server"]) {
        metrics.qos_worst_queue_bytes_log_server.set(v);
    }

    // Per-process
    if let Some(processes) = c["processes"].as_object() {
        for (_id, proc) in processes {
            let addr = match proc["address"].as_str() {
                Some(a) => a,
                None => continue,
            };
            let role = primary_role(proc);
            let lv = &[addr, role];

            if let Some(v) = getf(proc, &["cpu", "usage_cores"]) {
                metrics.process_cpu_cores.with_label_values(lv).set(v);
            }
            if let Some(v) = getf(proc, &["memory", "used_bytes"]) {
                metrics
                    .process_memory_used_bytes
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["memory", "available_bytes"]) {
                metrics
                    .process_memory_available_bytes
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["memory", "limit_bytes"]) {
                metrics
                    .process_memory_limit_bytes
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["disk", "busy"]) {
                metrics.process_disk_busy.with_label_values(lv).set(v);
            }
            if let Some(v) = getf(proc, &["disk", "free_bytes"]) {
                metrics.process_disk_free_bytes.with_label_values(lv).set(v);
            }
            if let Some(v) = getf(proc, &["disk", "total_bytes"]) {
                metrics
                    .process_disk_total_bytes
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["disk", "reads", "hz"]) {
                metrics.process_disk_reads_hz.with_label_values(lv).set(v);
            }
            if let Some(v) = getf(proc, &["disk", "reads", "counter"]) {
                metrics
                    .process_disk_reads_count
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["disk", "writes", "hz"]) {
                metrics.process_disk_writes_hz.with_label_values(lv).set(v);
            }
            if let Some(v) = getf(proc, &["disk", "writes", "counter"]) {
                metrics
                    .process_disk_writes_count
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["network", "megabits_sent", "hz"]) {
                metrics
                    .process_network_megabits_sent_hz
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["network", "megabits_received", "hz"]) {
                metrics
                    .process_network_megabits_received_hz
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["network", "current_connections"]) {
                metrics
                    .process_network_current_connections
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["network", "connections_established", "hz"]) {
                metrics
                    .process_network_connections_established_hz
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["network", "connections_closed", "hz"]) {
                metrics
                    .process_network_connections_closed_hz
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["network", "connection_errors", "hz"]) {
                metrics
                    .process_network_connection_errors_hz
                    .with_label_values(lv)
                    .set(v);
            }
            if let Some(v) = getf(proc, &["run_loop_busy"]) {
                metrics.process_run_loop_busy.with_label_values(lv).set(v);
            }
            if let Some(v) = getb(proc, &["excluded"]) {
                metrics.process_excluded.with_label_values(lv).set(v);
            }

            // Role-specific metrics
            if let Some(roles) = proc["roles"].as_array() {
                for role_obj in roles {
                    match role_obj["role"].as_str() {
                        Some("storage") => {
                            let rlv = &[addr, "storage"];
                            if let Some(v) = getf(role_obj, &["stored_bytes"]) {
                                metrics.storage_stored_bytes.with_label_values(rlv).set(v);
                            }
                            if let Some(v) = getf(role_obj, &["kvstore_available_bytes"]) {
                                metrics
                                    .storage_kvstore_available_bytes
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["kvstore_total_bytes"]) {
                                metrics
                                    .storage_kvstore_total_bytes
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["data_lag", "seconds"]) {
                                metrics
                                    .storage_data_lag_seconds
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["durability_lag", "seconds"]) {
                                metrics
                                    .storage_durability_lag_seconds
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["query_queue_max"]) {
                                metrics
                                    .storage_query_queue_max
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["input_bytes", "hz"]) {
                                metrics.storage_input_bytes_hz.with_label_values(rlv).set(v);
                            }
                            if let Some(v) = getf(role_obj, &["durable_bytes", "hz"]) {
                                metrics
                                    .storage_durable_bytes_hz
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                        }
                        Some("log") => {
                            let rlv = &[addr, "log"];
                            if let Some(v) = getf(role_obj, &["kvstore_available_bytes"]) {
                                metrics
                                    .log_kvstore_available_bytes
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["kvstore_total_bytes"]) {
                                metrics
                                    .log_kvstore_total_bytes
                                    .with_label_values(rlv)
                                    .set(v);
                            }
                            if let Some(v) = getf(role_obj, &["input_bytes", "hz"]) {
                                metrics.log_input_bytes_hz.with_label_values(rlv).set(v);
                            }
                            if let Some(v) = getf(role_obj, &["durable_bytes", "hz"]) {
                                metrics.log_durable_bytes_hz.with_label_values(rlv).set(v);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

// ---- HTTP metrics server ----------------------------------------------------

async fn metrics_server(addr: SocketAddr, registry: Arc<Registry>, ready: Arc<AtomicBool>) {
    let app = axum::Router::new()
        .route(
            "/metrics",
            get(move || {
                let registry = Arc::clone(&registry);
                async move {
                    let encoder = TextEncoder::new();
                    let mut buf = String::new();
                    encoder
                        .encode_utf8(&registry.gather(), &mut buf)
                        .expect("metrics encoding failed");
                    (
                        [(
                            axum::http::header::CONTENT_TYPE,
                            "text/plain; version=0.0.4",
                        )],
                        buf,
                    )
                }
            }),
        )
        .route("/healthz/live", get(|| async { StatusCode::OK }))
        .route(
            "/healthz/ready",
            get(move || {
                let ready = Arc::clone(&ready);
                async move {
                    if ready.load(Ordering::Relaxed) {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    }
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind metrics address");
    axum::serve(listener, app)
        .await
        .expect("metrics server failed");
}

// ---- Entry point ------------------------------------------------------------

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // SAFETY: called once at process start before any FDB operations.
    let _network = unsafe { foundationdb::boot() };

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file)?;

    let registry = Arc::new(Registry::new());
    let metrics = Arc::new(StatusMetrics::new(&registry)?);

    let metrics_addr: SocketAddr = std::env::var("METRICS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:9091".to_string())
        .parse()?;

    let scrape_interval_secs: u64 = std::env::var("SCRAPE_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(15);

    tracing::info!(
        "fdb-status-exporter: metrics on http://{}/metrics, scraping every {}s",
        metrics_addr,
        scrape_interval_secs
    );

    let ready = Arc::new(AtomicBool::new(false));
    tokio::spawn(metrics_server(
        metrics_addr,
        Arc::clone(&registry),
        Arc::clone(&ready),
    ));

    let interval = Duration::from_secs(scrape_interval_secs);
    loop {
        let start = Instant::now();
        match fetch_status(&db).await {
            Ok(status) => {
                update_metrics(&metrics, &status);
                let elapsed = start.elapsed().as_secs_f64();
                metrics.scrape_duration_seconds.set(elapsed);
                ready.store(true, Ordering::Relaxed);
                tracing::debug!("status scraped in {:.1}ms", elapsed * 1000.0);
            }
            Err(e) => {
                tracing::warn!("status scrape failed: {:#}", e);
                metrics.scrape_errors_total.inc();
            }
        }
        tokio::time::sleep(interval).await;
    }
}
