use std::time::Instant;

use prometheus::{Counter, CounterVec, Gauge, HistogramOpts, HistogramVec, Opts, Registry};

pub struct Metrics {
    /// gRPC method latency, labelled by `method` and `status` ("ok" | "error").
    pub rpc_duration: HistogramVec,
    /// Number of server-side transactions currently open.
    pub active_transactions: Gauge,
    /// FoundationDB errors (not client validation errors), labelled by `method`.
    pub fdb_errors: CounterVec,
    /// Total keys returned by Get calls.
    pub keys_read: Counter,
    /// Total key-value pairs written by Set calls.
    pub keys_written: Counter,
    /// Total keys cleared by Delete calls.
    pub keys_deleted: Counter,
    /// Total stream pages sent by GetRange.
    pub range_pages: Counter,
    /// Total key-value pairs yielded across all GetRange pages.
    pub range_results: Counter,
    /// Write operations counted by 2-byte key-prefix bucket (first two bytes of
    /// the FDB-tuple-packed key as lowercase hex, e.g. `"0248"`).  Used to
    /// identify hot key ranges / shards in the heatmap dashboard panel.
    pub key_writes: CounterVec,
    /// Transactions removed by the TTL reaper before explicit commit/rollback.
    pub transactions_reaped: Counter,
    /// Total watches that have fired (key changed event delivered to client).
    pub watches_fired: Counter,
    /// Current circuit breaker state: 0 = closed, 1 = half-open, 2 = open.
    pub circuit_breaker_state: Gauge,
    /// Requests rejected immediately because the circuit breaker is open.
    pub circuit_breaker_rejections: Counter,
    /// Number of times the circuit breaker has tripped to the open state.
    pub circuit_breaker_trips: Counter,
    /// Number of RPCs currently executing (held from acquisition to handler return / stream end).
    pub rpc_in_flight: Gauge,
    /// Requests rejected because MAX_CONCURRENT_RPCS slots were all in use.
    pub rpc_concurrency_rejected: Counter,
}

impl Metrics {
    pub fn new(registry: &Registry) -> Result<Self, prometheus::Error> {
        let rpc_duration = HistogramVec::new(
            HistogramOpts::new("fdb_gateway_rpc_duration_seconds", "gRPC method latency").buckets(
                vec![0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0],
            ),
            &["method", "status"],
        )?;
        registry.register(Box::new(rpc_duration.clone()))?;

        let active_transactions = Gauge::with_opts(Opts::new(
            "fdb_gateway_active_transactions",
            "Number of open server-side transactions",
        ))?;
        registry.register(Box::new(active_transactions.clone()))?;

        let fdb_errors = CounterVec::new(
            Opts::new(
                "fdb_gateway_fdb_errors_total",
                "FoundationDB errors by method",
            ),
            &["method"],
        )?;
        registry.register(Box::new(fdb_errors.clone()))?;

        let keys_read = Counter::with_opts(Opts::new(
            "fdb_gateway_keys_read_total",
            "Total keys fetched via Get",
        ))?;
        registry.register(Box::new(keys_read.clone()))?;

        let keys_written = Counter::with_opts(Opts::new(
            "fdb_gateway_keys_written_total",
            "Total key-value pairs written via Set",
        ))?;
        registry.register(Box::new(keys_written.clone()))?;

        let keys_deleted = Counter::with_opts(Opts::new(
            "fdb_gateway_keys_deleted_total",
            "Total keys deleted via Delete",
        ))?;
        registry.register(Box::new(keys_deleted.clone()))?;

        let range_pages = Counter::with_opts(Opts::new(
            "fdb_gateway_range_pages_total",
            "Total stream pages sent by GetRange",
        ))?;
        registry.register(Box::new(range_pages.clone()))?;

        let range_results = Counter::with_opts(Opts::new(
            "fdb_gateway_range_results_total",
            "Total key-value pairs yielded by GetRange",
        ))?;
        registry.register(Box::new(range_results.clone()))?;

        let key_writes = CounterVec::new(
            Opts::new(
                "fdb_gateway_key_writes_total",
                "Write operations by 2-byte key-prefix bucket",
            ),
            &["bucket"],
        )?;
        registry.register(Box::new(key_writes.clone()))?;

        let transactions_reaped = Counter::with_opts(Opts::new(
            "fdb_gateway_transactions_reaped_total",
            "Transactions removed by the TTL reaper (expired before commit/rollback)",
        ))?;
        registry.register(Box::new(transactions_reaped.clone()))?;

        let watches_fired = Counter::with_opts(Opts::new(
            "fdb_gateway_watches_fired_total",
            "Total key-change events delivered to Watch stream clients",
        ))?;
        registry.register(Box::new(watches_fired.clone()))?;

        let circuit_breaker_state = Gauge::with_opts(Opts::new(
            "fdb_gateway_circuit_breaker_state",
            "Circuit breaker state: 0=closed, 1=half-open, 2=open",
        ))?;
        registry.register(Box::new(circuit_breaker_state.clone()))?;

        let circuit_breaker_rejections = Counter::with_opts(Opts::new(
            "fdb_gateway_circuit_breaker_rejections_total",
            "Requests rejected immediately because the circuit breaker is open",
        ))?;
        registry.register(Box::new(circuit_breaker_rejections.clone()))?;

        let circuit_breaker_trips = Counter::with_opts(Opts::new(
            "fdb_gateway_circuit_breaker_trips_total",
            "Number of times the circuit breaker has tripped to the open state",
        ))?;
        registry.register(Box::new(circuit_breaker_trips.clone()))?;

        let rpc_in_flight = Gauge::with_opts(Opts::new(
            "fdb_gateway_rpc_in_flight",
            "RPCs currently executing (held until handler return or stream end)",
        ))?;
        registry.register(Box::new(rpc_in_flight.clone()))?;

        let rpc_concurrency_rejected = Counter::with_opts(Opts::new(
            "fdb_gateway_rpc_concurrency_rejected_total",
            "Requests rejected because MAX_CONCURRENT_RPCS slots were all occupied",
        ))?;
        registry.register(Box::new(rpc_concurrency_rejected.clone()))?;

        Ok(Self {
            rpc_duration,
            active_transactions,
            fdb_errors,
            keys_read,
            keys_written,
            keys_deleted,
            range_pages,
            range_results,
            key_writes,
            transactions_reaped,
            watches_fired,
            circuit_breaker_state,
            circuit_breaker_rejections,
            circuit_breaker_trips,
            rpc_in_flight,
            rpc_concurrency_rejected,
        })
    }

    /// Record RPC duration. Called at the end of every handler (or spawned task for streaming).
    pub fn record_rpc(&self, method: &str, start: Instant, ok: bool) {
        self.rpc_duration
            .with_label_values(&[method, if ok { "ok" } else { "error" }])
            .observe(start.elapsed().as_secs_f64());
    }
}
