use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use foundationdb::options::{MutationType as FdbMutationType, StreamingMode};
use foundationdb::{Database, RangeOption, Transaction};
use futures::future;
use tokio::sync::Mutex;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::auth::Claims;
use crate::circuit_breaker::CircuitBreaker;
use crate::concurrency::ConcurrencyLimiter;
use crate::metrics::Metrics;
use crate::proto::{
    fdb_gateway_server::FdbGateway, pipeline_command::Command as PipelineCmd,
    pipeline_command_result::Result as PipelineRes, BeginTransactionRequest,
    BeginTransactionResponse, ClearRangeRequest, CommitRequest, CommitResponse, DeleteRequest,
    ExecutePipelineRequest, ExecutePipelineResponse, GetMappedRangePage, GetMappedRangeRequest,
    GetRangePage, GetRangeRequest, GetReadVersionRequest, GetReadVersionResponse, GetRequest,
    GetResponse, Key, KeyResult, KeyValue, MappedKeyValue as ProtoMappedKeyValue, MutateRequest,
    MutationType as ProtoMutationType, PingRequest, PingResponse, PipelineCommandResult,
    PipelineCommitResult, PipelineGetRangeResult, PipelineGetResult, RollbackRequest,
    SetReadVersionRequest, SetRequest, TransactionOptions, WatchRequest, WatchResponse,
};

pub struct TxnState {
    trx: Option<Transaction>,
    /// Set to `true` when any `SET_VERSIONSTAMPED_KEY` or `SET_VERSIONSTAMPED_VALUE`
    /// mutation has been applied to this transaction. Used at commit time to decide
    /// whether to call `get_versionstamp()` (which hangs if no such mutations exist).
    has_vs_mutations: bool,
    /// The tenant this transaction was opened against (empty = root keyspace).
    pub tenant_name: String,
    /// `sub` claim of the JWT that opened this transaction. `None` when auth is
    /// disabled or the token carried no `sub`.  Used by `check_txn_ownership` to
    /// prevent one principal from operating on another principal's transaction.
    pub owner_sub: Option<String>,
}

type TxnEntry = Arc<Mutex<TxnState>>;
/// Map value: (created_at, transaction handle)
type TxnMapEntry = (Instant, TxnEntry);
/// Public alias for the transactions map so tests can hold a handle to it.
pub type TransactionMap = DashMap<String, TxnMapEntry>;

type GetRangeResponseStream =
    Pin<Box<dyn futures::Stream<Item = Result<GetRangePage, Status>> + Send>>;

type GetMappedRangeResponseStream =
    Pin<Box<dyn futures::Stream<Item = Result<GetMappedRangePage, Status>> + Send>>;

type WatchResponseStream =
    Pin<Box<dyn futures::Stream<Item = Result<WatchResponse, Status>> + Send>>;

/// Returns the first two bytes of a FDB tuple-packed key as a lowercase hex
/// string (e.g. `"0248"`), used as the `bucket` label on
/// `fdb_gateway_key_writes_total` to approximate the key-range / shard.
fn key_bucket(packed: &[u8]) -> String {
    match packed.len() {
        0 => "--".to_string(),
        1 => format!("{:02x}--", packed[0]),
        _ => format!("{:02x}{:02x}", packed[0], packed[1]),
    }
}

/// Extract the OTel parent context stored by [`crate::otel::TracingInterceptor`].
/// Returns a default (no-op) context when tracing is disabled or the request
/// carries no `traceparent` header.
fn parent_cx<T>(req: &Request<T>) -> opentelemetry::Context {
    req.extensions()
        .get::<opentelemetry::Context>()
        .cloned()
        .unwrap_or_default()
}

/// Enforce the `tenants` RBAC claim from a validated JWT.
///
/// `claims` is `None` when JWT auth is disabled (no `JWT_SECRET`), in which
/// case every request is allowed through.  When present:
///
/// - `claims.tenants == None`  → no restriction (backward compat)
/// - `claims.tenants == Some(list)` → `tenant_name` must appear in the list
///   (`""` represents the root keyspace)
fn check_tenant_access(claims: Option<&Claims>, tenant_name: &str) -> Result<(), Status> {
    let Some(claims) = claims else {
        return Ok(()); // auth disabled
    };
    let Some(allowed) = &claims.tenants else {
        return Ok(()); // claim absent — unrestricted
    };
    if allowed.iter().any(|t| t == tenant_name) {
        Ok(())
    } else {
        Err(Status::permission_denied(format!(
            "token does not grant access to tenant {:?}",
            if tenant_name.is_empty() {
                "(root)"
            } else {
                tenant_name
            }
        )))
    }
}

/// Verify that `claims` belong to the same principal that opened `state`'s
/// transaction.  Prevents one authenticated user from reading, writing, or
/// committing another user's in-flight transaction.
///
/// When auth is disabled (`claims` is `None`) every call is allowed through.
fn check_txn_ownership(claims: Option<&Claims>, state: &TxnState) -> Result<(), Status> {
    let Some(claims) = claims else {
        return Ok(()); // auth disabled
    };
    match (&state.owner_sub, &claims.sub) {
        // Both sides lack a sub claim — can't distinguish principals, allow.
        (None, None) => Ok(()),
        // Matching sub claims — same principal.
        (Some(owner), Some(caller)) if owner == caller => Ok(()),
        // Any other combination means a different (or unknown) principal.
        _ => Err(Status::permission_denied(
            "transaction belongs to a different principal",
        )),
    }
}

fn grpc_status_code<T>(result: &Result<T, Status>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(s) => s.code().description(),
    }
}

#[allow(clippy::too_many_arguments)]
fn access_log(
    method: &str,
    transaction_id: &str,
    keys_count: usize,
    tenant: &str,
    sub: &str,
    peer: Option<std::net::SocketAddr>,
    start: Instant,
    ok: bool,
    status_code: &str,
) {
    tracing::info!(
        target: "fdb_gateway::access",
        method,
        transaction_id,
        keys_count,
        tenant,
        sub,
        peer = %peer.map_or_else(|| "-".to_string(), |p| p.to_string()),
        latency_ms = start.elapsed().as_secs_f64() * 1000.0,
        ok,
        status_code,
    );
}

/// Map a proto `MutationType` discriminant to the corresponding FDB mutation type.
fn proto_to_fdb_mutation(t: i32) -> Result<FdbMutationType, Status> {
    use ProtoMutationType as P;
    match P::try_from(t).unwrap_or(P::Unspecified) {
        P::Add => Ok(FdbMutationType::Add),
        P::BitAnd => Ok(FdbMutationType::BitAnd),
        P::BitOr => Ok(FdbMutationType::BitOr),
        P::BitXor => Ok(FdbMutationType::BitXor),
        P::AppendIfFits => Ok(FdbMutationType::AppendIfFits),
        P::Max => Ok(FdbMutationType::Max),
        P::Min => Ok(FdbMutationType::Min),
        P::SetVersionstampedKey => Ok(FdbMutationType::SetVersionstampedKey),
        P::SetVersionstampedValue => Ok(FdbMutationType::SetVersionstampedValue),
        P::ByteMin => Ok(FdbMutationType::ByteMin),
        P::ByteMax => Ok(FdbMutationType::ByteMax),
        P::CompareAndClear => Ok(FdbMutationType::CompareAndClear),
        P::Unspecified => Err(Status::invalid_argument(
            "mutation_type must not be UNSPECIFIED",
        )),
    }
}

/// Apply `TransactionOptions` proto fields to a freshly created FDB transaction.
///
/// Called immediately after `create_trx()` / `tenant.create_trx()`, before the
/// transaction is stored in the active-transaction map. Any option that fails to
/// apply (e.g. an unsupported flag on this FDB version) returns `INTERNAL`.
fn apply_transaction_options(
    trx: &foundationdb::Transaction,
    opts: &TransactionOptions,
) -> Result<(), Status> {
    use foundationdb::options::TransactionOption as Opt;

    macro_rules! flag {
        ($field:expr, $variant:expr) => {
            if $field {
                trx.set_option($variant)
                    .map_err(|e| Status::internal(format!("set_option: {e}")))?;
            }
        };
    }

    flag!(opts.causal_read_risky, Opt::CausalReadRisky);
    flag!(opts.read_your_writes_disable, Opt::ReadYourWritesDisable);
    flag!(
        opts.next_write_no_write_conflict_range,
        Opt::NextWriteNoWriteConflictRange
    );
    flag!(opts.access_system_keys, Opt::AccessSystemKeys);
    flag!(opts.read_system_keys, Opt::ReadSystemKeys);
    flag!(opts.priority_batch, Opt::PriorityBatch);
    flag!(opts.priority_system_immediate, Opt::PrioritySystemImmediate);
    flag!(opts.snapshot_ryw_enable, Opt::SnapshotRywEnable);
    flag!(opts.snapshot_ryw_disable, Opt::SnapshotRywDisable);
    flag!(
        opts.used_during_commit_protection_disable,
        Opt::UsedDuringCommitProtectionDisable
    );
    flag!(opts.lock_aware, Opt::LockAware);
    flag!(opts.read_lock_aware, Opt::ReadLockAware);

    if let Some(ms) = opts.timeout_ms {
        trx.set_option(Opt::Timeout(ms))
            .map_err(|e| Status::internal(format!("set_option Timeout: {e}")))?;
    }
    if let Some(n) = opts.retry_limit {
        trx.set_option(Opt::RetryLimit(n))
            .map_err(|e| Status::internal(format!("set_option RetryLimit: {e}")))?;
    }
    if let Some(ms) = opts.max_retry_delay_ms {
        trx.set_option(Opt::MaxRetryDelay(ms))
            .map_err(|e| Status::internal(format!("set_option MaxRetryDelay: {e}")))?;
    }
    if let Some(n) = opts.size_limit {
        trx.set_option(Opt::SizeLimit(n))
            .map_err(|e| Status::internal(format!("set_option SizeLimit: {e}")))?;
    }
    for tag in &opts.tags {
        trx.set_option(Opt::Tag(tag.clone()))
            .map_err(|e| Status::internal(format!("set_option Tag: {e}")))?;
    }
    Ok(())
}

/// Transactions older than this are reaped. FDB caps transaction lifetimes at
/// 5 seconds, so we clean up a half-second after that hard limit.
const TXN_TTL: Duration = Duration::from_millis(5500);

#[derive(Clone)]
pub struct GatewayServer {
    pub(crate) db: Arc<Database>,
    pub transactions: Arc<TransactionMap>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) circuit_breaker: Arc<CircuitBreaker>,
    pub concurrency_limiter: Arc<ConcurrencyLimiter>,
}

impl GatewayServer {
    pub fn new(
        db: Database,
        metrics: Arc<Metrics>,
        circuit_breaker: Arc<CircuitBreaker>,
        concurrency_limiter: Arc<ConcurrencyLimiter>,
    ) -> Self {
        let transactions = Arc::new(DashMap::new());
        Self::spawn_reaper(Arc::clone(&transactions), Arc::clone(&metrics));
        Self {
            db: Arc::new(db),
            transactions,
            metrics,
            circuit_breaker,
            concurrency_limiter,
        }
    }

    /// Background task: every second, remove transactions that have exceeded the TTL.
    /// Dropping the TxnEntry aborts the underlying FDB transaction automatically.
    fn spawn_reaper(transactions: Arc<TransactionMap>, metrics: Arc<Metrics>) {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let now = Instant::now();
                let expired: Vec<String> = transactions
                    .iter()
                    .filter(|r| now.duration_since(r.value().0) >= TXN_TTL)
                    .map(|r| r.key().clone())
                    .collect();
                for id in expired {
                    if transactions.remove(&id).is_some() {
                        metrics.active_transactions.dec();
                        metrics.transactions_reaped.inc();
                        tracing::warn!(transaction_id = %id, "reaped expired transaction (TTL 5.5s)");
                    }
                }
            }
        });
    }

    /// Clone the Arc for a transaction entry, dropping the DashMap shard ref immediately.
    /// This ensures no DashMap lock is held across `.await` points.
    fn get_entry(&self, id: &str) -> Result<TxnEntry, Status> {
        self.transactions
            .get(id)
            .map(|r| Arc::clone(&r.value().1))
            .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))
    }
}

#[tonic::async_trait]
impl FdbGateway for GatewayServer {
    // ---- Ping ----

    async fn ping(&self, request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        let start = Instant::now();
        let peer = request.remote_addr();
        let span = tracing::info_span!(
            "fdb.ping",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Ping",
        );
        let _ = span.set_parent(parent_cx(&request));
        let _enter = span.enter();

        let _permit = self.concurrency_limiter.try_acquire()?;
        let sent_at = request.into_inner().sent_at;
        self.metrics.record_rpc("ping", start, true);
        access_log("ping", "", 0, "", "-", peer, start, true, "ok");
        Ok(Response::new(PingResponse { sent_at }))
    }

    // ---- Transaction lifecycle ----

    async fn begin_transaction(
        &self,
        request: Request<BeginTransactionRequest>,
    ) -> Result<Response<BeginTransactionResponse>, Status> {
        let start = Instant::now();
        let span = tracing::info_span!(
            "fdb.begin_transaction",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "BeginTransaction",
            "db.system" = "foundationdb",
            transaction_id = tracing::field::Empty,
        );
        let _ = span.set_parent(parent_cx(&request));
        let _enter = span.enter();

        // Grab claims and peer before consuming the request.
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let peer = request.remote_addr();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            self.circuit_breaker.check()?;
            let req = request.into_inner();
            tenant = req.tenant_name.clone();
            check_tenant_access(claims.as_deref(), &req.tenant_name)?;
            let trx = if req.tenant_name.is_empty() {
                self.db.create_trx()
            } else {
                self.db
                    .open_tenant(req.tenant_name.as_bytes())
                    .and_then(|t| t.create_trx())
            }
            .map_err(|e| {
                self.metrics
                    .fdb_errors
                    .with_label_values(&["begin_transaction"])
                    .inc();
                self.circuit_breaker.record_error();
                Status::internal(e.to_string())
            })?;
            if let Some(opts) = &req.options {
                apply_transaction_options(&trx, opts)?;
            }
            let id = uuid::Uuid::new_v4().to_string();
            tracing::Span::current().record("transaction_id", &id);
            self.transactions.insert(
                id.clone(),
                (
                    Instant::now(),
                    Arc::new(Mutex::new(TxnState {
                        trx: Some(trx),
                        has_vs_mutations: false,
                        tenant_name: req.tenant_name.clone(),
                        owner_sub: claims.as_deref().and_then(|c| c.sub.clone()),
                    })),
                ),
            );
            self.metrics.active_transactions.inc();
            self.circuit_breaker.record_success();
            Ok(Response::new(BeginTransactionResponse {
                transaction_id: id,
            }))
        })
        .await;
        let txn_id = result
            .as_ref()
            .ok()
            .map(|r| r.get_ref().transaction_id.clone())
            .unwrap_or_default();
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("begin_transaction", start, ok);
        access_log(
            "begin_transaction",
            &txn_id,
            0,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    async fn commit(
        &self,
        request: Request<CommitRequest>,
    ) -> Result<Response<CommitResponse>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let peer = request.remote_addr();
        let id = request.into_inner().transaction_id;
        let span = tracing::info_span!(
            "fdb.commit",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Commit",
            "db.system" = "foundationdb",
            transaction_id = %id,
        );
        // No parent_cx available after into_inner(); the span still records the txn.
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            self.circuit_breaker.check()?;
            // Verify ownership before removing; a not_found here is fine (reaper or race).
            {
                let entry = self.get_entry(&id)?;
                let state = entry.lock().await;
                check_txn_ownership(claims.as_deref(), &state)?;
                tenant = state.tenant_name.clone();
            }
            let (_, (_, entry)) = self
                .transactions
                .remove(&id)
                .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))?;
            let mut state = entry.lock().await;
            let has_vs_mutations = state.has_vs_mutations;
            let trx = state
                .trx
                .take()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;
            drop(state);

            // `get_versionstamp()` MUST be called before commit() and ONLY when
            // SET_VERSIONSTAMPED_KEY / SET_VERSIONSTAMPED_VALUE mutations were used —
            // calling it on other transactions produces a future that NEVER resolves.
            // For all other write transactions we derive the versionstamp from
            // committed_version() (8-byte big-endian version + 2 zero bytes).
            let vs_fut = has_vs_mutations.then(|| trx.get_versionstamp());

            let committed = trx.commit().await.map_err(|e| {
                self.metrics.fdb_errors.with_label_values(&["commit"]).inc();
                self.circuit_breaker.record_error();
                Status::internal(e.to_string())
            })?;
            self.metrics.active_transactions.dec();

            // committed_version() returns -1 for read-only transactions.
            let commit_version = committed.committed_version().unwrap_or(-1);

            let versionstamp: Vec<u8> = if commit_version < 0 {
                // Read-only transaction — no commit version assigned.
                vec![]
            } else if let Some(f) = vs_fut {
                // Versionstamp mutation — FDB resolves the exact 10-byte stamp.
                f.await.map(|b| b.to_vec()).unwrap_or_default()
            } else {
                // Plain write — construct from commit version (8 bytes BE + 2 zero bytes).
                let mut vs = [0u8; 10];
                vs[0..8].copy_from_slice(&(commit_version as u64).to_be_bytes());
                vs.to_vec()
            };

            self.circuit_breaker.record_success();
            Ok(Response::new(CommitResponse { versionstamp }))
        })
        .await;
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("commit", start, ok);
        access_log("commit", &id, 0, &tenant, sub, peer, start, ok, code);
        result
    }

    async fn rollback(&self, request: Request<RollbackRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let peer = request.remote_addr();
        let id = request.into_inner().transaction_id;
        let span = tracing::info_span!(
            "fdb.rollback",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Rollback",
            "db.system" = "foundationdb",
            transaction_id = %id,
        );
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            // Verify ownership before removing; drop lock before touching the map.
            let entry = self.get_entry(&id)?;
            let state = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &state)?;
            tenant = state.tenant_name.clone();
            drop(state);
            drop(entry);
            self.transactions
                .remove(&id)
                .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))
                .map(|_| {
                    // Dropping the transaction aborts it in FDB automatically.
                    self.metrics.active_transactions.dec();
                    Response::new(())
                })
        }
        .await;
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("rollback", start, ok);
        access_log("rollback", &id, 0, &tenant, sub, peer, start, ok, code);
        result
    }

    // ---- Read-version pinning ----

    async fn get_read_version(
        &self,
        request: Request<GetReadVersionRequest>,
    ) -> Result<Response<GetReadVersionResponse>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let span = tracing::info_span!(
            "fdb.get_read_version",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "GetReadVersion",
            "db.system" = "foundationdb",
            transaction_id = %req.transaction_id,
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            self.circuit_breaker.check()?;
            let entry = self.get_entry(&req.transaction_id)?;
            let guard = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &guard)?;
            tenant = guard.tenant_name.clone();
            let trx = guard
                .trx
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;
            let version = trx.get_read_version().await.map_err(|e| {
                self.metrics
                    .fdb_errors
                    .with_label_values(&["get_read_version"])
                    .inc();
                self.circuit_breaker.record_error();
                Status::internal(e.to_string())
            })?;
            self.circuit_breaker.record_success();
            Ok(Response::new(GetReadVersionResponse { version }))
        })
        .await;
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("get_read_version", start, ok);
        access_log(
            "get_read_version",
            &req.transaction_id,
            0,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    async fn set_read_version(
        &self,
        request: Request<SetReadVersionRequest>,
    ) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let span = tracing::info_span!(
            "fdb.set_read_version",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "SetReadVersion",
            "db.system" = "foundationdb",
            transaction_id = %req.transaction_id,
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            let entry = self.get_entry(&req.transaction_id)?;
            let guard = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &guard)?;
            tenant = guard.tenant_name.clone();
            let trx = guard
                .trx
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;
            trx.set_read_version(req.version);
            Ok(Response::new(()))
        })
        .await;
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("set_read_version", start, ok);
        access_log(
            "set_read_version",
            &req.transaction_id,
            0,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    // ---- Data operations ----

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let span = tracing::info_span!(
            "fdb.get",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Get",
            "db.system" = "foundationdb",
            "db.operation" = "get",
            transaction_id = %req.transaction_id,
            keys_count = req.keys.len(),
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            self.circuit_breaker.check()?;
            let entry = self.get_entry(&req.transaction_id)?;

            // Hold the lock while creating AND awaiting the read futures.
            // foundationdb::Transaction is Sync, so &Transaction is Send, and the
            // futures produced by get() are Send. Holding the tokio Mutex across
            // .await is intentional — it serializes concurrent calls on the same
            // transaction, matching FDB's own serialization semantics.
            let results = {
                let guard = entry.lock().await;
                check_txn_ownership(claims.as_deref(), &guard)?;
                tenant = guard.tenant_name.clone();
                let trx = guard
                    .trx
                    .as_ref()
                    .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

                let futs: Vec<_> = req
                    .keys
                    .iter()
                    .map(|k| trx.get(&k.packed, req.snapshot))
                    .collect();
                let raw = future::join_all(futs).await;

                raw.into_iter()
                    .zip(req.keys.iter())
                    .map(|(res, orig_key)| {
                        let val = res.map_err(|e| {
                            self.metrics.fdb_errors.with_label_values(&["get"]).inc();
                            self.circuit_breaker.record_error();
                            Status::internal(e.to_string())
                        })?;
                        Ok(KeyResult {
                            key: Some(orig_key.clone()),
                            value: val.map(|v| v.to_vec()),
                        })
                    })
                    .collect::<Result<Vec<_>, Status>>()?
            };

            self.metrics.keys_read.inc_by(results.len() as f64);
            self.circuit_breaker.record_success();
            Ok(Response::new(GetResponse { results }))
        })
        .await;
        let keys_count = req.keys.len();
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("get", start, ok);
        access_log(
            "get",
            &req.transaction_id,
            keys_count,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let span = tracing::info_span!(
            "fdb.set",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Set",
            "db.system" = "foundationdb",
            "db.operation" = "set",
            transaction_id = %req.transaction_id,
            keys_count = req.entries.len(),
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            let entry = self.get_entry(&req.transaction_id)?;

            let guard = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &guard)?;
            tenant = guard.tenant_name.clone();
            let trx = guard
                .trx
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

            for kv in &req.entries {
                let k = kv
                    .key
                    .as_ref()
                    .ok_or_else(|| Status::invalid_argument("missing key in entry"))?;
                trx.set(&k.packed, &kv.value);
                let bucket = key_bucket(&k.packed);
                self.metrics.key_writes.with_label_values(&[&bucket]).inc();
            }
            // set() is synchronous — guard drops here without any .await
            self.metrics.keys_written.inc_by(req.entries.len() as f64);
            Ok(Response::new(()))
        })
        .await;
        let keys_count = req.entries.len();
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("set", start, ok);
        access_log(
            "set",
            &req.transaction_id,
            keys_count,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let span = tracing::info_span!(
            "fdb.delete",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Delete",
            "db.system" = "foundationdb",
            "db.operation" = "delete",
            transaction_id = %req.transaction_id,
            keys_count = req.keys.len(),
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            let entry = self.get_entry(&req.transaction_id)?;

            let guard = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &guard)?;
            tenant = guard.tenant_name.clone();
            let trx = guard
                .trx
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

            for k in &req.keys {
                trx.clear(&k.packed);
            }
            self.metrics.keys_deleted.inc_by(req.keys.len() as f64);
            Ok(Response::new(()))
        })
        .await;
        let keys_count = req.keys.len();
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("delete", start, ok);
        access_log(
            "delete",
            &req.transaction_id,
            keys_count,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    async fn clear_range(
        &self,
        request: Request<ClearRangeRequest>,
    ) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let span = tracing::info_span!(
            "fdb.clear_range",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "ClearRange",
            "db.system" = "foundationdb",
            "db.operation" = "clear_range",
            transaction_id = %req.transaction_id,
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            let entry = self.get_entry(&req.transaction_id)?;

            let guard = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &guard)?;
            tenant = guard.tenant_name.clone();
            let trx = guard
                .trx
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

            let low = req
                .low
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing low key"))?
                .packed
                .as_slice();
            let high = req
                .high
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing high key"))?
                .packed
                .as_slice();

            trx.clear_range(low, high);
            Ok(Response::new(()))
        })
        .await;
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("clear_range", start, ok);
        access_log(
            "clear_range",
            &req.transaction_id,
            0,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    // ---- Atomic mutation ----

    async fn mutate(&self, request: Request<MutateRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let fdb_op = proto_to_fdb_mutation(req.mutation_type)?;
        let span = tracing::info_span!(
            "fdb.mutate",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Mutate",
            "db.system" = "foundationdb",
            "db.operation" = "atomic_op",
            transaction_id = %req.transaction_id,
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let mut tenant = String::new();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            let entry = self.get_entry(&req.transaction_id)?;

            let mut guard = entry.lock().await;
            check_txn_ownership(claims.as_deref(), &guard)?;
            tenant = guard.tenant_name.clone();
            let trx = guard
                .trx
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

            let key = req
                .key
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing key"))?
                .packed
                .as_slice();

            trx.atomic_op(key, &req.param, fdb_op);
            // Track versionstamp mutations so commit() can call get_versionstamp().
            if matches!(
                fdb_op,
                FdbMutationType::SetVersionstampedKey | FdbMutationType::SetVersionstampedValue
            ) {
                guard.has_vs_mutations = true;
            }
            self.metrics.keys_written.inc();
            Ok(Response::new(()))
        })
        .await;
        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("mutate", start, ok);
        access_log(
            "mutate",
            &req.transaction_id,
            0,
            &tenant,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    // ---- Server-streaming get_range ----

    type GetRangeStream = GetRangeResponseStream;

    async fn get_range(
        &self,
        request: Request<GetRangeRequest>,
    ) -> Result<Response<Self::GetRangeStream>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();

        let span = tracing::info_span!(
            "fdb.get_range",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "GetRange",
            "db.system" = "foundationdb",
            "db.operation" = "get_range",
            transaction_id = %req.transaction_id,
            descending = req.descending,
        );
        let _ = span.set_parent(parent);

        let permit = match self.concurrency_limiter.try_acquire() {
            Ok(p) => p,
            Err(e) => {
                self.metrics.record_rpc("get_range", start, false);
                access_log(
                    "get_range",
                    &req.transaction_id,
                    0,
                    "",
                    "-",
                    peer,
                    start,
                    false,
                    e.code().description(),
                );
                return Err(e);
            }
        };

        if let Err(e) = self.circuit_breaker.check() {
            self.metrics.record_rpc("get_range", start, false);
            access_log(
                "get_range",
                &req.transaction_id,
                0,
                "",
                "-",
                peer,
                start,
                false,
                e.code().description(),
            );
            return Err(e);
        }

        let entry = self
            .get_entry(&req.transaction_id)
            .inspect_err(|_| self.metrics.record_rpc("get_range", start, false))?;

        // Verify ownership before the stream task is spawned; also capture tenant.
        let tenant;
        {
            let state = entry.lock().await;
            if let Err(e) = check_txn_ownership(claims.as_deref(), &state) {
                self.metrics.record_rpc("get_range", start, false);
                let sub = claims
                    .as_deref()
                    .and_then(|c| c.sub.as_deref())
                    .unwrap_or("-");
                access_log(
                    "get_range",
                    &req.transaction_id,
                    0,
                    &state.tenant_name,
                    sub,
                    peer,
                    start,
                    false,
                    e.code().description(),
                );
                return Err(e);
            }
            tenant = state.tenant_name.clone();
        }

        let low = req
            .low
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing low key"))
            .inspect_err(|_| self.metrics.record_rpc("get_range", start, false))?
            .packed
            .clone();
        let high = req
            .high
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing high key"))
            .inspect_err(|_| self.metrics.record_rpc("get_range", start, false))?
            .packed
            .clone();

        let page_size = if req.page_size > 0 {
            req.page_size as usize
        } else {
            1000
        };
        let total_limit = if req.limit > 0 {
            Some(req.limit as usize)
        } else {
            None
        };
        let descending = req.descending;
        let snapshot = req.snapshot;
        let metrics = Arc::clone(&self.metrics);
        let cb = Arc::clone(&self.circuit_breaker);
        let sub = claims
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-")
            .to_string();
        let txn_id = req.transaction_id.clone();

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<GetRangePage, Status>>(4);

        // The span is moved into the spawned task and covers the full stream
        // lifetime, not just the initial request setup.
        tokio::spawn(
            async move {
                let _permit = permit; // holds the concurrency slot for the full stream lifetime
                let mut total_fetched: usize = 0;
                let mut ok = true;
                // For ascending: advance low boundary after each page.
                // For descending: advance high boundary downward after each page.
                let mut current_low = low;
                let mut current_high = high;

                loop {
                    let fetch_limit = match total_limit {
                        Some(limit) => {
                            let remaining = limit.saturating_sub(total_fetched);
                            if remaining == 0 {
                                break;
                            }
                            remaining.min(page_size)
                        }
                        None => page_size,
                    };

                    // Hold the lock for the full duration of the FDB page fetch.
                    let kvs = {
                        let guard = entry.lock().await;
                        let trx = match guard.trx.as_ref() {
                            Some(t) => t,
                            None => {
                                let _ = tx
                                    .send(Err(Status::failed_precondition("transaction consumed")))
                                    .await;
                                ok = false;
                                break;
                            }
                        };

                        let opt = RangeOption {
                            limit: Some(fetch_limit),
                            reverse: descending,
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((current_low.as_slice(), current_high.as_slice()))
                        };

                        match trx.get_range(&opt, 1, snapshot).await {
                            Ok(v) => v,
                            Err(e) => {
                                metrics.fdb_errors.with_label_values(&["get_range"]).inc();
                                cb.record_error();
                                let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                                ok = false;
                                break;
                            }
                        }
                        // guard and opt drop here; kvs is returned as an owned value
                    };

                    if kvs.is_empty() {
                        break;
                    }

                    total_fetched += kvs.len();
                    let last_key = kvs.last().unwrap().key().to_vec();

                    // Advance boundary for the next page
                    if descending {
                        // Exclusive end = the key we just saw (stop before it next time)
                        current_high = last_key;
                    } else {
                        // Exclusive start = the key just after the last one we saw
                        let mut next_low = last_key;
                        next_low.push(0x00); // lexicographically next key in FDB
                        current_low = next_low;
                    }

                    let results: Vec<KeyValue> = kvs
                        .iter()
                        .map(|kv| KeyValue {
                            key: Some(Key {
                                packed: kv.key().to_vec(),
                            }),
                            value: kv.value().to_vec(),
                        })
                        .collect();

                    metrics.range_results.inc_by(results.len() as f64);
                    metrics.range_pages.inc();

                    if tx.send(Ok(GetRangePage { results })).await.is_err() {
                        break; // client disconnected
                    }

                    if kvs.len() < fetch_limit {
                        break; // fewer results than requested — last page
                    }
                }

                if ok {
                    cb.record_success();
                }
                metrics.record_rpc("get_range", start, ok);
                access_log(
                    "get_range",
                    &txn_id,
                    0,
                    &tenant,
                    &sub,
                    peer,
                    start,
                    ok,
                    if ok { "ok" } else { "internal" },
                );
            }
            .instrument(span),
        );

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    // ---- Server-streaming get_mapped_range ----

    type GetMappedRangeStream = GetMappedRangeResponseStream;

    async fn get_mapped_range(
        &self,
        request: Request<GetMappedRangeRequest>,
    ) -> Result<Response<Self::GetMappedRangeStream>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();

        let span = tracing::info_span!(
            "fdb.get_mapped_range",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "GetMappedRange",
            "db.system" = "foundationdb",
            "db.operation" = "get_mapped_range",
            transaction_id = %req.transaction_id,
            descending = req.descending,
        );
        let _ = span.set_parent(parent);

        let permit = match self.concurrency_limiter.try_acquire() {
            Ok(p) => p,
            Err(e) => {
                self.metrics.record_rpc("get_mapped_range", start, false);
                access_log(
                    "get_mapped_range",
                    &req.transaction_id,
                    0,
                    "",
                    "-",
                    peer,
                    start,
                    false,
                    e.code().description(),
                );
                return Err(e);
            }
        };

        if let Err(e) = self.circuit_breaker.check() {
            self.metrics.record_rpc("get_mapped_range", start, false);
            access_log(
                "get_mapped_range",
                &req.transaction_id,
                0,
                "",
                "-",
                peer,
                start,
                false,
                e.code().description(),
            );
            return Err(e);
        }

        let entry = self
            .get_entry(&req.transaction_id)
            .inspect_err(|_| self.metrics.record_rpc("get_mapped_range", start, false))?;

        // Verify ownership before the stream task is spawned; also capture tenant.
        let tenant;
        {
            let state = entry.lock().await;
            if let Err(e) = check_txn_ownership(claims.as_deref(), &state) {
                self.metrics.record_rpc("get_mapped_range", start, false);
                let sub = claims
                    .as_deref()
                    .and_then(|c| c.sub.as_deref())
                    .unwrap_or("-");
                access_log(
                    "get_mapped_range",
                    &req.transaction_id,
                    0,
                    &state.tenant_name,
                    sub,
                    peer,
                    start,
                    false,
                    e.code().description(),
                );
                return Err(e);
            }
            tenant = state.tenant_name.clone();
        }

        let low = req
            .low
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing low key"))
            .inspect_err(|_| self.metrics.record_rpc("get_mapped_range", start, false))?
            .packed
            .clone();
        let high = req
            .high
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing high key"))
            .inspect_err(|_| self.metrics.record_rpc("get_mapped_range", start, false))?
            .packed
            .clone();

        let mapper = req.mapper.clone();
        let page_size = if req.page_size > 0 {
            req.page_size as usize
        } else {
            1000
        };
        let total_limit = if req.limit > 0 {
            Some(req.limit as usize)
        } else {
            None
        };
        let descending = req.descending;
        let snapshot = req.snapshot;
        let metrics = Arc::clone(&self.metrics);
        let cb = Arc::clone(&self.circuit_breaker);
        let sub = claims
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-")
            .to_string();
        let txn_id = req.transaction_id.clone();

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<GetMappedRangePage, Status>>(4);

        tokio::spawn(
            async move {
                let _permit = permit; // holds the concurrency slot for the full stream lifetime
                let mut total_fetched: usize = 0;
                let mut ok = true;
                let mut current_low = low;
                let mut current_high = high;

                loop {
                    let fetch_limit = match total_limit {
                        Some(limit) => {
                            let remaining = limit.saturating_sub(total_fetched);
                            if remaining == 0 {
                                break;
                            }
                            remaining.min(page_size)
                        }
                        None => page_size,
                    };

                    let mkvs = {
                        let guard = entry.lock().await;
                        let trx = match guard.trx.as_ref() {
                            Some(t) => t,
                            None => {
                                let _ = tx
                                    .send(Err(Status::failed_precondition("transaction consumed")))
                                    .await;
                                ok = false;
                                break;
                            }
                        };

                        let opt = RangeOption {
                            limit: Some(fetch_limit),
                            reverse: descending,
                            mode: StreamingMode::WantAll,
                            ..RangeOption::from((current_low.as_slice(), current_high.as_slice()))
                        };

                        match trx.get_mapped_range(&opt, &mapper, 1, snapshot).await {
                            Ok(v) => v,
                            Err(e) => {
                                metrics
                                    .fdb_errors
                                    .with_label_values(&["get_mapped_range"])
                                    .inc();
                                cb.record_error();
                                let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                                ok = false;
                                break;
                            }
                        }
                    };

                    if mkvs.is_empty() {
                        break;
                    }

                    total_fetched += mkvs.len();
                    let last_key = mkvs.last().unwrap().parent_key().to_vec();

                    if descending {
                        current_high = last_key;
                    } else {
                        let mut next_low = last_key;
                        next_low.push(0x00);
                        current_low = next_low;
                    }

                    let results: Vec<ProtoMappedKeyValue> = mkvs
                        .iter()
                        .map(|mkv| ProtoMappedKeyValue {
                            key: Some(Key {
                                packed: mkv.parent_key().to_vec(),
                            }),
                            value: mkv.parent_value().to_vec(),
                            begin_range: Some(Key {
                                packed: mkv.begin_range().to_vec(),
                            }),
                            end_range: Some(Key {
                                packed: mkv.end_range().to_vec(),
                            }),
                            mapped: mkv
                                .key_values()
                                .iter()
                                .map(|kv| KeyValue {
                                    key: Some(Key {
                                        packed: kv.key().to_vec(),
                                    }),
                                    value: kv.value().to_vec(),
                                })
                                .collect(),
                        })
                        .collect();

                    metrics.range_results.inc_by(results.len() as f64);
                    metrics.range_pages.inc();

                    if tx.send(Ok(GetMappedRangePage { results })).await.is_err() {
                        break;
                    }

                    if mkvs.len() < fetch_limit {
                        break;
                    }
                }

                if ok {
                    cb.record_success();
                }
                metrics.record_rpc("get_mapped_range", start, ok);
                access_log(
                    "get_mapped_range",
                    &txn_id,
                    0,
                    &tenant,
                    &sub,
                    peer,
                    start,
                    ok,
                    if ok { "ok" } else { "internal" },
                );
            }
            .instrument(span),
        );

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    // ---- Pipeline ----

    async fn execute_pipeline(
        &self,
        request: Request<ExecutePipelineRequest>,
    ) -> Result<Response<ExecutePipelineResponse>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let claims_log = claims.clone();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let cmds = req.commands;
        let tenant_name = req.tenant_name;

        let span = tracing::info_span!(
            "fdb.execute_pipeline",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "ExecutePipeline",
            "db.system" = "foundationdb",
            commands_count = cmds.len(),
        );
        let _ = span.set_parent(parent);
        let _enter = span.enter();
        let cmds_len = cmds.len();

        let result = (async {
            let _permit = self.concurrency_limiter.try_acquire()?;
            self.circuit_breaker.check()?;
            check_tenant_access(claims.as_deref(), &tenant_name)?;
            let mut trx = Some(
                if tenant_name.is_empty() {
                    self.db.create_trx()
                } else {
                    self.db
                        .open_tenant(tenant_name.as_bytes())
                        .and_then(|t| t.create_trx())
                }
                .map_err(|e| {
                    self.metrics
                        .fdb_errors
                        .with_label_values(&["execute_pipeline"])
                        .inc();
                    self.circuit_breaker.record_error();
                    Status::internal(e.to_string())
                })?,
            );

            let mut results: Vec<PipelineCommandResult> = Vec::with_capacity(cmds.len());
            let mut committed = false;
            let mut has_vs_mutations = false;

            for cmd in cmds {
                match cmd.command {
                    Some(PipelineCmd::Get(g)) => {
                        let t = trx.as_ref().unwrap();
                        let futs: Vec<_> = g
                            .keys
                            .iter()
                            .map(|k| t.get(&k.packed, g.snapshot))
                            .collect();
                        let raw = future::join_all(futs).await;
                        let key_results = raw
                            .into_iter()
                            .zip(g.keys.iter())
                            .map(|(res, orig)| {
                                let val = res.map_err(|e| {
                                    self.metrics
                                        .fdb_errors
                                        .with_label_values(&["execute_pipeline"])
                                        .inc();
                                    self.circuit_breaker.record_error();
                                    Status::internal(e.to_string())
                                })?;
                                Ok(KeyResult {
                                    key: Some(orig.clone()),
                                    value: val.map(|v| v.to_vec()),
                                })
                            })
                            .collect::<Result<Vec<_>, Status>>()?;
                        self.metrics.keys_read.inc_by(key_results.len() as f64);
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::Get(PipelineGetResult {
                                results: key_results,
                            })),
                        });
                    }
                    Some(PipelineCmd::Set(s)) => {
                        let t = trx.as_ref().unwrap();
                        for kv in &s.entries {
                            let k = kv
                                .key
                                .as_ref()
                                .ok_or_else(|| Status::invalid_argument("missing key in entry"))?;
                            t.set(&k.packed, &kv.value);
                            let bucket = key_bucket(&k.packed);
                            self.metrics.key_writes.with_label_values(&[&bucket]).inc();
                        }
                        self.metrics.keys_written.inc_by(s.entries.len() as f64);
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::Set(())),
                        });
                    }
                    Some(PipelineCmd::Delete(d)) => {
                        let t = trx.as_ref().unwrap();
                        for k in &d.keys {
                            t.clear(&k.packed);
                        }
                        self.metrics.keys_deleted.inc_by(d.keys.len() as f64);
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::Delete(())),
                        });
                    }
                    Some(PipelineCmd::GetRange(r)) => {
                        let low = r
                            .low
                            .as_ref()
                            .ok_or_else(|| Status::invalid_argument("missing low key"))?
                            .packed
                            .clone();
                        let high = r
                            .high
                            .as_ref()
                            .ok_or_else(|| Status::invalid_argument("missing high key"))?
                            .packed
                            .clone();
                        let limit = if r.limit > 0 {
                            Some(r.limit as usize)
                        } else {
                            None
                        };
                        let mut all_kvs: Vec<KeyValue> = Vec::new();
                        let mut cur_low = low;
                        let mut cur_high = high;
                        loop {
                            let page_size = match limit {
                                Some(l) => {
                                    let remaining = l.saturating_sub(all_kvs.len());
                                    if remaining == 0 {
                                        break;
                                    }
                                    remaining.min(1000)
                                }
                                None => 1000,
                            };
                            let opt = RangeOption {
                                limit: Some(page_size),
                                reverse: r.descending,
                                mode: StreamingMode::WantAll,
                                ..RangeOption::from((cur_low.as_slice(), cur_high.as_slice()))
                            };
                            let page = trx
                                .as_ref()
                                .unwrap()
                                .get_range(&opt, 1, r.snapshot)
                                .await
                                .map_err(|e| {
                                self.metrics
                                    .fdb_errors
                                    .with_label_values(&["execute_pipeline"])
                                    .inc();
                                self.circuit_breaker.record_error();
                                Status::internal(e.to_string())
                            })?;
                            if page.is_empty() {
                                break;
                            }
                            let last = page.last().unwrap().key().to_vec();
                            let done = page.len() < page_size;
                            if r.descending {
                                cur_high = last;
                            } else {
                                let mut next = last;
                                next.push(0x00);
                                cur_low = next;
                            }
                            all_kvs.extend(page.iter().map(|kv| KeyValue {
                                key: Some(Key {
                                    packed: kv.key().to_vec(),
                                }),
                                value: kv.value().to_vec(),
                            }));
                            if done {
                                break;
                            }
                        }
                        self.metrics.range_results.inc_by(all_kvs.len() as f64);
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::GetRange(PipelineGetRangeResult {
                                results: all_kvs,
                            })),
                        });
                    }
                    Some(PipelineCmd::ClearRange(c)) => {
                        let t = trx.as_ref().unwrap();
                        let low = c
                            .low
                            .as_ref()
                            .ok_or_else(|| Status::invalid_argument("missing low key"))?
                            .packed
                            .as_slice();
                        let high = c
                            .high
                            .as_ref()
                            .ok_or_else(|| Status::invalid_argument("missing high key"))?
                            .packed
                            .as_slice();
                        t.clear_range(low, high);
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::ClearRange(())),
                        });
                    }
                    Some(PipelineCmd::Mutate(m)) => {
                        let fdb_op = proto_to_fdb_mutation(m.mutation_type)?;
                        if matches!(
                            fdb_op,
                            FdbMutationType::SetVersionstampedKey
                                | FdbMutationType::SetVersionstampedValue
                        ) {
                            has_vs_mutations = true;
                        }
                        let t = trx.as_ref().unwrap();
                        let key = m
                            .key
                            .as_ref()
                            .ok_or_else(|| Status::invalid_argument("missing key"))?
                            .packed
                            .as_slice();
                        t.atomic_op(key, &m.param, fdb_op);
                        self.metrics.keys_written.inc();
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::Mutate(())),
                        });
                    }
                    Some(PipelineCmd::Commit(_)) => {
                        let t = trx.take().unwrap();
                        let vs_fut = has_vs_mutations.then(|| t.get_versionstamp());
                        let committed_txn = t.commit().await.map_err(|e| {
                            self.metrics
                                .fdb_errors
                                .with_label_values(&["execute_pipeline"])
                                .inc();
                            self.circuit_breaker.record_error();
                            Status::internal(e.to_string())
                        })?;
                        committed = true;
                        let commit_version = committed_txn.committed_version().unwrap_or(-1);
                        let versionstamp: Vec<u8> = if commit_version < 0 {
                            vec![]
                        } else if let Some(f) = vs_fut {
                            f.await.map(|b| b.to_vec()).unwrap_or_default()
                        } else {
                            let mut vs = [0u8; 10];
                            vs[0..8].copy_from_slice(&(commit_version as u64).to_be_bytes());
                            vs.to_vec()
                        };
                        results.push(PipelineCommandResult {
                            result: Some(PipelineRes::Commit(PipelineCommitResult {
                                versionstamp,
                            })),
                        });
                        break; // explicit commit terminates the pipeline
                    }
                    None => {
                        return Err(Status::invalid_argument("pipeline command has no content"));
                    }
                }
            }

            // Implicit commit if no explicit Commit command was present
            if !committed {
                let t = trx.take().unwrap();
                let vs_fut = has_vs_mutations.then(|| t.get_versionstamp());
                let committed_txn = t.commit().await.map_err(|e| {
                    self.metrics
                        .fdb_errors
                        .with_label_values(&["execute_pipeline"])
                        .inc();
                    self.circuit_breaker.record_error();
                    Status::internal(e.to_string())
                })?;
                let commit_version = committed_txn.committed_version().unwrap_or(-1);
                let versionstamp: Vec<u8> = if commit_version < 0 {
                    vec![]
                } else if let Some(f) = vs_fut {
                    f.await.map(|b| b.to_vec()).unwrap_or_default()
                } else {
                    let mut vs = [0u8; 10];
                    vs[0..8].copy_from_slice(&(commit_version as u64).to_be_bytes());
                    vs.to_vec()
                };
                results.push(PipelineCommandResult {
                    result: Some(PipelineRes::Commit(PipelineCommitResult { versionstamp })),
                });
            }

            self.circuit_breaker.record_success();
            Ok(Response::new(ExecutePipelineResponse { results }))
        })
        .await;

        let sub = claims_log
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-");
        let ok = result.is_ok();
        let code = grpc_status_code(&result);
        self.metrics.record_rpc("execute_pipeline", start, ok);
        access_log(
            "execute_pipeline",
            "",
            cmds_len,
            &tenant_name,
            sub,
            peer,
            start,
            ok,
            code,
        );
        result
    }

    // ---- Server-streaming watch ----

    type WatchStream = WatchResponseStream;

    async fn watch(
        &self,
        request: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let start = Instant::now();
        let claims = request.extensions().get::<Arc<Claims>>().cloned();
        let parent = parent_cx(&request);
        let peer = request.remote_addr();
        let req = request.into_inner();
        let tenant = req.tenant_name.clone();
        let sub = claims
            .as_deref()
            .and_then(|c| c.sub.as_deref())
            .unwrap_or("-")
            .to_string();
        // Clones for the setup-failure log path (originals are moved into the spawn).
        let tenant_log = tenant.clone();
        let sub_log = sub.clone();

        let span = tracing::info_span!(
            "fdb.watch",
            "rpc.system" = "grpc",
            "rpc.service" = "FdbGateway",
            "rpc.method" = "Watch",
            "db.system" = "foundationdb",
            "db.operation" = "watch",
        );
        let _ = span.set_parent(parent);

        let result = (async {
            let permit = self.concurrency_limiter.try_acquire()?;
            self.circuit_breaker.check()?;
            check_tenant_access(claims.as_deref(), &req.tenant_name)?;
            let key = req
                .key
                .ok_or_else(|| Status::invalid_argument("missing key"))?;

            // Create a short-lived transaction to register the watch.
            let trx = if req.tenant_name.is_empty() {
                self.db.create_trx()
            } else {
                self.db
                    .open_tenant(req.tenant_name.as_bytes())
                    .and_then(|t| t.create_trx())
            }
            .map_err(|e| {
                self.metrics.fdb_errors.with_label_values(&["watch"]).inc();
                self.circuit_breaker.record_error();
                Status::internal(e.to_string())
            })?;

            // Register the watch — returns a future that survives the transaction.
            let watch_fut = trx.watch(&key.packed);

            // Commit to activate the watch in FDB.
            trx.commit().await.map_err(|e| {
                self.metrics.fdb_errors.with_label_values(&["watch"]).inc();
                self.circuit_breaker.record_error();
                Status::internal(e.to_string())
            })?;
            self.circuit_breaker.record_success();

            let (tx, rx) = tokio::sync::mpsc::channel::<Result<WatchResponse, Status>>(1);
            let metrics = Arc::clone(&self.metrics);

            tokio::spawn(
                async move {
                    let _permit = permit; // holds the concurrency slot until watch fires
                    match watch_fut.await {
                        Ok(()) => {
                            let _ = tx.send(Ok(WatchResponse {})).await;
                            metrics.watches_fired.inc();
                        }
                        Err(e) => {
                            let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                        }
                    }
                    metrics.record_rpc("watch", start, true);
                    access_log("watch", "", 0, &tenant, &sub, peer, start, true, "ok");
                }
                .instrument(span),
            );

            Ok(Response::new(
                Box::pin(ReceiverStream::new(rx)) as WatchResponseStream
            ))
        })
        .await;

        if result.is_err() {
            self.metrics.record_rpc("watch", start, false);
            let code = grpc_status_code(&result);
            access_log(
                "watch",
                "",
                0,
                &tenant_log,
                &sub_log,
                peer,
                start,
                false,
                code,
            );
        }
        result
    }
}
