use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use foundationdb::options::StreamingMode;
use foundationdb::{Database, RangeOption, Transaction};
use futures::future;
use tokio::sync::Mutex;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::metrics::Metrics;
use crate::proto::{
    fdb_gateway_server::FdbGateway, BeginTransactionRequest, BeginTransactionResponse,
    CommitRequest, DeleteRequest, GetRangePage, GetRangeRequest, GetRequest, GetResponse, Key,
    KeyResult, KeyValue, PingRequest, PingResponse, RollbackRequest, SetRequest,
};

type TxnEntry = Arc<Mutex<Option<Transaction>>>;
type GetRangeResponseStream =
    Pin<Box<dyn futures::Stream<Item = Result<GetRangePage, Status>> + Send>>;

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

pub struct GatewayServer {
    db: Database,
    pub transactions: Arc<DashMap<String, TxnEntry>>,
    metrics: Arc<Metrics>,
}

impl GatewayServer {
    pub fn new(db: Database, metrics: Arc<Metrics>) -> Self {
        Self {
            db,
            transactions: Arc::new(DashMap::new()),
            metrics,
        }
    }

    /// Clone the Arc for a transaction entry, dropping the DashMap shard ref immediately.
    /// This ensures no DashMap lock is held across `.await` points.
    fn get_entry(&self, id: &str) -> Result<TxnEntry, Status> {
        self.transactions
            .get(id)
            .map(|r| r.clone())
            .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))
    }
}

#[tonic::async_trait]
impl FdbGateway for GatewayServer {
    // ---- Ping ----

    async fn ping(&self, request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        let start = Instant::now();
        let sent_at = request.into_inner().sent_at;
        self.metrics.record_rpc("ping", start, true);
        Ok(Response::new(PingResponse { sent_at }))
    }

    // ---- Transaction lifecycle ----

    async fn begin_transaction(
        &self,
        _: Request<BeginTransactionRequest>,
    ) -> Result<Response<BeginTransactionResponse>, Status> {
        let start = Instant::now();
        let result = (async {
            let trx = self.db.create_trx().map_err(|e| {
                self.metrics
                    .fdb_errors
                    .with_label_values(&["begin_transaction"])
                    .inc();
                Status::internal(e.to_string())
            })?;
            let id = uuid::Uuid::new_v4().to_string();
            self.transactions
                .insert(id.clone(), Arc::new(Mutex::new(Some(trx))));
            self.metrics.active_transactions.inc();
            Ok(Response::new(BeginTransactionResponse {
                transaction_id: id,
            }))
        })
        .await;
        self.metrics
            .record_rpc("begin_transaction", start, result.is_ok());
        result
    }

    async fn commit(&self, request: Request<CommitRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let id = request.into_inner().transaction_id;
        let result = (async {
            let (_, entry) = self
                .transactions
                .remove(&id)
                .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))?;
            let trx = entry
                .lock()
                .await
                .take()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;
            trx.commit().await.map_err(|e| {
                self.metrics.fdb_errors.with_label_values(&["commit"]).inc();
                Status::internal(e.to_string())
            })?;
            self.metrics.active_transactions.dec();
            Ok(Response::new(()))
        })
        .await;
        self.metrics.record_rpc("commit", start, result.is_ok());
        result
    }

    async fn rollback(&self, request: Request<RollbackRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let id = request.into_inner().transaction_id;
        let result = self
            .transactions
            .remove(&id)
            .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))
            .map(|_| {
                // Dropping the transaction aborts it in FDB automatically.
                self.metrics.active_transactions.dec();
                Response::new(())
            });
        self.metrics.record_rpc("rollback", start, result.is_ok());
        result
    }

    // ---- Data operations ----

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let start = Instant::now();
        let req = request.into_inner();
        let result = (async {
            let entry = self.get_entry(&req.transaction_id)?;

            // Hold the lock while creating AND awaiting the read futures.
            // foundationdb::Transaction is Sync, so &Transaction is Send, and the
            // futures produced by get() are Send. Holding the tokio Mutex across
            // .await is intentional — it serializes concurrent calls on the same
            // transaction, matching FDB's own serialization semantics.
            let results = {
                let guard = entry.lock().await;
                let trx = guard
                    .as_ref()
                    .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

                let futs: Vec<_> = req.keys.iter().map(|k| trx.get(&k.packed, false)).collect();
                let raw = future::join_all(futs).await;

                raw.into_iter()
                    .zip(req.keys.iter())
                    .map(|(res, orig_key)| {
                        let val = res.map_err(|e| {
                            self.metrics.fdb_errors.with_label_values(&["get"]).inc();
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
            Ok(Response::new(GetResponse { results }))
        })
        .await;
        self.metrics.record_rpc("get", start, result.is_ok());
        result
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let req = request.into_inner();
        let result = (async {
            let entry = self.get_entry(&req.transaction_id)?;

            let guard = entry.lock().await;
            let trx = guard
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
        self.metrics.record_rpc("set", start, result.is_ok());
        result
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<()>, Status> {
        let start = Instant::now();
        let req = request.into_inner();
        let result = (async {
            let entry = self.get_entry(&req.transaction_id)?;

            let guard = entry.lock().await;
            let trx = guard
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

            for k in &req.keys {
                trx.clear(&k.packed);
            }
            self.metrics.keys_deleted.inc_by(req.keys.len() as f64);
            Ok(Response::new(()))
        })
        .await;
        self.metrics.record_rpc("delete", start, result.is_ok());
        result
    }

    // ---- Server-streaming get_range ----

    type GetRangeStream = GetRangeResponseStream;

    async fn get_range(
        &self,
        request: Request<GetRangeRequest>,
    ) -> Result<Response<Self::GetRangeStream>, Status> {
        let start = Instant::now();
        let req = request.into_inner();

        let entry = self
            .get_entry(&req.transaction_id)
            .inspect_err(|_| self.metrics.record_rpc("get_range", start, false))?;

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
        let metrics = Arc::clone(&self.metrics);

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<GetRangePage, Status>>(4);

        tokio::spawn(async move {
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
                    let trx = match guard.as_ref() {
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

                    match trx.get_range(&opt, 1, false).await {
                        Ok(v) => v,
                        Err(e) => {
                            metrics.fdb_errors.with_label_values(&["get_range"]).inc();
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

            metrics.record_rpc("get_range", start, ok);
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
