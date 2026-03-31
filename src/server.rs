use std::pin::Pin;
use std::sync::Arc;

use dashmap::DashMap;
use foundationdb::options::StreamingMode;
use foundationdb::{Database, RangeOption, Transaction};
use futures::future;
use tokio::sync::Mutex;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::proto::{
    fdb_gateway_server::FdbGateway, BeginTransactionRequest, BeginTransactionResponse,
    CommitRequest, DeleteRequest, GetRangePage, GetRangeRequest, GetRequest, GetResponse, Key,
    KeyResult, KeyValue, RollbackRequest, SetRequest,
};

type TxnEntry = Arc<Mutex<Option<Transaction>>>;
type GetRangeResponseStream =
    Pin<Box<dyn futures::Stream<Item = Result<GetRangePage, Status>> + Send>>;

pub struct GatewayServer {
    db: Database,
    pub transactions: Arc<DashMap<String, TxnEntry>>,
}

impl GatewayServer {
    pub fn new(db: Database) -> Self {
        Self {
            db,
            transactions: Arc::new(DashMap::new()),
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
    // ---- Transaction lifecycle ----

    async fn begin_transaction(
        &self,
        _: Request<BeginTransactionRequest>,
    ) -> Result<Response<BeginTransactionResponse>, Status> {
        let trx = self
            .db
            .create_trx()
            .map_err(|e| Status::internal(e.to_string()))?;
        let id = uuid::Uuid::new_v4().to_string();
        self.transactions
            .insert(id.clone(), Arc::new(Mutex::new(Some(trx))));
        Ok(Response::new(BeginTransactionResponse {
            transaction_id: id,
        }))
    }

    async fn commit(&self, request: Request<CommitRequest>) -> Result<Response<()>, Status> {
        let id = request.into_inner().transaction_id;
        let (_, entry) = self
            .transactions
            .remove(&id)
            .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))?;
        let trx = entry
            .lock()
            .await
            .take()
            .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;
        trx.commit()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(()))
    }

    async fn rollback(&self, request: Request<RollbackRequest>) -> Result<Response<()>, Status> {
        let id = request.into_inner().transaction_id;
        // Dropping the transaction aborts it in FDB automatically.
        self.transactions
            .remove(&id)
            .ok_or_else(|| Status::not_found(format!("transaction {id} not found")))?;
        Ok(Response::new(()))
    }

    // ---- Data operations ----

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let req = request.into_inner();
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
                    let val = res.map_err(|e| Status::internal(e.to_string()))?;
                    Ok(KeyResult {
                        key: Some(orig_key.clone()),
                        value: val.map(|v| v.to_vec()),
                    })
                })
                .collect::<Result<Vec<_>, Status>>()?
        };

        Ok(Response::new(GetResponse { results }))
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<()>, Status> {
        let req = request.into_inner();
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
        }
        // set() is synchronous — guard drops here without any .await
        Ok(Response::new(()))
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<()>, Status> {
        let req = request.into_inner();
        let entry = self.get_entry(&req.transaction_id)?;

        let guard = entry.lock().await;
        let trx = guard
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("transaction already consumed"))?;

        for k in &req.keys {
            trx.clear(&k.packed);
        }
        Ok(Response::new(()))
    }

    // ---- Server-streaming get_range ----

    type GetRangeStream = GetRangeResponseStream;

    async fn get_range(
        &self,
        request: Request<GetRangeRequest>,
    ) -> Result<Response<Self::GetRangeStream>, Status> {
        let req = request.into_inner();
        let entry = self.get_entry(&req.transaction_id)?;

        let low = req
            .low
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing low key"))?
            .packed
            .clone();
        let high = req
            .high
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing high key"))?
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

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<GetRangePage, Status>>(4);

        tokio::spawn(async move {
            let mut total_fetched: usize = 0;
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
                            return;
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
                            let _ = tx.send(Err(Status::internal(e.to_string()))).await;
                            return;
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

                let results = kvs
                    .iter()
                    .map(|kv| KeyValue {
                        key: Some(Key {
                            packed: kv.key().to_vec(),
                        }),
                        value: kv.value().to_vec(),
                    })
                    .collect();

                if tx.send(Ok(GetRangePage { results })).await.is_err() {
                    break; // client disconnected
                }

                if kvs.len() < fetch_limit {
                    break; // fewer results than requested — last page
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
