use std::pin::Pin;

use bytes::Bytes;
use futures::{Stream, TryStreamExt};

use crate::error::Result;
use crate::interceptor::Stub;
use crate::proto::{
    self, CommitRequest, DeleteRequest, GetRangeRequest, GetRequest, KeyValue, RollbackRequest,
    SetRequest,
};
use crate::types::{Key, RangeOptions, Value};

/// A pinned, boxed stream of `(Key, Value)` pairs returned by `get_range`.
pub type KeyValueStream = Pin<Box<dyn Stream<Item = Result<(Key, Value)>> + Send + 'static>>;

/// A handle to a server-side FDB transaction.
///
/// Methods take `&mut self` for single-operation calls and `self` for
/// `commit` / `rollback` to prevent further use after the transaction ends.
///
/// # Retry with `transactional`
///
/// Use [`AsyncFdbGatewayClient::transactional`] to automatically retry on
/// FDB conflicts (`ABORTED` status). The closure receives an `AsyncTransaction`,
/// performs operations, and calls `commit()` before returning `Ok`.
pub struct AsyncTransaction {
    pub(crate) stub: Stub,
    pub(crate) id: String,
    pub(crate) finished: bool,
}

impl AsyncTransaction {
    pub(crate) fn new(stub: Stub, id: String) -> Self {
        Self {
            stub,
            id,
            finished: false,
        }
    }

    /// The server-assigned transaction ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Fetch multiple keys in one round-trip.
    ///
    /// Returns a `Vec` aligned with `keys`: `None` means the key was not found.
    pub async fn get(&mut self, keys: &[Key]) -> Result<Vec<Option<Value>>> {
        let resp = self
            .stub
            .get(GetRequest {
                transaction_id: self.id.clone(),
                keys: keys
                    .iter()
                    .map(|k| proto::Key {
                        packed: k.0.to_vec(),
                    })
                    .collect(),
            })
            .await?
            .into_inner();

        Ok(resp
            .results
            .into_iter()
            .map(|r| r.value.map(|v| Value(Bytes::from(v))))
            .collect())
    }

    /// Write multiple key-value pairs atomically within this transaction.
    pub async fn set(&mut self, entries: &[(Key, Value)]) -> Result<()> {
        self.stub
            .set(SetRequest {
                transaction_id: self.id.clone(),
                entries: entries
                    .iter()
                    .map(|(k, v)| KeyValue {
                        key: Some(proto::Key {
                            packed: k.0.to_vec(),
                        }),
                        value: v.0.to_vec(),
                    })
                    .collect(),
            })
            .await?;
        Ok(())
    }

    /// Delete multiple keys within this transaction.
    pub async fn delete(&mut self, keys: &[Key]) -> Result<()> {
        self.stub
            .delete(DeleteRequest {
                transaction_id: self.id.clone(),
                keys: keys
                    .iter()
                    .map(|k| proto::Key {
                        packed: k.0.to_vec(),
                    })
                    .collect(),
            })
            .await?;
        Ok(())
    }

    /// Stream a key range `[low, high)`.
    ///
    /// Returns a lazy `Stream` that yields `(Key, Value)` pairs. The server
    /// sends results in pages; pages are flattened transparently.
    pub async fn get_range(
        &mut self,
        low: Key,
        high: Key,
        opts: RangeOptions,
    ) -> Result<KeyValueStream> {
        let streaming = self
            .stub
            .get_range(GetRangeRequest {
                transaction_id: self.id.clone(),
                low: Some(proto::Key {
                    packed: low.0.to_vec(),
                }),
                high: Some(proto::Key {
                    packed: high.0.to_vec(),
                }),
                limit: opts.limit,
                descending: opts.descending,
                page_size: opts.page_size,
            })
            .await?
            .into_inner();

        let flat: KeyValueStream = Box::pin(
            streaming
                .map_err(crate::error::Error::Status)
                .map_ok(|page| {
                    futures::stream::iter(page.results.into_iter().map(|kv| {
                        let key = Key(Bytes::from(kv.key.map(|k| k.packed).unwrap_or_default()));
                        let val = Value(Bytes::from(kv.value));
                        Ok::<_, crate::error::Error>((key, val))
                    }))
                })
                .try_flatten(),
        );

        Ok(flat)
    }

    /// Commit the transaction. Consumes `self` to prevent further use.
    pub async fn commit(mut self) -> Result<()> {
        self.finished = true;
        self.stub
            .commit(CommitRequest {
                transaction_id: self.id.clone(),
            })
            .await?;
        Ok(())
    }

    /// Roll back the transaction. Consumes `self` to prevent further use.
    pub async fn rollback(mut self) -> Result<()> {
        self.finished = true;
        self.stub
            .rollback(RollbackRequest {
                transaction_id: self.id.clone(),
            })
            .await?;
        Ok(())
    }
}

impl Drop for AsyncTransaction {
    fn drop(&mut self) {
        if !self.finished {
            eprintln!(
                "warning: AsyncTransaction {} dropped without commit or rollback",
                self.id
            );
        }
    }
}
