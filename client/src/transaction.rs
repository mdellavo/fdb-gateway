use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::Runtime;

use crate::async_transaction::AsyncTransaction;
use crate::error::Result;
use crate::types::{Key, RangeOptions, Value};

/// A synchronous handle to a server-side FDB transaction.
///
/// Thin wrapper around [`AsyncTransaction`] that blocks the calling thread for
/// each operation. Obtain via [`crate::FdbGatewayClient::begin`].
pub struct Transaction {
    pub(crate) inner: AsyncTransaction,
    pub(crate) rt: Arc<Runtime>,
}

impl Transaction {
    /// Fetch multiple keys in one round-trip.
    ///
    /// Returns a `Vec` aligned with `keys`: `None` means the key was not found.
    pub fn get(&mut self, keys: &[Key]) -> Result<Vec<Option<Value>>> {
        self.rt.block_on(self.inner.get(keys))
    }

    /// Write multiple key-value pairs atomically within this transaction.
    pub fn set(&mut self, entries: &[(Key, Value)]) -> Result<()> {
        self.rt.block_on(self.inner.set(entries))
    }

    /// Delete multiple keys within this transaction.
    pub fn delete(&mut self, keys: &[Key]) -> Result<()> {
        self.rt.block_on(self.inner.delete(keys))
    }

    /// Fetch a key range `[low, high)` and collect all results eagerly.
    ///
    /// Uses `opts` to control limit, order, and page size.
    pub fn get_range(
        &mut self,
        low: Key,
        high: Key,
        opts: RangeOptions,
    ) -> Result<Vec<(Key, Value)>> {
        use futures::StreamExt;
        self.rt.block_on(async {
            let stream = self.inner.get_range(low, high, opts).await?;
            futures::pin_mut!(stream);
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                out.push(item?);
            }
            Ok(out)
        })
    }

    /// Commit the transaction. Consumes `self` to prevent further use.
    pub fn commit(self) -> Result<()> {
        let rt = Arc::clone(&self.rt);
        // Extract inner without running Drop (inner.finished is set inside commit).
        let inner = unsafe_take_inner(self);
        rt.block_on(inner.commit())
    }

    /// Roll back the transaction. Consumes `self` to prevent further use.
    pub fn rollback(self) -> Result<()> {
        let rt = Arc::clone(&self.rt);
        let inner = unsafe_take_inner(self);
        rt.block_on(inner.rollback())
    }

    /// Measure round-trip latency to the gateway.
    pub fn ping(&self) -> Result<Duration> {
        // Ping is on the client; exposed here for convenience.
        // Not applicable — see FdbGatewayClient::ping.
        let _ = &self.rt;
        unimplemented!("use FdbGatewayClient::ping instead")
    }
}

/// Extract `AsyncTransaction` from a `Transaction` without triggering the
/// `Drop` warning on `AsyncTransaction`. We set `finished = true` before
/// moving so the drop check is satisfied.
fn unsafe_take_inner(mut t: Transaction) -> AsyncTransaction {
    t.inner.finished = true;
    // Re-create a fresh AsyncTransaction with the same stub/id but
    // finished = false so commit/rollback actually send the RPC.
    AsyncTransaction::new(t.inner.stub.clone(), t.inner.id.clone())
}
