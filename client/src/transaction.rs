use std::sync::Arc;

use tokio::runtime::Runtime;

use crate::async_transaction::AsyncTransaction;
use crate::error::Result;
use crate::types::{Key, RangeOptions, Value};

/// A synchronous handle to a server-side FDB transaction.
///
/// Thin blocking wrapper around [`AsyncTransaction`]. Each method blocks the
/// calling thread until the gateway responds. Obtain via
/// [`FdbGatewayClient::begin`](crate::FdbGatewayClient::begin).
///
/// `commit` and `rollback` consume `self` so the transaction cannot be used
/// after it ends.
///
/// # Example
///
/// ```no_run
/// use fdb_gateway_client::{FdbGatewayClient, Key, Value};
///
/// let client = FdbGatewayClient::connect("http://localhost:50051").unwrap();
///
/// let mut tr = client.begin().unwrap();
/// tr.set(&[(Key::from("k"), Value::from("v"))]).unwrap();
/// let vals = tr.get(&[Key::from("k")]).unwrap();
/// assert_eq!(vals[0], Some(Value::from("v")));
/// tr.commit().unwrap();
/// ```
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

    /// Fetch all key-value pairs in the range `[low, high)`, collected eagerly.
    ///
    /// Unlike the async variant (which returns a lazy stream), this method
    /// waits for all pages from the server and returns a `Vec`. Use
    /// [`RangeOptions`] to set a limit, descending order, or page size hint.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use fdb_gateway_client::{FdbGatewayClient, Key, RangeOptions};
    ///
    /// let client = FdbGatewayClient::connect("http://localhost:50051").unwrap();
    /// let mut tr = client.begin().unwrap();
    /// let entries = tr.get_range(
    ///     Key::from("users/"),
    ///     Key::from("users0"),
    ///     RangeOptions { limit: 50, ..Default::default() },
    /// ).unwrap();
    /// tr.commit().unwrap();
    /// println!("found {} users", entries.len());
    /// ```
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
