use std::sync::Arc;

use tokio::runtime::Runtime;

use crate::async_transaction::AsyncTransaction;
use crate::error::Result;
use crate::types::{Key, MappedKeyValue, RangeOptions, TransactionMetrics, Value};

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
    pub(crate) inner: Option<AsyncTransaction>,
    pub(crate) rt: Arc<Runtime>,
}

impl Transaction {
    /// Fetch multiple keys in one round-trip.
    ///
    /// Returns a `Vec` aligned with `keys`: `None` means the key was not found.
    pub fn get(&mut self, keys: &[Key]) -> Result<Vec<Option<Value>>> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .get(keys),
        )
    }

    /// Snapshot read: fetch keys without adding them to the read conflict set.
    ///
    /// See [`AsyncTransaction::get_snapshot`](crate::AsyncTransaction::get_snapshot).
    pub fn get_snapshot(&mut self, keys: &[Key]) -> Result<Vec<Option<Value>>> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .get_snapshot(keys),
        )
    }

    /// Write multiple key-value pairs atomically within this transaction.
    pub fn set(&mut self, entries: &[(Key, Value)]) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .set(entries),
        )
    }

    /// Delete multiple keys within this transaction.
    pub fn delete(&mut self, keys: &[Key]) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .delete(keys),
        )
    }

    /// Atomically add `delta` to the 8-byte little-endian integer at `key`.
    ///
    /// See [`AsyncTransaction::add`](crate::AsyncTransaction::add).
    pub fn add(&mut self, key: Key, delta: i64) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .add(key, delta),
        )
    }

    /// Atomically bitwise-AND the value at `key` with `mask`.
    pub fn bit_and(&mut self, key: Key, mask: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .bit_and(key, mask),
        )
    }

    /// Atomically bitwise-OR the value at `key` with `operand`.
    pub fn bit_or(&mut self, key: Key, operand: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .bit_or(key, operand),
        )
    }

    /// Atomically bitwise-XOR the value at `key` with `operand`.
    pub fn bit_xor(&mut self, key: Key, operand: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .bit_xor(key, operand),
        )
    }

    /// Atomically append `suffix` to the value at `key` if result fits.
    pub fn append_if_fits(&mut self, key: Key, suffix: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .append_if_fits(key, suffix),
        )
    }

    /// Atomically set `key` to the lexicographic max of its value and `candidate`.
    pub fn atomic_max(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .atomic_max(key, candidate),
        )
    }

    /// Atomically set `key` to the lexicographic min of its value and `candidate`.
    pub fn atomic_min(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .atomic_min(key, candidate),
        )
    }

    /// Atomically set `key` to the byte-wise max of its value and `candidate`.
    pub fn byte_max(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .byte_max(key, candidate),
        )
    }

    /// Atomically set `key` to the byte-wise min of its value and `candidate`.
    pub fn byte_min(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .byte_min(key, candidate),
        )
    }

    /// Atomically clear `key` if its current value equals `expected`.
    pub fn compare_and_clear(&mut self, key: Key, expected: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .compare_and_clear(key, expected),
        )
    }

    /// Set `key` (containing a versionstamp placeholder) to `value`.
    ///
    /// See [`AsyncTransaction::set_versionstamped_key`](crate::AsyncTransaction::set_versionstamped_key).
    pub fn set_versionstamped_key(&mut self, key: Key, value: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .set_versionstamped_key(key, value),
        )
    }

    /// Set `key` to `value` (which contains a versionstamp placeholder).
    ///
    /// See [`AsyncTransaction::set_versionstamped_value`](crate::AsyncTransaction::set_versionstamped_value).
    pub fn set_versionstamped_value(&mut self, key: Key, value: Value) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .set_versionstamped_value(key, value),
        )
    }

    /// Atomically delete all keys in the range `[low, high)`.
    ///
    /// See [`AsyncTransaction::clear_range`](crate::AsyncTransaction::clear_range).
    pub fn clear_range(&mut self, low: Key, high: Key) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .clear_range(low, high),
        )
    }

    /// Atomically delete all keys with the given prefix.
    ///
    /// See [`AsyncTransaction::clear_range_prefix`](crate::AsyncTransaction::clear_range_prefix).
    pub fn clear_range_prefix(&mut self, prefix: Key) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .clear_range_prefix(prefix),
        )
    }

    /// Fetch all key-value pairs whose keys begin with `prefix`, collected eagerly.
    ///
    /// See [`AsyncTransaction::get_range_prefix`](crate::AsyncTransaction::get_range_prefix).
    pub fn get_range_prefix(
        &mut self,
        prefix: Key,
        opts: RangeOptions,
    ) -> Result<Vec<(Key, Value)>> {
        use futures::StreamExt;
        let inner = self.inner.as_mut().expect("transaction already consumed");
        self.rt.block_on(async {
            let stream = inner.get_range_prefix(prefix, opts).await?;
            futures::pin_mut!(stream);
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                out.push(item?);
            }
            Ok(out)
        })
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
        let inner = self.inner.as_mut().expect("transaction already consumed");
        self.rt.block_on(async {
            let stream = inner.get_range(low, high, opts).await?;
            futures::pin_mut!(stream);
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                out.push(item?);
            }
            Ok(out)
        })
    }

    /// Synchronous wrapper around [`AsyncTransaction::get_mapped_range`].
    ///
    /// Collects all [`MappedKeyValue`] entries into a `Vec` before returning.
    pub fn get_mapped_range(
        &mut self,
        low: Key,
        high: Key,
        mapper: impl Into<bytes::Bytes>,
        opts: RangeOptions,
    ) -> Result<Vec<MappedKeyValue>> {
        use futures::StreamExt;
        let mapper = mapper.into();
        let inner = self.inner.as_mut().expect("transaction already consumed");
        self.rt.block_on(async {
            let stream = inner.get_mapped_range(low, high, mapper, opts).await?;
            futures::pin_mut!(stream);
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                out.push(item?);
            }
            Ok(out)
        })
    }

    // ── Read-version pinning ─────────────────────────────────────────────────

    /// Return the read version for this transaction.
    ///
    /// See [`AsyncTransaction::get_read_version`](crate::AsyncTransaction::get_read_version).
    pub fn get_read_version(&mut self) -> Result<i64> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .get_read_version(),
        )
    }

    /// Pin this transaction to a specific read version.
    ///
    /// See [`AsyncTransaction::set_read_version`](crate::AsyncTransaction::set_read_version).
    pub fn set_read_version(&mut self, version: i64) -> Result<()> {
        self.rt.block_on(
            self.inner
                .as_mut()
                .expect("transaction already consumed")
                .set_read_version(version),
        )
    }

    /// Commit the transaction. Consumes `self` to prevent further use.
    ///
    /// Returns [`TransactionMetrics`] with per-transaction read/write counts
    /// and commit latency.
    pub fn commit(mut self) -> Result<TransactionMetrics> {
        let rt = Arc::clone(&self.rt);
        let inner = self.inner.take().expect("transaction already consumed");
        rt.block_on(inner.commit())
    }

    /// Roll back the transaction. Consumes `self` to prevent further use.
    pub fn rollback(mut self) -> Result<()> {
        let rt = Arc::clone(&self.rt);
        let inner = self.inner.take().expect("transaction already consumed");
        rt.block_on(inner.rollback())
    }
}
