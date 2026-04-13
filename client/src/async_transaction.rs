use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures::{Stream, TryStreamExt};

use crate::error::Result;
use crate::interceptor::Stub;
use crate::proto::{
    self, ClearRangeRequest, CommitRequest, CommitResponse, DeleteRequest, GetMappedRangeRequest,
    GetRangeRequest, GetReadVersionRequest, GetRequest, KeyValue, MutateRequest,
    MutationType as ProtoMutationType, RollbackRequest, SetReadVersionRequest, SetRequest,
};
use crate::types::{strinc, Key, MappedKeyValue, RangeOptions, TransactionMetrics, Value};

/// Lazy stream of [`MappedKeyValue`] entries returned by [`AsyncTransaction::get_mapped_range`].
///
/// Drive it with [`futures::StreamExt::next`] or
/// `while let Some(item) = stream.next().await`.
pub type MappedKeyValueStream =
    Pin<Box<dyn Stream<Item = Result<MappedKeyValue>> + Send + 'static>>;

/// Lazy stream of `(Key, Value)` pairs returned by [`AsyncTransaction::get_range`].
///
/// Drives a server-streaming gRPC call: the gateway sends pages of results and
/// this stream yields individual key-value pairs, flattening pages
/// transparently. Drive it with [`futures::StreamExt::next`] or
/// `while let Some(item) = stream.next().await`.
pub type KeyValueStream = Pin<Box<dyn Stream<Item = Result<(Key, Value)>> + Send + 'static>>;

/// A handle to a server-side FDB transaction.
///
/// Obtain via [`crate::AsyncFdbGatewayClient::begin`] or
/// [`crate::AsyncFdbGatewayClient::begin_with_prefix`]. Each `AsyncTransaction`
/// wraps a UUID that refers to a transaction held by the gateway. The server
/// commits or rolls it back when you call [`commit`](AsyncTransaction::commit)
/// or [`rollback`](AsyncTransaction::rollback); after either call the struct is
/// consumed and cannot be reused.
///
/// # Drop warning
///
/// If an `AsyncTransaction` is dropped without being committed or rolled back,
/// a warning is printed to `stderr`. The server-side transaction will
/// eventually time out, but it is best practice to always call `commit` or
/// `rollback` explicitly.
///
/// # Conflict retry
///
/// Use [`crate::AsyncFdbGatewayClient::transactional`] to automatically retry when
/// FDB returns an `ABORTED` conflict error.
///
/// # Keyspace prefixes
///
/// Create a prefix-scoped transaction with
/// [`AsyncFdbGatewayClient::begin_with_prefix`]. Every key passed to
/// [`get`](AsyncTransaction::get), [`set`](AsyncTransaction::set),
/// [`delete`](AsyncTransaction::delete), and
/// [`get_range`](AsyncTransaction::get_range) is sent to the server with the
/// prefix prepended; results from `get_range` have the prefix stripped so
/// application code works entirely with prefix-relative keys.
///
/// # Per-transaction metrics
///
/// [`commit`](AsyncTransaction::commit) returns a [`TransactionMetrics`] value
/// with per-transaction read/write counts and commit latency:
///
/// ```no_run
/// # async fn example() -> fdb_gateway_client::Result<()> {
/// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
///
/// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
/// let mut tr = client.begin().await?;
/// tr.set(&[(Key::from("k"), Value::from("v"))]).await?;
/// let metrics = tr.commit().await?;
/// println!("written={} latency={:.1}ms", metrics.keys_written, metrics.commit_latency_ms);
/// # Ok(())
/// # }
/// ```
///
/// When using [`transactional`](crate::AsyncFdbGatewayClient::transactional),
/// capture the metrics returned by `commit()` inside the closure to get
/// `conflict_retries` as well:
///
/// ```no_run
/// # async fn example() -> fdb_gateway_client::Result<()> {
/// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value, TransactionMetrics};
///
/// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
/// let metrics = client.transactional(|mut tr| async move {
///     tr.set(&[(Key::from("k"), Value::from("v"))]).await?;
///     tr.commit().await
/// }).await?;
/// println!("retries={}", metrics.conflict_retries);
/// # Ok(())
/// # }
/// ```
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> fdb_gateway_client::Result<()> {
/// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
///
/// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
///
/// // Plain transaction
/// let mut tr = client.begin().await?;
/// tr.set(&[(Key::from("k"), Value::from("v"))]).await?;
/// let vals = tr.get(&[Key::from("k")]).await?;
/// assert_eq!(vals[0], Some(Value::from("v")));
/// tr.commit().await?;
///
/// // Keyspace-scoped transaction
/// let mut tr = client.begin_with_prefix(Key::from_tuple(("users",))).await?;
/// tr.set(&[(Key::from_tuple((42i64, "name")), Value::from("Alice"))]).await?;
/// // stored as ("users", 42, "name")
/// tr.commit().await?;
/// # Ok(())
/// # }
/// ```
pub struct AsyncTransaction {
    pub(crate) stub: Stub,
    pub(crate) id: String,
    pub(crate) finished: bool,
    prefix: Option<Bytes>,
    // Per-transaction counters
    keys_read: u64,
    keys_written: u64,
    keys_deleted: u64,
    range_results: Arc<AtomicU64>, // shared with get_range() streams ('static bound)
    pub(crate) conflict_retries: u64,
}

impl AsyncTransaction {
    pub(crate) fn new(stub: Stub, id: String) -> Self {
        Self {
            stub,
            id,
            finished: false,
            prefix: None,
            keys_read: 0,
            keys_written: 0,
            keys_deleted: 0,
            range_results: Arc::new(AtomicU64::new(0)),
            conflict_retries: 0,
        }
    }

    pub(crate) fn new_with_prefix(stub: Stub, id: String, prefix: Bytes) -> Self {
        Self {
            stub,
            id,
            finished: false,
            prefix: Some(prefix),
            keys_read: 0,
            keys_written: 0,
            keys_deleted: 0,
            range_results: Arc::new(AtomicU64::new(0)),
            conflict_retries: 0,
        }
    }

    fn prefixed(&self, k: &Key) -> Key {
        match &self.prefix {
            None => k.clone(),
            Some(p) => {
                let mut v = Vec::with_capacity(p.len() + k.0.len());
                v.extend_from_slice(p);
                v.extend_from_slice(&k.0);
                Key(Bytes::from(v))
            }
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
        self.get_inner(keys, false).await
    }

    /// Snapshot read: fetch keys without adding them to the read conflict set.
    ///
    /// Identical to [`get`](Self::get) but the server does not track these keys
    /// in the transaction's read conflict range — concurrent writes to these
    /// keys will not cause an `ABORTED` conflict. Useful for read-heavy
    /// workloads where you want to observe current state without risking
    /// conflicts.
    pub async fn get_snapshot(&mut self, keys: &[Key]) -> Result<Vec<Option<Value>>> {
        self.get_inner(keys, true).await
    }

    async fn get_inner(&mut self, keys: &[Key], snapshot: bool) -> Result<Vec<Option<Value>>> {
        let resp = self
            .stub
            .get(GetRequest {
                transaction_id: self.id.clone(),
                keys: keys
                    .iter()
                    .map(|k| proto::Key {
                        packed: self.prefixed(k).0.to_vec(),
                    })
                    .collect(),
                snapshot,
            })
            .await?
            .into_inner();

        self.keys_read += keys.len() as u64;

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
                            packed: self.prefixed(k).0.to_vec(),
                        }),
                        value: v.0.to_vec(),
                    })
                    .collect(),
            })
            .await?;
        self.keys_written += entries.len() as u64;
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
                        packed: self.prefixed(k).0.to_vec(),
                    })
                    .collect(),
            })
            .await?;
        self.keys_deleted += keys.len() as u64;
        Ok(())
    }

    // ── Atomic mutations ──────────────────────────────────────────────────────

    async fn mutate_raw(&mut self, op: ProtoMutationType, key: Key, param: Vec<u8>) -> Result<()> {
        self.stub
            .mutate(MutateRequest {
                transaction_id: self.id.clone(),
                mutation_type: op as i32,
                key: Some(proto::Key {
                    packed: self.prefixed(&key).0.to_vec(),
                }),
                param,
            })
            .await?;
        Ok(())
    }

    /// Atomically add `delta` to the 8-byte little-endian integer stored at `key`.
    ///
    /// The key must already contain an 8-byte value, or must not exist yet (in
    /// which case it is treated as zero). Use negative `delta` to decrement.
    pub async fn add(&mut self, key: Key, delta: i64) -> Result<()> {
        self.mutate_raw(ProtoMutationType::Add, key, delta.to_le_bytes().to_vec())
            .await
    }

    /// Atomically bitwise-AND the value at `key` with `mask`.
    pub async fn bit_and(&mut self, key: Key, mask: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::BitAnd, key, mask.0.to_vec())
            .await
    }

    /// Atomically bitwise-OR the value at `key` with `operand`.
    pub async fn bit_or(&mut self, key: Key, operand: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::BitOr, key, operand.0.to_vec())
            .await
    }

    /// Atomically bitwise-XOR the value at `key` with `operand`.
    pub async fn bit_xor(&mut self, key: Key, operand: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::BitXor, key, operand.0.to_vec())
            .await
    }

    /// Atomically append `suffix` to the value at `key`, if the result fits
    /// within FDB's value size limit.
    pub async fn append_if_fits(&mut self, key: Key, suffix: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::AppendIfFits, key, suffix.0.to_vec())
            .await
    }

    /// Atomically set `key` to the lexicographic maximum of its current value
    /// and `candidate`.
    pub async fn atomic_max(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::Max, key, candidate.0.to_vec())
            .await
    }

    /// Atomically set `key` to the lexicographic minimum of its current value
    /// and `candidate`.
    pub async fn atomic_min(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::Min, key, candidate.0.to_vec())
            .await
    }

    /// Atomically set `key` to the byte-wise maximum of its current value and
    /// `candidate`.
    pub async fn byte_max(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::ByteMax, key, candidate.0.to_vec())
            .await
    }

    /// Atomically set `key` to the byte-wise minimum of its current value and
    /// `candidate`.
    pub async fn byte_min(&mut self, key: Key, candidate: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::ByteMin, key, candidate.0.to_vec())
            .await
    }

    /// Atomically clear `key` if its current value equals `expected`.
    ///
    /// If the current value does not match, the key is left unchanged.
    pub async fn compare_and_clear(&mut self, key: Key, expected: Value) -> Result<()> {
        self.mutate_raw(ProtoMutationType::CompareAndClear, key, expected.0.to_vec())
            .await
    }

    /// Set `key` to `value` where the key contains a 10-byte versionstamp
    /// placeholder (filled in by FDB at commit time).
    ///
    /// The key must contain 10 zero bytes as a placeholder for the versionstamp,
    /// followed by a 4-byte little-endian integer indicating the byte offset
    /// of the placeholder within the key. FDB replaces the placeholder with
    /// the actual 80-bit versionstamp when the transaction commits.
    pub async fn set_versionstamped_key(&mut self, key: Key, value: Value) -> Result<()> {
        self.mutate_raw(
            ProtoMutationType::SetVersionstampedKey,
            key,
            value.0.to_vec(),
        )
        .await
    }

    /// Set `key` to `value` where the value contains a 10-byte versionstamp
    /// placeholder (filled in by FDB at commit time).
    ///
    /// The value must contain 10 zero bytes as a placeholder for the versionstamp,
    /// followed by a 4-byte little-endian integer indicating the byte offset
    /// of the placeholder within the value.
    pub async fn set_versionstamped_value(&mut self, key: Key, value: Value) -> Result<()> {
        self.mutate_raw(
            ProtoMutationType::SetVersionstampedValue,
            key,
            value.0.to_vec(),
        )
        .await
    }

    /// Atomically delete all keys in the range `[low, high)`.
    ///
    /// This is a server-side range deletion — far more efficient than fetching
    /// and deleting individual keys. The deletion is applied within this
    /// transaction; it takes effect when the transaction is committed.
    pub async fn clear_range(&mut self, low: Key, high: Key) -> Result<()> {
        self.stub
            .clear_range(ClearRangeRequest {
                transaction_id: self.id.clone(),
                low: Some(proto::Key {
                    packed: self.prefixed(&low).0.to_vec(),
                }),
                high: Some(proto::Key {
                    packed: self.prefixed(&high).0.to_vec(),
                }),
            })
            .await?;
        Ok(())
    }

    /// Atomically delete all keys with the given prefix.
    ///
    /// Equivalent to `clear_range(prefix, strinc(prefix))`. When a keyspace
    /// prefix is set on this transaction, the bounds are computed on the full
    /// key (keyspace prefix + `prefix`), so the deletion covers exactly the
    /// keys that would be returned by `get_range_prefix(prefix, ...)`.
    ///
    /// # Panics
    ///
    /// Panics if every byte of the (prefixed) key is `0xFF`.
    pub async fn clear_range_prefix(&mut self, prefix: Key) -> Result<()> {
        let low_bytes = self.prefixed(&prefix).0.to_vec();
        let high_bytes = strinc(&low_bytes).expect("prefix must not be all 0xFF bytes");
        self.stub
            .clear_range(ClearRangeRequest {
                transaction_id: self.id.clone(),
                low: Some(proto::Key { packed: low_bytes }),
                high: Some(proto::Key { packed: high_bytes }),
            })
            .await?;
        Ok(())
    }

    /// Stream all key-value pairs whose keys begin with `prefix`.
    ///
    /// Equivalent to `get_range(prefix, strinc(prefix), opts)`. When a keyspace
    /// prefix is set on this transaction, the bounds are computed on the full
    /// key so the scan covers all keys under `keyspace_prefix + prefix`; the
    /// returned keys have the keyspace prefix stripped (same as `get_range`),
    /// but the `prefix` argument bytes remain.
    ///
    /// # Panics
    ///
    /// Panics if every byte of the (prefixed) key is `0xFF`.
    pub async fn get_range_prefix(
        &mut self,
        prefix: Key,
        opts: RangeOptions,
    ) -> Result<KeyValueStream> {
        let low_bytes = self.prefixed(&prefix).0.to_vec();
        let high_bytes = strinc(&low_bytes).expect("prefix must not be all 0xFF bytes");
        self.get_range_raw(low_bytes, high_bytes, opts).await
    }

    /// Stream key-value pairs in the range `[low, high)`.
    ///
    /// Returns a [`KeyValueStream`] — a lazy, page-flattened stream of
    /// `(Key, Value)` pairs. The server sends results in pages whose size is
    /// controlled by [`RangeOptions::page_size`]; this stream yields individual
    /// pairs regardless of page boundaries.
    ///
    /// Range results are counted in [`TransactionMetrics::range_results`] as
    /// items are consumed from the stream, so the stream must be fully driven
    /// before `commit()` to get an accurate count.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, RangeOptions};
    /// use futures::StreamExt;
    ///
    /// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
    /// let mut tr = client.begin().await?;
    ///
    /// let mut stream = tr.get_range(
    ///     Key::from("users/"),
    ///     Key::from("users0"),  // exclusive upper bound — \x30 > all "users/..." keys
    ///     RangeOptions { limit: 100, ..Default::default() },
    /// ).await?;
    ///
    /// while let Some(item) = stream.next().await {
    ///     let (key, val) = item?;
    ///     println!("{:?} = {:?}", key, val);
    /// }
    /// tr.commit().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn get_range(
        &mut self,
        low: Key,
        high: Key,
        opts: RangeOptions,
    ) -> Result<KeyValueStream> {
        let low_bytes = self.prefixed(&low).0.to_vec();
        let high_bytes = self.prefixed(&high).0.to_vec();
        self.get_range_raw(low_bytes, high_bytes, opts).await
    }

    /// Internal: send a `GetRange` RPC with already-absolute (pre-prefixed) bounds.
    ///
    /// The keyspace prefix is still stripped from the returned keys.
    async fn get_range_raw(
        &mut self,
        low_bytes: Vec<u8>,
        high_bytes: Vec<u8>,
        opts: RangeOptions,
    ) -> Result<KeyValueStream> {
        let streaming = self
            .stub
            .get_range(GetRangeRequest {
                transaction_id: self.id.clone(),
                low: Some(proto::Key { packed: low_bytes }),
                high: Some(proto::Key { packed: high_bytes }),
                limit: opts.limit,
                descending: opts.descending,
                page_size: opts.page_size,
                snapshot: opts.snapshot,
            })
            .await?
            .into_inner();

        let prefix = self.prefix.clone();
        let range_counter = Arc::clone(&self.range_results);
        let flat: KeyValueStream = Box::pin(
            streaming
                .map_err(crate::error::Error::Status)
                .map_ok(move |page| {
                    let prefix = prefix.clone();
                    let n = page.results.len() as u64;
                    range_counter.fetch_add(n, Ordering::Relaxed);
                    futures::stream::iter(page.results.into_iter().map(move |kv| {
                        let raw = Key(Bytes::from(kv.key.map(|k| k.packed).unwrap_or_default()));
                        let key = match &prefix {
                            None => raw,
                            Some(p) => Key(raw.0.slice(p.len()..)),
                        };
                        let val = Value(Bytes::from(kv.value));
                        Ok::<_, crate::error::Error>((key, val))
                    }))
                })
                .try_flatten(),
        );

        Ok(flat)
    }

    /// Scan a primary range and, for each matched key, apply `mapper` to fetch a
    /// secondary range — all in a single FDB server-side round-trip.
    ///
    /// The mapper is an opaque FDB tuple-encoded byte string using the
    /// `{K[N]}` and `{...}` placeholder syntax.  Construct it with
    /// [`crate::tuple::pack`].
    ///
    /// Both `low` and `high` receive the keyspace prefix before being sent to
    /// the gateway.  All returned keys (primary, range bounds, and secondary)
    /// have the prefix stripped.
    pub async fn get_mapped_range(
        &mut self,
        low: Key,
        high: Key,
        mapper: impl Into<Bytes>,
        opts: RangeOptions,
    ) -> Result<MappedKeyValueStream> {
        let low_bytes = self.prefixed(&low).0.to_vec();
        let high_bytes = self.prefixed(&high).0.to_vec();
        let mapper_bytes = mapper.into().to_vec();

        let streaming = self
            .stub
            .get_mapped_range(GetMappedRangeRequest {
                transaction_id: self.id.clone(),
                low: Some(proto::Key { packed: low_bytes }),
                high: Some(proto::Key { packed: high_bytes }),
                mapper: mapper_bytes,
                limit: opts.limit,
                descending: opts.descending,
                page_size: opts.page_size,
                snapshot: opts.snapshot,
            })
            .await?
            .into_inner();

        let prefix = self.prefix.clone();

        let flat: MappedKeyValueStream = Box::pin(
            streaming
                .map_err(crate::error::Error::Status)
                .map_ok(move |page| {
                    let prefix = prefix.clone();
                    futures::stream::iter(page.results.into_iter().map(move |mkv| {
                        let prefix = prefix.clone();
                        let strip = |raw_bytes: Vec<u8>| -> Key {
                            let raw = Key(Bytes::from(raw_bytes));
                            match &prefix {
                                None => raw,
                                Some(p) => Key(raw.0.slice(p.len()..)),
                            }
                        };
                        let key = strip(mkv.key.map(|k| k.packed).unwrap_or_default());
                        let value = Value(Bytes::from(mkv.value));
                        let begin_range =
                            strip(mkv.begin_range.map(|k| k.packed).unwrap_or_default());
                        let end_range = strip(mkv.end_range.map(|k| k.packed).unwrap_or_default());
                        let mapped = mkv
                            .mapped
                            .into_iter()
                            .map(|kv| {
                                let k = strip(kv.key.map(|k| k.packed).unwrap_or_default());
                                let v = Value(Bytes::from(kv.value));
                                (k, v)
                            })
                            .collect();
                        Ok::<_, crate::error::Error>(MappedKeyValue {
                            key,
                            value,
                            begin_range,
                            end_range,
                            mapped,
                        })
                    }))
                })
                .try_flatten(),
        );
        Ok(flat)
    }

    // ── Read-version pinning ─────────────────────────────────────────────────

    /// Return the read version for this transaction.
    ///
    /// Forces a GRV fetch from the FDB sequencer if the read version has not
    /// yet been obtained. The returned version can be passed to
    /// [`set_read_version`](Self::set_read_version) on another transaction to
    /// share a consistent snapshot.
    pub async fn get_read_version(&mut self) -> Result<i64> {
        let resp = self
            .stub
            .get_read_version(GetReadVersionRequest {
                transaction_id: self.id.clone(),
            })
            .await?
            .into_inner();
        Ok(resp.version)
    }

    /// Pin this transaction to a specific read version.
    ///
    /// Bypasses the FDB sequencer — the transaction sees the database exactly
    /// as it was at `version`. Pass a version obtained from
    /// [`get_read_version`](Self::get_read_version) on another transaction to
    /// share a consistent snapshot across multiple transactions.
    pub async fn set_read_version(&mut self, version: i64) -> Result<()> {
        self.stub
            .set_read_version(SetReadVersionRequest {
                transaction_id: self.id.clone(),
                version,
            })
            .await?;
        Ok(())
    }

    /// Commit the transaction. Consumes `self` to prevent further use.
    ///
    /// Returns [`TransactionMetrics`] with per-transaction read/write counts
    /// and commit latency. `conflict_retries` is non-zero only when this
    /// transaction was obtained via
    /// [`transactional`](crate::AsyncFdbGatewayClient::transactional).
    pub async fn commit(mut self) -> Result<TransactionMetrics> {
        self.finished = true;
        let start = Instant::now();
        let resp: CommitResponse = self
            .stub
            .commit(CommitRequest {
                transaction_id: self.id.clone(),
            })
            .await?
            .into_inner();
        let versionstamp = if resp.versionstamp.is_empty() {
            None
        } else {
            Some(Bytes::from(resp.versionstamp))
        };
        Ok(TransactionMetrics {
            keys_read: self.keys_read,
            keys_written: self.keys_written,
            keys_deleted: self.keys_deleted,
            range_results: self.range_results.load(Ordering::Relaxed),
            commit_latency_ms: start.elapsed().as_secs_f64() * 1000.0,
            conflict_retries: self.conflict_retries,
            versionstamp,
        })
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
