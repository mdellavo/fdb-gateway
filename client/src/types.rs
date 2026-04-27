use bytes::Bytes;

use crate::tuple::{FromBytes, ToBytes, UnpackError};

/// Opaque key bytes sent to and received from the gateway unchanged.
///
/// The gateway stores and sorts keys lexicographically without interpreting
/// their contents. Use any encoding that produces the sort order you want.
/// The [FDB tuple layer] is a common choice.
///
/// [FDB tuple layer]: https://github.com/apple/foundationdb/blob/main/design/tuple.md
///
/// # Constructing keys
///
/// Use [`Key::from_tuple`] to build composite keys from typed components — the
/// resulting bytes sort correctly for prefix scans and range queries:
///
/// ```
/// use fdb_gateway_client::Key;
///
/// let key = Key::from_tuple(("users", 42i64, "name"));
///
/// // Range: all keys under ("users",)
/// let low  = Key::from_tuple(("users",));
/// let high = Key::from_tuple(("users\x00",));
/// assert!(low.as_bytes() < high.as_bytes());
/// ```
///
/// `Key` also implements `From` for raw bytes when you already have
/// pre-encoded data:
///
/// ```
/// use fdb_gateway_client::Key;
///
/// let k1 = Key::from("raw-string-key");
/// let k2 = Key::from(b"binary\x00key".as_slice());
/// let k3 = Key::from(vec![0x01, 0x02, 0x03]);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Key(pub Bytes);

/// Raw value bytes stored in FoundationDB.
///
/// # Constructing values
///
/// `Value` implements `From` for `&str`, `&[u8]`, `Vec<u8>`, and `bytes::Bytes`:
///
/// ```
/// use fdb_gateway_client::Value;
///
/// let v1 = Value::from("hello");
/// let v2 = Value::from(42u64.to_be_bytes().as_slice());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Value(pub Bytes);

impl Key {
    /// Borrow the raw key bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume the key and return the underlying [`Bytes`].
    pub fn into_bytes(self) -> Bytes {
        self.0
    }

    /// Encode a tuple value as a key using the [FDB tuple layer].
    ///
    /// This is the primary way to build composite keys. Pass a Rust tuple
    /// whose elements implement [`crate::tuple::ToBytes`].
    ///
    /// [FDB tuple layer]: https://github.com/apple/foundationdb/blob/main/design/tuple.md
    ///
    /// # Example
    ///
    /// ```
    /// use fdb_gateway_client::Key;
    ///
    /// let key = Key::from_tuple(("users", 42i64, "profile"));
    ///
    /// // Range: all keys under "users/"
    /// let low  = Key::from_tuple(("users",));
    /// let high = Key::from_tuple(("users\x00",));
    /// assert!(low.as_bytes() < high.as_bytes());
    /// ```
    pub fn from_tuple<T: ToBytes>(value: T) -> Self {
        Key(Bytes::from(crate::tuple::pack(value)))
    }

    /// Construct a `Key` from an arbitrary type using a provided encoder.
    ///
    /// Use this when your custom type does not implement the FDB tuple traits.
    /// The encoder receives the value and must return bytes (e.g. the output of
    /// [`crate::tuple::pack`] after converting your type to supported forms).
    ///
    /// # Example
    ///
    /// ```
    /// use fdb_gateway_client::Key;
    ///
    /// let key = Key::encode_with(
    ///     ("users", 99i64),
    ///     |(ns, id)| fdb_gateway_client::tuple::pack((ns, id)),
    /// );
    /// let (ns, id): (String, i64) = key.unpack_tuple().unwrap();
    /// assert_eq!(ns, "users");
    /// assert_eq!(id, 99);
    /// ```
    pub fn encode_with<T, F, B>(value: T, encoder: F) -> Self
    where
        F: FnOnce(T) -> B,
        B: Into<Bytes>,
    {
        Key(encoder(value).into())
    }

    /// Decode this key's bytes using the [FDB tuple layer].
    ///
    /// The type `T` must implement [`crate::tuple::FromBytes`]. All bytes must
    /// be consumed; extra trailing bytes return an error.
    ///
    /// [FDB tuple layer]: https://github.com/apple/foundationdb/blob/main/design/tuple.md
    ///
    /// # Errors
    ///
    /// Returns [`crate::tuple::UnpackError`] if the bytes do not match `T` or
    /// are malformed.
    ///
    /// # Example
    ///
    /// ```
    /// use fdb_gateway_client::Key;
    ///
    /// let key = Key::from_tuple(("users", 42i64));
    /// let (ns, id): (String, i64) = key.unpack_tuple().unwrap();
    /// assert_eq!(ns, "users");
    /// assert_eq!(id, 42);
    /// ```
    pub fn unpack_tuple<T: FromBytes>(&self) -> Result<T, UnpackError> {
        crate::tuple::unpack(&self.0)
    }
}

impl Value {
    /// Borrow the raw value bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume the value and return the underlying [`Bytes`].
    pub fn into_bytes(self) -> Bytes {
        self.0
    }

    /// Construct a `Value` from an arbitrary type using a provided encoder.
    ///
    /// This is the Rust equivalent of Python's `Value(obj, default=enc)` — a
    /// way to convert a custom type to bytes without a separate step.
    ///
    /// # Example
    ///
    /// ```
    /// use fdb_gateway_client::Value;
    ///
    /// let value = Value::encode_with(42u64, |n: u64| n.to_be_bytes().to_vec());
    /// assert_eq!(value.as_bytes(), &42u64.to_be_bytes());
    /// ```
    pub fn encode_with<T, F, B>(value: T, encoder: F) -> Self
    where
        F: FnOnce(T) -> B,
        B: Into<Bytes>,
    {
        Value(encoder(value).into())
    }
}

macro_rules! impl_from {
    ($t:ty) => {
        impl From<Bytes> for $t {
            fn from(b: Bytes) -> Self {
                Self(b)
            }
        }
        impl From<Vec<u8>> for $t {
            fn from(v: Vec<u8>) -> Self {
                Self(Bytes::from(v))
            }
        }
        impl From<&[u8]> for $t {
            fn from(v: &[u8]) -> Self {
                Self(Bytes::copy_from_slice(v))
            }
        }
        impl From<&str> for $t {
            fn from(s: &str) -> Self {
                Self(Bytes::copy_from_slice(s.as_bytes()))
            }
        }
    };
}

impl_from!(Key);
impl_from!(Value);

/// A single entry returned by [`AsyncTransaction::get_mapped_range`].
///
/// Contains the primary key/value matched by the primary range scan, the actual
/// secondary range FDB resolved, and all key-value pairs from the secondary scan.
#[derive(Debug, Clone)]
pub struct MappedKeyValue {
    /// The matched primary key (prefix-stripped).
    pub key: Key,
    /// The matched primary value.
    pub value: Value,
    /// Actual beginning of the secondary range FDB scanned (prefix-stripped).
    pub begin_range: Key,
    /// Actual end of the secondary range FDB scanned (prefix-stripped).
    pub end_range: Key,
    /// Key-value pairs from the secondary range scan (keys prefix-stripped).
    pub mapped: Vec<(Key, Value)>,
}

/// Per-transaction counters returned by [`AsyncTransaction::commit`] and
/// [`Transaction::commit`].
///
/// All counts reflect activity within a single transaction attempt (the last
/// successful one when using [`AsyncFdbGatewayClient::transactional`]).
///
/// [`AsyncFdbGatewayClient::transactional`]: crate::AsyncFdbGatewayClient::transactional
///
/// # Example
///
/// ```no_run
/// # async fn example() -> fdb_gateway_client::Result<()> {
/// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
///
/// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
/// let mut tr = client.begin().await?;
/// tr.set(&[(Key::from("k"), Value::from("v"))]).await?;
/// let metrics = tr.commit().await?;
/// assert!(metrics.commit_latency_ms > 0.0);
/// assert_eq!(metrics.keys_written, 1);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct TransactionMetrics {
    /// Total keys passed to [`get`](crate::AsyncTransaction::get) calls.
    pub keys_read: u64,
    /// Total entries passed to [`set`](crate::AsyncTransaction::set) calls.
    pub keys_written: u64,
    /// Total keys passed to [`delete`](crate::AsyncTransaction::delete) calls.
    pub keys_deleted: u64,
    /// Total key-value pairs yielded by [`get_range`](crate::AsyncTransaction::get_range).
    pub range_results: u64,
    /// Duration of the `Commit` RPC in milliseconds.
    pub commit_latency_ms: f64,
    /// Retries before this attempt succeeded (0 unless via `transactional()`).
    pub conflict_retries: u64,
    /// The 10-byte committed versionstamp, or `None` for read-only transactions
    /// (those that only read — FDB does not assign a commit version to them).
    /// Always `Some` for write transactions (any transaction that calls `set`,
    /// `delete`, `clear_range`, or any mutation).
    pub versionstamp: Option<bytes::Bytes>,
}

/// Return the first key that is lexicographically greater than all keys with
/// `key` as a byte prefix — equivalent to FDB's `strinc`.
///
/// Increments the last non-`0xFF` byte and truncates any trailing `0xFF`
/// bytes.  Returns `None` if every byte is `0xFF` (cannot happen for valid
/// FDB tuple-packed keys).
pub(crate) fn strinc(key: &[u8]) -> Option<Vec<u8>> {
    let mut v = key.to_vec();
    let mut i = v.len();
    while i > 0 && v[i - 1] == 0xFF {
        i -= 1;
    }
    if i == 0 {
        return None;
    }
    v[i - 1] += 1;
    v.truncate(i);
    Some(v)
}

/// Options that control how [`AsyncTransaction::get_range`] / [`Transaction::get_range`] behaves.
///
/// All fields default to `0` / `false`, which means: no limit, ascending
/// order, and server-default page size.
///
/// [`AsyncTransaction::get_range`]: crate::AsyncTransaction::get_range
/// [`Transaction::get_range`]: crate::Transaction::get_range
///
/// # Example
///
/// ```
/// use fdb_gateway_client::RangeOptions;
///
/// // Descending scan, at most 50 results
/// let opts = RangeOptions { limit: 50, descending: true, ..Default::default() };
/// ```
#[derive(Debug, Clone, Default)]
pub struct RangeOptions {
    /// Maximum total results to return across all pages. `0` means no limit.
    pub limit: i32,
    /// When `true`, iterate in descending key order (from `high` toward `low`).
    pub descending: bool,
    /// Hint to the server for how many results to include per streaming page.
    /// `0` uses the server default (1 000). Tuning this affects memory usage
    /// and the number of round-trips, but not the total results returned.
    pub page_size: i32,
    /// When `true`, the range read is not added to the transaction's read
    /// conflict range — concurrent writers to these keys will not cause this
    /// transaction to be aborted. Useful for read-heavy workloads.
    pub snapshot: bool,
}
