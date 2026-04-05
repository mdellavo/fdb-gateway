//! FDB tuple layer encoding and decoding.
//!
//! The [FDB tuple layer] encodes heterogeneous values into byte strings that
//! sort lexicographically in the same order as their logical contents. Use it
//! to build composite keys where prefix scans and range queries work correctly
//! without any server-side knowledge of the key structure.
//!
//! [FDB tuple layer]: https://github.com/apple/foundationdb/blob/main/design/tuple.md
//!
//! # Supported types
//!
//! Any Rust type that implements [`ToBytes`] can be packed. The following are
//! provided by `fdb_tuple` out of the box:
//!
//! | Rust type | FDB type code |
//! |---|---|
//! | `&str` / `String` | UTF-8 string (`0x02`) |
//! | `i8`…`i64`, `u8`…`u64` | variable-length integer (`0x0c`–`0x1c`) |
//! | `f32` | single-precision float (`0x20`) |
//! | `f64` | double-precision float (`0x21`) |
//! | `bool` | boolean (`0x26` / `0x27`) |
//! | `&[u8]`, `Vec<u8>`, `[u8; N]` | byte string (`0x01`) |
//! | `()` | empty tuple |
//! | `(A, B, …)` up to 13 elements | nested tuple (`0x05`) |
//!
//! # Packing
//!
//! Pass any value (or tuple) that implements [`ToBytes`] to [`pack`]:
//!
//! ```
//! use fdb_gateway_client::tuple;
//!
//! // Single element (1-tuple)
//! let bytes = tuple::pack(("users",));
//!
//! // Multi-element tuple
//! let bytes = tuple::pack(("users", 42i64, "name"));
//!
//! // Or use Key::from_tuple directly:
//! use fdb_gateway_client::Key;
//! let key = Key::from_tuple(("users", 42i64, "name"));
//! ```
//!
//! # Unpacking
//!
//! Provide the expected Rust type as a type parameter to [`unpack`]. The type
//! must implement [`FromBytes`].
//!
//! ```
//! use fdb_gateway_client::tuple;
//!
//! let bytes = tuple::pack(("users", 42i64, "name"));
//! let (ns, id, field): (String, i64, String) = tuple::unpack(&bytes).unwrap();
//! assert_eq!(ns, "users");
//! assert_eq!(id, 42);
//! assert_eq!(field, "name");
//! ```
//!
//! Or call [`crate::Key::unpack_tuple`] to decode directly from a [`crate::Key`]:
//!
//! ```
//! use fdb_gateway_client::Key;
//!
//! let key = Key::from_tuple(("metrics", 1_700_000_000u64));
//! let (ns, ts): (String, u64) = key.unpack_tuple().unwrap();
//! assert_eq!(ns, "metrics");
//! ```

pub use fdb_tuple::from_bytes::Error as UnpackError;
pub use fdb_tuple::from_bytes::ErrorKind as UnpackErrorKind;
pub use fdb_tuple::from_bytes::FromBytes;
pub use fdb_tuple::to_bytes::ToBytes;

/// Encode a value using the FDB tuple layer.
///
/// `value` is typically a Rust tuple like `("ns", 42i64)`. Any type
/// implementing [`ToBytes`] is accepted, including scalars wrapped in a
/// 1-tuple: `("prefix",)`.
///
/// # Example
///
/// ```
/// use fdb_gateway_client::tuple;
///
/// let b1 = tuple::pack(("users", 42i64));
/// let b2 = tuple::pack(("users", 43i64));
/// assert!(b1 < b2, "keys sort correctly");
/// ```
pub fn pack<T: ToBytes>(value: T) -> Vec<u8> {
    fdb_tuple::to_bytes(value)
}

/// Decode FDB-tuple-encoded bytes into a typed Rust value.
///
/// The type `T` must implement [`FromBytes`]. All bytes must be consumed;
/// trailing bytes that are not part of the expected type return
/// [`UnpackErrorKind::ExtraData`].
///
/// # Errors
///
/// Returns [`UnpackError`] if the bytes do not match the expected type or are
/// malformed.
///
/// # Example
///
/// ```
/// use fdb_gateway_client::tuple;
///
/// let bytes = tuple::pack(("ns", 7i32, true));
/// let (ns, n, flag): (String, i32, bool) = tuple::unpack(&bytes).unwrap();
/// assert_eq!((ns.as_str(), n, flag), ("ns", 7, true));
/// ```
pub fn unpack<T: FromBytes>(bytes: &[u8]) -> Result<T, UnpackError> {
    fdb_tuple::from_bytes(bytes)
}
