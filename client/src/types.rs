use bytes::Bytes;

/// Opaque key bytes, sent to and received from the gateway unchanged.
///
/// Callers are responsible for encoding (e.g. FDB tuple packing). This crate
/// does not depend on the FoundationDB client library.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Key(pub Bytes);

/// Raw value bytes stored in FoundationDB.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Value(pub Bytes);

impl Key {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

impl Value {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Bytes {
        self.0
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

/// Options for a `get_range` call.
#[derive(Debug, Clone, Default)]
pub struct RangeOptions {
    /// Maximum total results to return. `0` means no limit.
    pub limit: i32,
    /// Iterate in descending key order (from `high` towards `low`).
    pub descending: bool,
    /// Server-side streaming page size hint. `0` uses the server default (1000).
    pub page_size: i32,
}
