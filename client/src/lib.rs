//! # fdb-gateway-client
//!
//! Rust client library for **fdb-gateway** — a Rust/tonic gRPC gateway for
//! [FoundationDB](https://www.foundationdb.org/).
//!
//! ## Architecture
//!
//! ```text
//! your code  ──gRPC──►  fdb-gateway (Rust)  ──FDB C API──►  FoundationDB
//! ```
//!
//! The gateway holds server-side FDB transactions identified by UUID. This
//! crate does **not** depend on the FoundationDB client library — keys are raw
//! bytes and the server treats them opaquely.
//!
//! ## Client flavours
//!
//! | Type | Use when |
//! |---|---|
//! | [`AsyncFdbGatewayClient`] | Inside a Tokio runtime (recommended) |
//! | [`FdbGatewayClient`] | Sync / non-async contexts |
//!
//! Both expose identical operations. The sync client wraps the async one with
//! a dedicated single-thread Tokio runtime.
//!
//! ## Transactions
//!
//! Every read and write happens inside a transaction ([`AsyncTransaction`] /
//! [`Transaction`]). Transactions are server-side: the gateway assigns a UUID
//! and holds the FDB transaction until the client commits or rolls back.
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
//!
//! let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
//!
//! // Write — tuple keys sort correctly across all component types
//! let mut tr = client.begin().await?;
//! tr.set(&[
//!     (Key::from_tuple(("users", 42i64, "name")), Value::from("Alice")),
//!     (Key::from_tuple(("users", 42i64, "age")),  Value::from("30")),
//! ]).await?;
//! tr.commit().await?;
//!
//! // Read
//! let mut tr = client.begin().await?;
//! let vals = tr.get(&[Key::from_tuple(("users", 42i64, "name"))]).await?;
//! println!("{:?}", vals[0]); // Some(Value("Alice"))
//! tr.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Range scans
//!
//! [`AsyncTransaction::get_range`] returns a lazy [`KeyValueStream`] that
//! transparently pages through results from the server.
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::{AsyncFdbGatewayClient, Key, RangeOptions};
//! use futures::StreamExt;
//!
//! let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
//! let mut tr = client.begin().await?;
//!
//! let mut stream = tr.get_range(
//!     Key::from_tuple(("users",)),
//!     Key::from_tuple(("users\x00",)),  // exclusive upper bound
//!     RangeOptions { limit: 100, ..Default::default() },
//! ).await?;
//!
//! while let Some(item) = stream.next().await {
//!     let (key, val) = item?;
//!     let (_, id, field): (String, i64, String) = key.unpack_tuple().unwrap();
//!     println!("{id}/{field} = {:?}", val);
//! }
//! tr.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Pipeline
//!
//! A pipeline bundles multiple commands (get, set, delete, get_range) into a
//! **single round-trip**. The server executes them sequentially in one FDB
//! transaction and commits implicitly at the end (or at an explicit
//! [`.commit()`](PipelineBuilder::commit) if you add one).
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value, PipelineResult};
//!
//! let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
//!
//! let results = client
//!     .pipeline()
//!     .set(&[(Key::from_tuple(("k1",)), Value::from("v1")),
//!            (Key::from_tuple(("k2",)), Value::from("v2"))])
//!     .get(&[Key::from_tuple(("k1",)), Key::from_tuple(("k2",))])
//!     .execute()
//!     .await?;
//!
//! // results[0] = PipelineResult::Set
//! // results[1] = PipelineResult::Get([Some("v1"), Some("v2")])
//! // results[2] = PipelineResult::Commit  (implicit)
//! if let PipelineResult::Get(vals) = &results[1] {
//!     println!("{:?}", vals[0]); // Some(Value("v1"))
//! }
//! # Ok(())
//! # }
//! ```
//!
//! ## Keyspace prefixes
//!
//! [`AsyncFdbGatewayClient::begin_with_prefix`] (and its sync counterpart
//! [`FdbGatewayClient::begin_with_prefix`]) opens a transaction scoped to a
//! key prefix. Every key sent to the server is prepended with the prefix bytes,
//! and results returned by [`AsyncTransaction::get_range`] have the prefix
//! stripped — so application code works entirely with prefix-relative keys.
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value, RangeOptions};
//! use futures::StreamExt;
//!
//! let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
//!
//! let mut tr = client.begin_with_prefix(Key::from_tuple(("users",))).await?;
//! tr.set(&[
//!     (Key::from_tuple((42i64, "name")), Value::from("Alice")),
//!     (Key::from_tuple((42i64, "age")),  Value::from("30")),
//! ]).await?;
//! // keys stored as ("users", 42i64, "name") and ("users", 42i64, "age")
//! tr.commit().await?;
//!
//! // Range scan — bounds and results are prefix-relative
//! let mut tr = client.begin_with_prefix(Key::from_tuple(("users",))).await?;
//! let mut stream = tr.get_range(
//!     Key::from_tuple((42i64,)),
//!     Key::from_tuple((43i64,)),
//!     RangeOptions::default(),
//! ).await?;
//! while let Some(item) = stream.next().await {
//!     let (key, val) = item?;
//!     let (id, field): (i64, String) = key.unpack_tuple().unwrap();
//!     println!("{id}/{field} = {:?}", val);
//! }
//! tr.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Conflict retry
//!
//! [`AsyncFdbGatewayClient::transactional`] (and its sync counterpart) wraps a
//! closure and automatically retries when FDB reports a conflict (`ABORTED`
//! status). The closure must call `commit()` before returning `Ok`.
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
//!
//! let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
//!
//! client.transactional(|mut tr| async move {
//!     tr.set(&[(Key::from_tuple(("counter",)), Value::from("1"))]).await?;
//!     tr.commit().await
//! }).await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## TLS and JWT authentication
//!
//! Use [`AsyncFdbGatewayClient::connect_tls`] for encrypted connections and
//! [`AsyncFdbGatewayClient::with_token`] to attach a JWT bearer token:
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::AsyncFdbGatewayClient;
//!
//! // TLS only
//! let client = AsyncFdbGatewayClient::connect_tls(
//!     "https://gateway.example.com:50051",
//!     b"-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n",
//! ).await?;
//!
//! // TLS + JWT
//! let client = AsyncFdbGatewayClient::connect_tls(
//!     "https://gateway.example.com:50051",
//!     b"-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n",
//! ).await?
//! .with_token("eyJhbGci...");
//! # Ok(())
//! # }
//! ```
//!
//! ## Key encoding — tuple layer
//!
//! The [`mod@tuple`] module implements the [FDB tuple layer]: a byte encoding that
//! preserves lexicographic sort order across mixed types. Use
//! [`Key::from_tuple`] to build keys and [`Key::unpack_tuple`] to decode them.
//!
//! ```
//! use fdb_gateway_client::Key;
//!
//! // Build a composite key
//! let key = Key::from_tuple(("users", 42i64, "email"));
//!
//! // Decode it back
//! let (ns, id, field): (String, i64, String) = key.unpack_tuple().unwrap();
//! assert_eq!((ns.as_str(), id, field.as_str()), ("users", 42, "email"));
//!
//! // Range covering all keys under "users/"
//! let low  = Key::from_tuple(("users",));
//! let high = Key::from_tuple(("users\x00",));
//! ```
//!
//! See the [`mod@tuple`] module docs for the full list of supported types and
//! standalone [`tuple::pack`] / [`tuple::unpack`] functions.
//!
//! [FDB tuple layer]: https://github.com/apple/foundationdb/blob/main/design/tuple.md
//!
//! ## Sync client
//!
//! ```no_run
//! use fdb_gateway_client::{FdbGatewayClient, Key, Value};
//!
//! let client = FdbGatewayClient::connect("http://localhost:50051").unwrap();
//!
//! let mut tr = client.begin().unwrap();
//! tr.set(&[(Key::from_tuple(("hello",)), Value::from("world"))]).unwrap();
//! tr.commit().unwrap();
//!
//! let mut tr = client.begin().unwrap();
//! let vals = tr.get(&[Key::from_tuple(("hello",))]).unwrap();
//! assert_eq!(vals[0], Some(Value::from("world")));
//! tr.commit().unwrap();
//! ```

pub mod async_client;
pub mod async_transaction;
pub mod client;
pub mod error;
pub mod pipeline;
pub mod transaction;
pub mod tuple;
pub mod types;

mod interceptor;
mod otel;
mod proto {
    tonic::include_proto!("fdb_gateway.v1");
}

pub use async_client::AsyncFdbGatewayClient;
pub use async_transaction::MappedKeyValueStream;
pub use async_transaction::{AsyncTransaction, KeyValueStream};
pub use client::{FdbGatewayClient, SyncPipelineBuilder};
pub use error::{Error, Result};
pub use pipeline::{PipelineBuilder, PipelineResult};
pub use transaction::Transaction;
pub use types::{Key, MappedKeyValue, RangeOptions, TransactionMetrics, Value};

/// FDB transaction option flags passed to [`AsyncFdbGatewayClient::begin_with_transaction_options`]
/// and related methods.
///
/// All boolean fields default to `false` (option not applied).
/// Optional integer fields are only sent when `Some(value)`.
pub use proto::TransactionOptions as FdbTransactionOptions;
