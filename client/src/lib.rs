//! # fdb-gateway-client
//!
//! Rust client library for [fdb-gateway](https://github.com/your-org/fdb-gateway) —
//! a gRPC gateway for FoundationDB.
//!
//! Provides both an **async** interface ([`AsyncFdbGatewayClient`]) built on
//! Tokio/tonic and a **sync** wrapper ([`FdbGatewayClient`]) for use in
//! non-async contexts.
//!
//! This crate does **not** depend on the FoundationDB client library. Keys are
//! raw bytes; callers are responsible for encoding (e.g. FDB tuple packing).
//!
//! ## Quick start
//!
//! ### Async
//!
//! ```no_run
//! # async fn example() -> fdb_gateway_client::Result<()> {
//! use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value, RangeOptions};
//!
//! let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
//!
//! let mut tr = client.begin().await?;
//! tr.set(&[(Key::from("hello"), Value::from("world"))]).await?;
//! tr.commit().await?;
//!
//! let mut tr = client.begin().await?;
//! let vals = tr.get(&[Key::from("hello")]).await?;
//! assert_eq!(vals[0], Some(Value::from("world")));
//! tr.commit().await?;
//! # Ok(())
//! # }
//! ```
//!
//! ### Sync
//!
//! ```no_run
//! use fdb_gateway_client::{FdbGatewayClient, Key, Value};
//!
//! let client = FdbGatewayClient::connect("http://localhost:50051").unwrap();
//!
//! let mut tr = client.begin().unwrap();
//! tr.set(&[(Key::from("hello"), Value::from("world"))]).unwrap();
//! tr.commit().unwrap();
//! ```

pub mod async_client;
pub mod async_transaction;
pub mod client;
pub mod error;
pub mod pipeline;
pub mod transaction;
pub mod types;

mod interceptor;
mod proto {
    tonic::include_proto!("fdb_gateway.v1");
}

pub use async_client::AsyncFdbGatewayClient;
pub use async_transaction::{AsyncTransaction, KeyValueStream};
pub use client::{FdbGatewayClient, SyncPipelineBuilder};
pub use error::{Error, Result};
pub use pipeline::{PipelineBuilder, PipelineResult};
pub use transaction::Transaction;
pub use types::{Key, RangeOptions, Value};
