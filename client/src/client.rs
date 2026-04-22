use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::Runtime;

use crate::async_client::AsyncFdbGatewayClient;
use crate::error::{Error, Result};
use crate::pipeline::{PipelineBuilder, PipelineResult};
use crate::proto::TransactionOptions;
use crate::transaction::Transaction;

/// Synchronous gRPC client for fdb-gateway.
///
/// Each method blocks the calling thread. Internally this wraps
/// [`AsyncFdbGatewayClient`] with a dedicated single-thread Tokio runtime.
///
/// **Do not call from within an async context.** Use
/// [`tokio::task::spawn_blocking`] if you need to bridge async and sync code,
/// or use [`AsyncFdbGatewayClient`] directly.
///
/// # Example
///
/// ```no_run
/// use fdb_gateway_client::{FdbGatewayClient, Key, Value};
///
/// let client = FdbGatewayClient::connect("http://localhost:50051").unwrap();
///
/// let mut tr = client.begin().unwrap();
/// tr.set(&[(Key::from("hello"), Value::from("world"))]).unwrap();
/// tr.commit().unwrap();
///
/// let mut tr = client.begin().unwrap();
/// let vals = tr.get(&[Key::from("hello")]).unwrap();
/// tr.commit().unwrap();
/// assert_eq!(vals[0], Some(Value::from("world")));
/// ```
pub struct FdbGatewayClient {
    inner: AsyncFdbGatewayClient,
    rt: Arc<Runtime>,
}

impl FdbGatewayClient {
    /// Connect to the gateway over plaintext HTTP/2.
    pub fn connect(addr: impl Into<String>) -> Result<Self> {
        let rt = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to build tokio runtime"),
        );
        let inner = rt.block_on(AsyncFdbGatewayClient::connect(addr))?;
        Ok(Self { inner, rt })
    }

    /// Connect to the gateway with TLS, trusting `ca_cert_pem` as the root CA.
    pub fn connect_tls(addr: impl Into<String>, ca_cert_pem: &[u8]) -> Result<Self> {
        let rt = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to build tokio runtime"),
        );
        let inner = rt.block_on(AsyncFdbGatewayClient::connect_tls(addr, ca_cert_pem))?;
        Ok(Self { inner, rt })
    }

    /// Attach a JWT bearer token. Returns `self` for builder-style chaining.
    pub fn with_token(self, token: impl Into<String>) -> Self {
        Self {
            inner: self.inner.with_token(token),
            rt: self.rt,
        }
    }

    /// Measure round-trip latency to the gateway.
    pub fn ping(&self) -> Result<Duration> {
        self.rt.block_on(self.inner.ping())
    }

    /// Open a new server-side FDB transaction.
    pub fn begin(&self) -> Result<Transaction> {
        let tr = self.rt.block_on(self.inner.begin())?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a new server-side FDB transaction scoped to a keyspace prefix.
    ///
    /// See [`AsyncFdbGatewayClient::begin_with_prefix`] for full documentation.
    pub fn begin_with_prefix(&self, prefix: crate::Key) -> Result<Transaction> {
        let tr = self.rt.block_on(self.inner.begin_with_prefix(prefix))?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a new server-side FDB transaction scoped to an FDB tenant.
    ///
    /// See [`AsyncFdbGatewayClient::begin_with_tenant`] for full documentation.
    pub fn begin_with_tenant(&self, tenant: &str) -> Result<Transaction> {
        let tr = self.rt.block_on(self.inner.begin_with_tenant(tenant))?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a tenant-scoped transaction with a keyspace prefix.
    ///
    /// See [`AsyncFdbGatewayClient::begin_with_prefix_and_tenant`] for full documentation.
    pub fn begin_with_prefix_and_tenant(
        &self,
        prefix: crate::Key,
        tenant: &str,
    ) -> Result<Transaction> {
        let tr = self
            .rt
            .block_on(self.inner.begin_with_prefix_and_tenant(prefix, tenant))?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a new transaction with explicit FDB transaction option flags.
    ///
    /// See [`AsyncFdbGatewayClient::begin_with_transaction_options`] for full documentation.
    pub fn begin_with_transaction_options(
        &self,
        options: TransactionOptions,
    ) -> Result<Transaction> {
        let tr = self
            .rt
            .block_on(self.inner.begin_with_transaction_options(options))?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a prefix-scoped transaction with explicit FDB transaction option flags.
    pub fn begin_with_prefix_and_transaction_options(
        &self,
        prefix: crate::Key,
        options: TransactionOptions,
    ) -> Result<Transaction> {
        let tr = self.rt.block_on(
            self.inner
                .begin_with_prefix_and_transaction_options(prefix, options),
        )?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a tenant-scoped transaction with explicit FDB transaction option flags.
    pub fn begin_with_tenant_and_transaction_options(
        &self,
        tenant: &str,
        options: TransactionOptions,
    ) -> Result<Transaction> {
        let tr = self.rt.block_on(
            self.inner
                .begin_with_tenant_and_transaction_options(tenant, options),
        )?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Open a transaction with tenant, prefix, and FDB transaction option flags all specified.
    pub fn begin_with_all(
        &self,
        tenant: Option<&str>,
        prefix: Option<crate::Key>,
        options: Option<TransactionOptions>,
    ) -> Result<Transaction> {
        let tr = self
            .rt
            .block_on(self.inner.begin_with_all(tenant, prefix, options))?;
        Ok(Transaction {
            inner: Some(tr),
            rt: Arc::clone(&self.rt),
        })
    }

    /// Block until the given key changes in FDB, then return.
    ///
    /// See [`AsyncFdbGatewayClient::watch`] for full documentation.
    pub fn watch(&self, key: crate::Key) -> Result<()> {
        self.rt.block_on(self.inner.watch(key))
    }

    /// Watch a key inside an FDB tenant.
    ///
    /// See [`AsyncFdbGatewayClient::watch_with_tenant`] for full documentation.
    pub fn watch_with_tenant(&self, key: crate::Key, tenant: &str) -> Result<()> {
        self.rt.block_on(self.inner.watch_with_tenant(key, tenant))
    }

    /// Create a [`PipelineBuilder`] for sending multiple commands in one RPC.
    ///
    /// Call [`PipelineBuilder`] methods to add commands, then call
    /// `execute_sync` on the returned builder.
    pub fn pipeline(&self) -> SyncPipelineBuilder {
        SyncPipelineBuilder {
            inner: self.inner.pipeline(),
            rt: Arc::clone(&self.rt),
        }
    }

    /// Create a [`SyncPipelineBuilder`] scoped to the given FDB tenant.
    pub fn pipeline_with_tenant(&self, tenant: &str) -> SyncPipelineBuilder {
        SyncPipelineBuilder {
            inner: self.inner.pipeline_with_tenant(tenant),
            rt: Arc::clone(&self.rt),
        }
    }

    /// Execute `f` inside a transaction, retrying automatically on FDB
    /// conflicts (`ABORTED` status).
    ///
    /// The closure receives a [`Transaction`] and is responsible for calling
    /// [`Transaction::commit`] before returning `Ok`.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # fn example(client: fdb_gateway_client::FdbGatewayClient) -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{Key, Value};
    ///
    /// client.transactional(|mut tr| {
    ///     tr.set(&[(Key::from("k"), Value::from("v"))])?;
    ///     tr.commit()
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn transactional<F, T>(&self, f: F) -> Result<T>
    where
        F: Fn(Transaction) -> Result<T>,
    {
        let mut retries: u64 = 0;
        loop {
            let mut tr = self.begin()?;
            tr.inner.as_mut().unwrap().conflict_retries = retries;
            match f(tr) {
                Ok(val) => return Ok(val),
                Err(Error::Status(ref s)) if s.code() == tonic::Code::Aborted => {
                    retries += 1;
                    // FDB conflict — retry with a new transaction.
                }
                Err(e) => return Err(e),
            }
        }
    }
}

/// Synchronous wrapper around [`PipelineBuilder`].
///
/// Obtained from [`FdbGatewayClient::pipeline`]. Add commands via the
/// builder methods (which mirror [`PipelineBuilder`]), then call
/// [`execute`](SyncPipelineBuilder::execute) to run the pipeline.
pub struct SyncPipelineBuilder {
    inner: PipelineBuilder,
    rt: Arc<Runtime>,
}

impl SyncPipelineBuilder {
    /// Add a `get` command.
    pub fn get(self, keys: &[crate::types::Key]) -> Self {
        Self {
            inner: self.inner.get(keys),
            rt: self.rt,
        }
    }

    /// Add a `set` command.
    pub fn set(self, entries: &[(crate::types::Key, crate::types::Value)]) -> Self {
        Self {
            inner: self.inner.set(entries),
            rt: self.rt,
        }
    }

    /// Add a `delete` command.
    pub fn delete(self, keys: &[crate::types::Key]) -> Self {
        Self {
            inner: self.inner.delete(keys),
            rt: self.rt,
        }
    }

    /// Add a `get_range` command.
    pub fn get_range(
        self,
        low: crate::types::Key,
        high: crate::types::Key,
        opts: crate::types::RangeOptions,
    ) -> Self {
        Self {
            inner: self.inner.get_range(low, high, opts),
            rt: self.rt,
        }
    }

    /// Add an explicit commit at this position.
    pub fn commit(self) -> Self {
        Self {
            inner: self.inner.commit(),
            rt: self.rt,
        }
    }

    /// Execute the pipeline synchronously.
    pub fn execute(self) -> Result<Vec<PipelineResult>> {
        self.rt.block_on(self.inner.execute())
    }
}
