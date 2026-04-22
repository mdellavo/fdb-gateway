use std::future::Future;
use std::time::Duration;
use std::time::Instant;

use tonic::codec::CompressionEncoding;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

use bytes::Bytes;

use crate::async_transaction::AsyncTransaction;
use crate::error::{Error, Result};
use crate::interceptor::{BearerInterceptor, Stub};
use crate::pipeline::PipelineBuilder;
use crate::proto::fdb_gateway_client::FdbGatewayClient as ProtoClient;
use crate::proto::{BeginTransactionRequest, PingRequest, TransactionOptions, WatchRequest};
use crate::types::Key;

/// Async gRPC client for fdb-gateway.
///
/// `AsyncFdbGatewayClient` is cheaply cloneable — all clones share the same
/// underlying connection pool.
///
/// # Example
///
/// ```no_run
/// # async fn example() -> fdb_gateway_client::Result<()> {
/// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value, RangeOptions};
///
/// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
///
/// // Simple read-write transaction
/// let mut tr = client.begin().await?;
/// tr.set(&[(Key::from("hello"), Value::from("world"))]).await?;
/// tr.commit().await?;
///
/// // Retry automatically on FDB conflict
/// client.transactional(|mut tr| async move {
///     tr.set(&[(Key::from("counter"), Value::from(&[1u8][..]))]).await?;
///     tr.commit().await
/// }).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct AsyncFdbGatewayClient {
    stub: Stub,
    /// Kept so `with_token` can rebuild the stub from the raw channel.
    channel: Channel,
}

impl AsyncFdbGatewayClient {
    /// Connect to the gateway over plaintext HTTP/2.
    ///
    /// `addr` should be a URI such as `"http://localhost:50051"`.
    pub async fn connect(addr: impl Into<String>) -> Result<Self> {
        let channel = Channel::from_shared(addr.into())
            .map_err(|e| Error::InvalidUri(e.to_string()))?
            .connect()
            .await?;
        Ok(Self::from_channel(channel, None))
    }

    /// Connect to the gateway with TLS, trusting `ca_cert_pem` as the root CA.
    ///
    /// `ca_cert_pem` is the PEM-encoded CA certificate (e.g. from
    /// `scripts/gen-dev-certs.sh`). `addr` should use `https://`.
    pub async fn connect_tls(addr: impl Into<String>, ca_cert_pem: &[u8]) -> Result<Self> {
        let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca_cert_pem));
        let channel = Channel::from_shared(addr.into())
            .map_err(|e| Error::InvalidUri(e.to_string()))?
            .tls_config(tls)?
            .connect()
            .await?;
        Ok(Self::from_channel(channel, None))
    }

    /// Connect with mutual TLS (mTLS): verify the server against `ca_cert_pem`
    /// and present `client_cert_pem` / `client_key_pem` as the client identity.
    ///
    /// Use this when the server is configured with `TLS_CLIENT_CA_FILE` and
    /// requires clients to authenticate with a certificate. `addr` should use
    /// `https://`.
    pub async fn connect_mtls(
        addr: impl Into<String>,
        ca_cert_pem: &[u8],
        client_cert_pem: &[u8],
        client_key_pem: &[u8],
    ) -> Result<Self> {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca_cert_pem))
            .identity(Identity::from_pem(client_cert_pem, client_key_pem));
        let channel = Channel::from_shared(addr.into())
            .map_err(|e| Error::InvalidUri(e.to_string()))?
            .tls_config(tls)?
            .connect()
            .await?;
        Ok(Self::from_channel(channel, None))
    }

    /// Attach a JWT bearer token sent as `Authorization: Bearer <token>` on
    /// every call. Returns `self` for builder-style chaining.
    pub fn with_token(self, token: impl Into<String>) -> Self {
        Self::from_channel(self.channel, Some(token.into()))
    }

    fn from_channel(channel: Channel, token: Option<String>) -> Self {
        let stub = ProtoClient::with_interceptor(channel.clone(), BearerInterceptor(token))
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Gzip);
        Self { stub, channel }
    }

    /// Measure round-trip latency to the gateway.
    pub async fn ping(&self) -> Result<Duration> {
        let sent_at = Instant::now();
        self.stub
            .clone()
            .ping(PingRequest {
                sent_at: sent_at.elapsed().as_secs_f64(),
            })
            .await?;
        Ok(sent_at.elapsed())
    }

    /// Shared implementation for all `begin*` variants.
    async fn begin_inner(
        &self,
        tenant_name: String,
        prefix: Option<Bytes>,
        options: Option<TransactionOptions>,
    ) -> Result<AsyncTransaction> {
        let resp = self
            .stub
            .clone()
            .begin_transaction(BeginTransactionRequest {
                tenant_name,
                options,
            })
            .await?
            .into_inner();
        Ok(match prefix {
            Some(p) => AsyncTransaction::new_with_prefix(self.stub.clone(), resp.transaction_id, p),
            None => AsyncTransaction::new(self.stub.clone(), resp.transaction_id),
        })
    }

    /// Open a new server-side FDB transaction.
    pub async fn begin(&self) -> Result<AsyncTransaction> {
        self.begin_inner(String::new(), None, None).await
    }

    /// Open a new server-side FDB transaction scoped to a keyspace prefix.
    ///
    /// All key operations on the returned transaction automatically prepend
    /// `prefix` to every key sent to the server, and strip it from every key
    /// returned. Application code works entirely with prefix-relative keys.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
    ///
    /// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
    ///
    /// let mut tr = client.begin_with_prefix(Key::from_tuple(("users",))).await?;
    /// tr.set(&[(Key::from_tuple((42i64, "name")), Value::from("Alice"))]).await?;
    /// // stored as Key::from_tuple(("users", 42i64, "name"))
    /// tr.commit().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn begin_with_prefix(&self, prefix: Key) -> Result<AsyncTransaction> {
        self.begin_inner(String::new(), Some(prefix.into_bytes()), None)
            .await
    }

    /// Open a new server-side FDB transaction scoped to an FDB tenant.
    ///
    /// The tenant must exist in the FDB cluster before this call; the gateway
    /// opens the tenant handle and creates the transaction inside it. All reads
    /// and writes are isolated to the tenant's keyspace.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{AsyncFdbGatewayClient, Key, Value};
    ///
    /// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
    ///
    /// // "myapp" tenant must already exist in the FDB cluster
    /// let mut tr = client.begin_with_tenant("myapp").await?;
    /// tr.set(&[(Key::from_tuple(("k",)), Value::from("v"))]).await?;
    /// tr.commit().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn begin_with_tenant(&self, tenant: &str) -> Result<AsyncTransaction> {
        self.begin_inner(tenant.to_owned(), None, None).await
    }

    /// Open a tenant-scoped transaction with a keyspace prefix.
    ///
    /// Combines tenant isolation with prefix scoping: all key operations are
    /// both scoped to the FDB tenant and automatically prefixed.
    pub async fn begin_with_prefix_and_tenant(
        &self,
        prefix: Key,
        tenant: &str,
    ) -> Result<AsyncTransaction> {
        self.begin_inner(tenant.to_owned(), Some(prefix.into_bytes()), None)
            .await
    }

    /// Open a new transaction with explicit FDB transaction option flags.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{AsyncFdbGatewayClient, FdbTransactionOptions};
    ///
    /// let client = AsyncFdbGatewayClient::connect("http://localhost:50051").await?;
    ///
    /// // Lower priority so this transaction yields to interactive workloads
    /// let mut tr = client.begin_with_transaction_options(FdbTransactionOptions {
    ///     priority_batch: true,
    ///     causal_read_risky: true,
    ///     ..Default::default()
    /// }).await?;
    /// tr.commit().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn begin_with_transaction_options(
        &self,
        options: TransactionOptions,
    ) -> Result<AsyncTransaction> {
        self.begin_inner(String::new(), None, Some(options)).await
    }

    /// Open a prefix-scoped transaction with explicit FDB transaction option flags.
    pub async fn begin_with_prefix_and_transaction_options(
        &self,
        prefix: Key,
        options: TransactionOptions,
    ) -> Result<AsyncTransaction> {
        self.begin_inner(String::new(), Some(prefix.into_bytes()), Some(options))
            .await
    }

    /// Open a tenant-scoped transaction with explicit FDB transaction option flags.
    pub async fn begin_with_tenant_and_transaction_options(
        &self,
        tenant: &str,
        options: TransactionOptions,
    ) -> Result<AsyncTransaction> {
        self.begin_inner(tenant.to_owned(), None, Some(options))
            .await
    }

    /// Open a transaction with all options: tenant, prefix, and FDB transaction flags.
    pub async fn begin_with_all(
        &self,
        tenant: Option<&str>,
        prefix: Option<Key>,
        options: Option<TransactionOptions>,
    ) -> Result<AsyncTransaction> {
        self.begin_inner(
            tenant.unwrap_or("").to_owned(),
            prefix.map(Key::into_bytes),
            options,
        )
        .await
    }

    /// Create a [`PipelineBuilder`] for sending multiple commands in one RPC.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example(client: fdb_gateway_client::AsyncFdbGatewayClient) -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{Key, Value};
    ///
    /// let results = client
    ///     .pipeline()
    ///     .set(&[(Key::from("k"), Value::from("v"))])
    ///     .get(&[Key::from("k")])
    ///     .execute()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn pipeline(&self) -> PipelineBuilder {
        PipelineBuilder::new(self.stub.clone())
    }

    /// Create a [`PipelineBuilder`] scoped to the given FDB tenant.
    pub fn pipeline_with_tenant(&self, tenant: &str) -> PipelineBuilder {
        PipelineBuilder::new_with_tenant(self.stub.clone(), tenant)
    }

    /// Block until the given key changes in FDB, then return.
    ///
    /// The gateway registers a watch on the key, commits a short-lived
    /// transaction to activate it, then streams back a single event when the
    /// key is modified (set, cleared, or overwritten) by any transaction.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example(client: fdb_gateway_client::AsyncFdbGatewayClient) -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::Key;
    ///
    /// client.watch(Key::from("my-key")).await?;
    /// // key has changed — re-read it
    /// # Ok(())
    /// # }
    /// ```
    pub async fn watch(&self, key: Key) -> Result<()> {
        self.watch_inner(key, String::new()).await
    }

    /// Watch a key inside an FDB tenant. See [`watch`](Self::watch) for details.
    pub async fn watch_with_tenant(&self, key: Key, tenant: &str) -> Result<()> {
        self.watch_inner(key, tenant.to_owned()).await
    }

    async fn watch_inner(&self, key: Key, tenant_name: String) -> Result<()> {
        use tonic::Streaming;
        let mut stream: Streaming<_> = self
            .stub
            .clone()
            .watch(WatchRequest {
                key: Some(crate::proto::Key {
                    packed: key.into_bytes().to_vec(),
                }),
                tenant_name,
            })
            .await?
            .into_inner();
        stream
            .message()
            .await?
            .ok_or_else(|| Error::Status(tonic::Status::internal("watch closed without event")))?;
        Ok(())
    }

    /// Execute `f` inside a transaction, committing on success and retrying
    /// automatically when FDB reports a conflict (`ABORTED` status).
    ///
    /// The closure receives an [`AsyncTransaction`] and is responsible for
    /// calling [`AsyncTransaction::commit`] before returning `Ok`. On
    /// `ABORTED` the whole closure is re-executed with a fresh transaction.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example(client: fdb_gateway_client::AsyncFdbGatewayClient) -> fdb_gateway_client::Result<()> {
    /// use fdb_gateway_client::{Key, Value};
    ///
    /// client.transactional(|mut tr| async move {
    ///     tr.set(&[(Key::from("k"), Value::from("v"))]).await?;
    ///     tr.commit().await
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn transactional<F, Fut, T>(&self, f: F) -> Result<T>
    where
        F: Fn(AsyncTransaction) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let mut retries: u64 = 0;
        loop {
            let mut tr = self.begin().await?;
            tr.conflict_retries = retries;
            match f(tr).await {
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
