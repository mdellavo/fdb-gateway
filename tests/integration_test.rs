/// Integration tests for the FDB Gateway server.
///
/// These tests spin up a real GatewayServer bound to a random OS port and
/// communicate with it using the generated tonic client.  They require a
/// running FoundationDB cluster reachable via FDB_CLUSTER_FILE (or the
/// default `/etc/foundationdb/fdb.cluster`).
///
/// Run with:
///   FDB_CLUSTER_FILE=/path/to/fdb.cluster cargo test --test integration_test
use std::sync::Arc;
use std::time::{Duration, Instant};

use fdb_gateway::auth::AuthInterceptor;
use fdb_gateway::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use fdb_gateway::concurrency::ConcurrencyLimiter;
use fdb_gateway::metrics::Metrics;
use fdb_gateway::proto::fdb_gateway_client::FdbGatewayClient;
use fdb_gateway::proto::fdb_gateway_server::FdbGatewayServer;
use fdb_gateway::proto::*;
use fdb_gateway::server::GatewayServer;
use prometheus::Registry;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codec::CompressionEncoding;

// ---- Test helpers ----

use std::sync::Once;

static FDB_INIT: Once = Once::new();

/// Boot the FDB network exactly once for this test process.
///
/// `foundationdb::boot()` panics if called more than once.  Tests run in
/// parallel, so we guard with `Once` and `mem::forget` the handle so the
/// network stays live for the entire process lifetime.
fn init_fdb() {
    FDB_INIT.call_once(|| {
        // SAFETY: called exactly once per process, before any FDB operations.
        let net = unsafe { foundationdb::boot() };
        std::mem::forget(net);
    });
}

/// Spawn a GatewayServer on a random OS port; return the bound address.
async fn start_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().expect("get local addr").to_string();

    init_fdb();

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file).expect("open FDB database");
    let metrics = Arc::new(Metrics::new(&Registry::new()).expect("metrics init"));
    let cb = Arc::new(CircuitBreaker::new(
        CircuitBreakerConfig::from_env(),
        Arc::clone(&metrics),
    ));
    let limiter = Arc::new(ConcurrencyLimiter::new(0, Arc::clone(&metrics)));
    let svc = GatewayServer::new(db, metrics, cb, limiter);

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(
                FdbGatewayServer::new(svc)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server error");
    });

    addr
}

/// Connect a generated tonic client to the given address.
async fn make_client(addr: &str) -> FdbGatewayClient<tonic::transport::Channel> {
    FdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .expect("connect to gateway")
}

/// Like `start_server` but also returns clones of the transactions map and
/// metrics so reaper tests can inspect internal state directly.
async fn start_server_inspectable() -> (
    String,
    Arc<fdb_gateway::server::TransactionMap>,
    Arc<Metrics>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().expect("get local addr").to_string();

    init_fdb();

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file).expect("open FDB database");
    let metrics = Arc::new(Metrics::new(&Registry::new()).expect("metrics init"));
    let cb = Arc::new(CircuitBreaker::new(
        CircuitBreakerConfig::from_env(),
        Arc::clone(&metrics),
    ));
    let limiter = Arc::new(ConcurrencyLimiter::new(0, Arc::clone(&metrics)));
    let svc = GatewayServer::new(db, Arc::clone(&metrics), cb, limiter);
    let transactions = Arc::clone(&svc.transactions);

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(
                FdbGatewayServer::new(svc)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server error");
    });

    (addr, transactions, metrics)
}

/// Spawn a GatewayServer with the given concurrency cap and return the address
/// plus a shared handle to the limiter so tests can hold permits externally.
async fn start_server_with_concurrency_limit(max: usize) -> (String, Arc<ConcurrencyLimiter>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().expect("get local addr").to_string();

    init_fdb();

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file).expect("open FDB database");
    let metrics = Arc::new(Metrics::new(&Registry::new()).expect("metrics init"));
    let cb = Arc::new(CircuitBreaker::new(
        CircuitBreakerConfig::from_env(),
        Arc::clone(&metrics),
    ));
    let limiter = Arc::new(ConcurrencyLimiter::new(max, Arc::clone(&metrics)));
    let svc = GatewayServer::new(db, metrics, cb, Arc::clone(&limiter));

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FdbGatewayServer::new(svc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server error");
    });

    (addr, limiter)
}

/// Return a key that is unique to this test run (uses a UUID prefix).
///
/// Keys are prefixed with `\x01` to guarantee they never start with `\xFF`,
/// which FDB reserves for its system keyspace and rejects with
/// `key_outside_legal_range` (error 2000).
fn test_key(suffix: &[u8]) -> Key {
    let mut packed = vec![0x01u8];
    packed.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    packed.extend_from_slice(suffix);
    Key { packed }
}

// ---- Tests ----

#[tokio::test]
async fn test_set_get_roundtrip() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let key = test_key(b"\x00");
    let value = b"hello world".to_vec();

    // Write in a transaction
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries: vec![KeyValue {
            key: Some(key.clone()),
            value: value.clone(),
        }],
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    // Read in a new transaction
    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let resp = c
        .get(GetRequest {
            transaction_id: txn_id2.clone(),
            keys: vec![key.clone()],
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    assert_eq!(resp.results.len(), 1);
    assert_eq!(resp.results[0].value, Some(value));
}

#[tokio::test]
async fn test_missing_key_returns_none() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let key = test_key(b"\x01missing");

    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let resp = c
        .get(GetRequest {
            transaction_id: txn_id.clone(),
            keys: vec![key],
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    assert_eq!(resp.results.len(), 1);
    assert_eq!(resp.results[0].value, None);
}

#[tokio::test]
async fn test_rollback_discards_writes() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let key = test_key(b"\x02rollback");

    // Write and then rollback
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries: vec![KeyValue {
            key: Some(key.clone()),
            value: b"should not persist".to_vec(),
        }],
    })
    .await
    .unwrap();
    c.rollback(RollbackRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    // Verify key is absent
    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let resp = c
        .get(GetRequest {
            transaction_id: txn_id2.clone(),
            keys: vec![key],
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    assert_eq!(resp.results[0].value, None);
}

#[tokio::test]
async fn test_delete() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let key = test_key(b"\x03delete");

    // Write
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries: vec![KeyValue {
            key: Some(key.clone()),
            value: b"to delete".to_vec(),
        }],
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    // Delete
    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    c.delete(DeleteRequest {
        transaction_id: txn_id2.clone(),
        keys: vec![key.clone()],
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    // Verify gone
    let txn_id3 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let resp = c
        .get(GetRequest {
            transaction_id: txn_id3.clone(),
            keys: vec![key],
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();
    c.commit(CommitRequest {
        transaction_id: txn_id3,
    })
    .await
    .unwrap();

    assert_eq!(resp.results[0].value, None);
}

#[tokio::test]
async fn test_get_range_streaming() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    // Use a UUID prefix so this test is isolated from others.  Prefixed with
    // \x01 to guarantee the range never starts with \xFF (FDB system keyspace).
    let mut prefix = vec![0x01u8];
    prefix.extend_from_slice(uuid::Uuid::new_v4().as_bytes());

    // Write 50 keys: prefix + [i as u8]
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let entries: Vec<KeyValue> = (0u8..50)
        .map(|i| {
            let mut k = prefix.clone();
            k.push(i);
            KeyValue {
                key: Some(Key { packed: k }),
                value: vec![i],
            }
        })
        .collect();
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries,
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    // Read with page_size=10 — should get 5 pages, 50 results total
    let low = prefix.clone();
    let mut high = prefix.clone();
    high.push(0xFF);

    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let mut stream = c
        .get_range(GetRangeRequest {
            transaction_id: txn_id2.clone(),
            low: Some(Key { packed: low }),
            high: Some(Key { packed: high }),
            limit: 0,
            descending: false,
            page_size: 10,
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();

    let mut total = 0usize;
    let mut page_count = 0usize;
    while let Some(page) = stream.message().await.unwrap() {
        assert!(!page.results.is_empty());
        total += page.results.len();
        page_count += 1;
    }
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    assert_eq!(total, 50, "expected 50 total results");
    assert_eq!(page_count, 5, "expected 5 pages of 10");
}

#[tokio::test]
async fn test_get_range_with_limit() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let mut prefix = vec![0x01u8];
    prefix.extend_from_slice(uuid::Uuid::new_v4().as_bytes());

    // Write 20 keys
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let entries: Vec<KeyValue> = (0u8..20)
        .map(|i| {
            let mut k = prefix.clone();
            k.push(i);
            KeyValue {
                key: Some(Key { packed: k }),
                value: vec![i],
            }
        })
        .collect();
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries,
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    let low = prefix.clone();
    let mut high = prefix.clone();
    high.push(0xFF);

    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let mut stream = c
        .get_range(GetRangeRequest {
            transaction_id: txn_id2.clone(),
            low: Some(Key { packed: low }),
            high: Some(Key { packed: high }),
            limit: 5,
            descending: false,
            page_size: 100,
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();

    let mut total = 0usize;
    while let Some(page) = stream.message().await.unwrap() {
        total += page.results.len();
    }
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    assert_eq!(total, 5, "expected exactly 5 results with limit=5");
}

#[tokio::test]
async fn test_get_range_descending() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let mut prefix = vec![0x01u8];
    prefix.extend_from_slice(uuid::Uuid::new_v4().as_bytes());

    // Write 10 keys
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let entries: Vec<KeyValue> = (0u8..10)
        .map(|i| {
            let mut k = prefix.clone();
            k.push(i);
            KeyValue {
                key: Some(Key { packed: k }),
                value: vec![i],
            }
        })
        .collect();
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries,
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    let low = prefix.clone();
    let mut high = prefix.clone();
    high.push(0xFF);

    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let mut stream = c
        .get_range(GetRangeRequest {
            transaction_id: txn_id2.clone(),
            low: Some(Key { packed: low }),
            high: Some(Key { packed: high }),
            limit: 0,
            descending: true,
            page_size: 100,
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();

    let mut values: Vec<u8> = Vec::new();
    while let Some(page) = stream.message().await.unwrap() {
        for kv in page.results {
            values.push(kv.value[0]);
        }
    }
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    assert_eq!(values.len(), 10);
    // Values should arrive in descending order (9, 8, 7, ..., 0)
    let expected: Vec<u8> = (0u8..10).rev().collect();
    assert_eq!(values, expected, "expected descending order");
}

#[tokio::test]
async fn test_batch_get() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    let k1 = test_key(b"\x04a");
    let k2 = test_key(b"\x04b");
    let missing = test_key(b"\x04missing");

    // Write k1 and k2
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries: vec![
            KeyValue {
                key: Some(k1.clone()),
                value: b"v1".to_vec(),
            },
            KeyValue {
                key: Some(k2.clone()),
                value: b"v2".to_vec(),
            },
        ],
    })
    .await
    .unwrap();
    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();

    // Batch get including a missing key
    let txn_id2 = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;
    let resp = c
        .get(GetRequest {
            transaction_id: txn_id2.clone(),
            keys: vec![k1, k2, missing],
            snapshot: false,
        })
        .await
        .unwrap()
        .into_inner();
    c.commit(CommitRequest {
        transaction_id: txn_id2,
    })
    .await
    .unwrap();

    assert_eq!(resp.results[0].value, Some(b"v1".to_vec()));
    assert_eq!(resp.results[1].value, Some(b"v2".to_vec()));
    assert_eq!(resp.results[2].value, None);
}

// ---- Reaper tests ----
//
// The reaper runs every 1 second and removes transactions older than 5.5 s.
// Rather than waiting 5.5 s, tests backdate the stored `Instant` directly via
// the public `transactions` field, then wait 1.1 s for the next reaper tick.

/// Backdate a transaction's creation time so the reaper considers it expired.
fn backdate(transactions: &fdb_gateway::server::TransactionMap, id: &str) {
    if let Some(mut entry) = transactions.get_mut(id) {
        entry.value_mut().0 = Instant::now() - Duration::from_secs(6);
    }
}

#[tokio::test]
async fn test_reaper_evicts_expired_transaction() {
    let (addr, transactions, metrics) = start_server_inspectable().await;
    let mut c = make_client(&addr).await;

    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    assert!(transactions.contains_key(&txn_id));
    assert_eq!(metrics.active_transactions.get(), 1.0);

    backdate(&transactions, &txn_id);
    tokio::time::sleep(Duration::from_millis(1100)).await;

    assert!(
        !transactions.contains_key(&txn_id),
        "reaper should have removed the entry"
    );
    assert_eq!(metrics.active_transactions.get(), 0.0);
    assert_eq!(metrics.transactions_reaped.get(), 1.0);
}

#[tokio::test]
async fn test_reaper_commit_returns_not_found() {
    let (addr, transactions, _metrics) = start_server_inspectable().await;
    let mut c = make_client(&addr).await;

    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    backdate(&transactions, &txn_id);
    tokio::time::sleep(Duration::from_millis(1100)).await;

    let err = c
        .commit(CommitRequest {
            transaction_id: txn_id,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn test_reaper_leaves_fresh_transactions_alone() {
    let (addr, transactions, metrics) = start_server_inspectable().await;
    let mut c = make_client(&addr).await;

    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    // Wait for one reaper tick without backdating.
    tokio::time::sleep(Duration::from_millis(1100)).await;

    assert!(
        transactions.contains_key(&txn_id),
        "fresh transaction should survive a reaper tick"
    );
    assert_eq!(metrics.active_transactions.get(), 1.0);
    assert_eq!(metrics.transactions_reaped.get(), 0.0);

    c.rollback(RollbackRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_reaper_evicts_multiple_expired_transactions() {
    let (addr, transactions, metrics) = start_server_inspectable().await;
    let mut c = make_client(&addr).await;

    let mut ids = Vec::new();
    for _ in 0..3 {
        let txn_id = c
            .begin_transaction(BeginTransactionRequest {
                options: None,
                tenant_name: String::new(),
            })
            .await
            .unwrap()
            .into_inner()
            .transaction_id;
        ids.push(txn_id);
    }

    for id in &ids {
        backdate(&transactions, id);
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;

    for id in &ids {
        assert!(
            !transactions.contains_key(id),
            "expired transaction {id} should be gone"
        );
    }
    assert_eq!(metrics.active_transactions.get(), 0.0);
    assert_eq!(metrics.transactions_reaped.get(), 3.0);
}

// ── RBAC tests ────────────────────────────────────────────────────────────────

/// Spawn a GatewayServer with JWT auth enabled using the given secret.
async fn start_server_with_auth(secret: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().expect("get local addr").to_string();

    init_fdb();

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file).expect("open FDB database");
    let metrics = Arc::new(Metrics::new(&Registry::new()).expect("metrics init"));
    let cb = Arc::new(CircuitBreaker::new(
        CircuitBreakerConfig::from_env(),
        Arc::clone(&metrics),
    ));
    let limiter = Arc::new(ConcurrencyLimiter::new(0, Arc::clone(&metrics)));
    let svc = GatewayServer::new(db, metrics, cb, limiter);
    let auth = AuthInterceptor::from_secret(secret);

    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(tonic::service::InterceptorLayer::new(auth))
            .add_service(
                FdbGatewayServer::new(svc)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server error");
    });

    addr
}

/// Mint an HS256 JWT with a far-future expiry.
///
/// `tenants` maps to the `tenants` claim.  Pass `None` to omit the claim
/// entirely (no restriction).
fn make_jwt(secret: &str, tenants: Option<Vec<&str>>) -> String {
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    use serde_json::json;

    let claims = if let Some(ts) = tenants {
        json!({ "sub": "test", "exp": 9_999_999_999u64, "tenants": ts })
    } else {
        json!({ "sub": "test", "exp": 9_999_999_999u64 })
    };

    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()).expect("HMAC key"),
    )
    .expect("encode JWT")
}

/// Tonic interceptor that injects a static Bearer token.
struct BearerInterceptor(Option<String>);

impl tonic::service::Interceptor for BearerInterceptor {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(t) = &self.0 {
            req.metadata_mut().insert(
                "authorization",
                format!("Bearer {t}").parse().expect("parse header"),
            );
        }
        Ok(req)
    }
}

/// Connect a raw tonic client with an optional Bearer token injected via
/// metadata.
async fn make_client_with_token(
    addr: &str,
    token: Option<&str>,
) -> FdbGatewayClient<
    tonic::service::interceptor::InterceptedService<tonic::transport::Channel, BearerInterceptor>,
> {
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .expect("build channel")
        .connect()
        .await
        .expect("connect");
    FdbGatewayClient::with_interceptor(channel, BearerInterceptor(token.map(str::to_string)))
}

#[tokio::test]
async fn rbac_no_tenants_claim_allows_all() {
    // A token without a `tenants` claim should be able to open any tenant (and
    // root), preserving backward compatibility with pre-RBAC tokens.
    let secret = "rbac-test-secret";
    let addr = start_server_with_auth(secret).await;

    let token = make_jwt(secret, None); // no tenants claim
    let mut c = make_client_with_token(&addr, Some(&token)).await;

    // Root keyspace
    c.begin_transaction(BeginTransactionRequest {
        options: None,
        tenant_name: String::new(),
    })
    .await
    .expect("root access should be allowed without tenants claim");
}

#[tokio::test]
async fn rbac_tenant_claim_allows_matching_tenant() {
    let secret = "rbac-test-secret-2";
    let addr = start_server_with_auth(secret).await;

    let token = make_jwt(secret, Some(vec!["allowed-tenant"]));
    let mut c = make_client_with_token(&addr, Some(&token)).await;

    // Create the FDB tenant so the gateway can open it.
    std::process::Command::new("fdbcli")
        .args(["--exec", "tenant create allowed-tenant"])
        .output()
        .ok();

    c.begin_transaction(BeginTransactionRequest {
        options: None,
        tenant_name: "allowed-tenant".to_string(),
    })
    .await
    .expect("allowed-tenant should be accessible");
}

#[tokio::test]
async fn rbac_tenant_claim_denies_other_tenant() {
    let secret = "rbac-test-secret-3";
    let addr = start_server_with_auth(secret).await;

    let token = make_jwt(secret, Some(vec!["alice"]));
    let mut c = make_client_with_token(&addr, Some(&token)).await;

    let err = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: "bob".to_string(),
        })
        .await
        .expect_err("token for alice should be denied on bob");

    assert_eq!(
        err.code(),
        tonic::Code::PermissionDenied,
        "expected PERMISSION_DENIED, got {err:?}"
    );
}

#[tokio::test]
async fn rbac_tenant_claim_denies_root_keyspace() {
    // A token with an explicit tenants list that does NOT contain "" must be
    // denied from the root keyspace.
    let secret = "rbac-test-secret-4";
    let addr = start_server_with_auth(secret).await;

    let token = make_jwt(secret, Some(vec!["some-tenant"])); // no "" entry
    let mut c = make_client_with_token(&addr, Some(&token)).await;

    let err = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(), // root keyspace
        })
        .await
        .expect_err("root keyspace should be denied when not in tenants list");

    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn rbac_empty_tenants_claim_denies_all() {
    // tenants: [] → no access anywhere.
    let secret = "rbac-test-secret-5";
    let addr = start_server_with_auth(secret).await;

    let token = make_jwt(secret, Some(vec![])); // empty list
    let mut c = make_client_with_token(&addr, Some(&token)).await;

    let err = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .expect_err("empty tenants list should deny all access");

    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn rbac_no_token_rejected_when_auth_enabled() {
    let secret = "rbac-test-secret-6";
    let addr = start_server_with_auth(secret).await;

    // Connect without any token.
    let mut c = make_client_with_token(&addr, None).await;

    let err = c
        .begin_transaction(BeginTransactionRequest {
            options: None,
            tenant_name: String::new(),
        })
        .await
        .expect_err("missing token should be rejected");

    assert_eq!(err.code(), tonic::Code::Unauthenticated);
}

// ---- Transaction options ----

#[tokio::test]
async fn test_transaction_options_causal_read_risky() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    // CausalReadRisky lowers latency by skipping a strict GRV.
    // The transaction should open, write, and commit successfully.
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            tenant_name: String::new(),
            options: Some(TransactionOptions {
                causal_read_risky: true,
                ..Default::default()
            }),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    c.set(SetRequest {
        transaction_id: txn_id.clone(),
        entries: vec![KeyValue {
            key: Some(Key {
                packed: b"opts_test_key".to_vec(),
            }),
            value: b"opts_test_val".to_vec(),
        }],
    })
    .await
    .unwrap();

    c.commit(CommitRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_transaction_options_priority_batch() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    // PriorityBatch marks the transaction as a lower-priority batch workload.
    // Should open and commit without error.
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            tenant_name: String::new(),
            options: Some(TransactionOptions {
                priority_batch: true,
                ..Default::default()
            }),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    c.rollback(RollbackRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_transaction_options_tags() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    // Tags are used for tracing/profiling in FDB. Should be accepted without error.
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            tenant_name: String::new(),
            options: Some(TransactionOptions {
                tags: vec!["integration-test".to_string()],
                ..Default::default()
            }),
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    c.rollback(RollbackRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_transaction_options_none_is_backward_compatible() {
    let addr = start_server().await;
    let mut c = make_client(&addr).await;

    // options: None should behave exactly like before — no regression.
    let txn_id = c
        .begin_transaction(BeginTransactionRequest {
            tenant_name: String::new(),
            options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction_id;

    c.rollback(RollbackRequest {
        transaction_id: txn_id,
    })
    .await
    .unwrap();
}

// ---- Concurrency limit ----

#[tokio::test]
async fn test_concurrency_limit_rejects_excess_rpcs() {
    let (addr, limiter) = start_server_with_concurrency_limit(1).await;
    let mut client = make_client(&addr).await;

    // Hold the single permit externally — simulates one RPC already in flight.
    let _held = limiter.try_acquire().expect("should acquire permit");

    // The server's slot is now full; ping must be rejected.
    let err = client
        .ping(PingRequest { sent_at: 0.0 })
        .await
        .expect_err("should be rejected while at capacity");
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    // Release the held permit.
    drop(_held);

    // Slot is free again; ping must succeed.
    client
        .ping(PingRequest { sent_at: 0.0 })
        .await
        .expect("should succeed after permit released");
}

#[tokio::test]
async fn test_concurrency_limit_zero_is_unlimited() {
    // limit=0 means no cap — all RPCs should succeed regardless.
    let (addr, limiter) = start_server_with_concurrency_limit(0).await;
    let mut client = make_client(&addr).await;

    // Calling try_acquire on an unlimited limiter always succeeds.
    let _p1 = limiter
        .try_acquire()
        .expect("unlimited should always succeed");
    let _p2 = limiter
        .try_acquire()
        .expect("unlimited should always succeed");

    client
        .ping(PingRequest { sent_at: 0.0 })
        .await
        .expect("unlimited mode never rejects");
}
