//! Integration tests for fdb-gateway-client.
//!
//! Starts a real GatewayServer in-process (via dev-dependency on fdb-gateway)
//! and exercises both the async and sync client interfaces against it.
//!
//! Requires a running FoundationDB cluster (FDB_CLUSTER_FILE env var or the
//! default /etc/foundationdb/fdb.cluster). Run inside Docker:
//!
//!   docker compose --profile test run --rm rust-test \
//!     cargo test -p fdb-gateway-client --test integration_test
use std::sync::Arc;

use fdb_gateway::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use fdb_gateway::concurrency::ConcurrencyLimiter;
use fdb_gateway::metrics::Metrics;
use fdb_gateway::proto::fdb_gateway_server::FdbGatewayServer;
use fdb_gateway::server::GatewayServer;
use fdb_gateway_client::{
    AsyncFdbGatewayClient, FdbGatewayClient, Key, MappedKeyValue, PipelineResult, RangeOptions,
    TransactionMetrics, Value,
};
use futures::StreamExt;
use prometheus::Registry;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codec::CompressionEncoding;
use uuid::Uuid;

// ── Test helpers ─────────────────────────────────────────────────────────────

use std::sync::Once;

static FDB_INIT: Once = Once::new();

fn init_fdb() {
    FDB_INIT.call_once(|| {
        let net = unsafe { foundationdb::boot() };
        std::mem::forget(net);
    });
}

async fn start_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to random port");
    let addr = listener.local_addr().unwrap().to_string();

    init_fdb();

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());
    let db = foundationdb::Database::from_path(&cluster_file).expect("open FDB database");
    let metrics = Arc::new(Metrics::new(&Registry::new()).unwrap());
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

/// Generate a unique key prefix for test isolation.
///
/// Prefixed with `\x01` to guarantee keys never start with `\xFF`, which FDB
/// reserves for its system keyspace and rejects with `key_outside_legal_range`.
fn prefix() -> Vec<u8> {
    let mut p = vec![0x01u8];
    p.extend_from_slice(Uuid::new_v4().as_bytes());
    p
}

fn prefixed(p: &[u8], suffix: u8) -> Key {
    let mut k = p.to_vec();
    k.push(suffix);
    Key::from(k)
}

// ── Async tests ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn async_set_get_roundtrip() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = Key::from(prefix());
    let val = Value::from(&b"hello world"[..]);

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), val.clone())]).await.unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(std::slice::from_ref(&key)).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(results[0], Some(val));
}

#[tokio::test]
async fn async_missing_key_returns_none() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = Key::from(prefix());

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(results[0], None);
}

#[tokio::test]
async fn async_rollback_discards_writes() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = Key::from(prefix());

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from("nope"))]).await.unwrap();
    tr.rollback().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(results[0], None);
}

#[tokio::test]
async fn async_delete() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = Key::from(prefix());

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from("to-delete"))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    tr.delete(std::slice::from_ref(&key)).await.unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(results[0], None);
}

#[tokio::test]
async fn async_batch_get() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let p = prefix();
    let k1 = prefixed(&p, 0);
    let k2 = prefixed(&p, 1);
    let missing = prefixed(&p, 99);

    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (k1.clone(), Value::from("v1")),
        (k2.clone(), Value::from("v2")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[k1, k2, missing]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(results[0], Some(Value::from("v1")));
    assert_eq!(results[1], Some(Value::from("v2")));
    assert_eq!(results[2], None);
}

#[tokio::test]
async fn async_get_range_streaming() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let p = prefix();
    let low = Key::from(p.clone());
    let mut high = p.clone();
    high.push(0xFF);
    let high = Key::from(high);

    // Write 50 keys
    let mut tr = client.begin().await.unwrap();
    let entries: Vec<_> = (0u8..50)
        .map(|i| (prefixed(&p, i), Value::from(vec![i])))
        .collect();
    tr.set(&entries).await.unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let stream = tr
        .get_range(
            low,
            high,
            RangeOptions {
                page_size: 10,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let collected: Vec<_> = stream.collect::<Vec<_>>().await;
    tr.commit().await.unwrap();

    assert_eq!(collected.len(), 50);
    // All items should be Ok and in ascending order
    for (i, item) in collected.iter().enumerate() {
        let (_, v) = item.as_ref().unwrap();
        assert_eq!(v.as_bytes(), &[i as u8]);
    }
}

#[tokio::test]
async fn async_get_range_descending() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let p = prefix();
    let low = Key::from(p.clone());
    let mut high = p.clone();
    high.push(0xFF);
    let high = Key::from(high);

    let mut tr = client.begin().await.unwrap();
    let entries: Vec<_> = (0u8..10)
        .map(|i| (prefixed(&p, i), Value::from(vec![i])))
        .collect();
    tr.set(&entries).await.unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let stream = tr
        .get_range(
            low,
            high,
            RangeOptions {
                descending: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let values: Vec<u8> = stream.map(|r| r.unwrap().1.as_bytes()[0]).collect().await;
    tr.commit().await.unwrap();

    let expected: Vec<u8> = (0u8..10).rev().collect();
    assert_eq!(values, expected);
}

#[tokio::test]
async fn async_get_range_with_limit() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let p = prefix();
    let low = Key::from(p.clone());
    let mut high = p.clone();
    high.push(0xFF);
    let high = Key::from(high);

    let mut tr = client.begin().await.unwrap();
    let entries: Vec<_> = (0u8..20)
        .map(|i| (prefixed(&p, i), Value::from(vec![i])))
        .collect();
    tr.set(&entries).await.unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let stream = tr
        .get_range(
            low,
            high,
            RangeOptions {
                limit: 5,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let results: Vec<_> = stream.collect().await;
    tr.commit().await.unwrap();

    assert_eq!(results.len(), 5);
}

#[tokio::test]
async fn async_transactional_retries_on_conflict() {
    // Not easy to force an actual FDB conflict in a unit test, so we just
    // verify that `transactional` succeeds on the happy path.
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = Key::from(prefix());
    let val = Value::from("transactional");

    client
        .transactional(|mut tr| {
            let key = key.clone();
            let val = val.clone();
            async move {
                tr.set(&[(key, val)]).await?;
                tr.commit().await
            }
        })
        .await
        .unwrap();

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(results[0], Some(val));
}

// ── Sync tests ────────────────────────────────────────────────────────────────
// Run sync code in spawn_blocking so we're not inside a tokio context.

#[tokio::test]
async fn sync_set_get_roundtrip() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let key = Key::from(prefix());
        let val = Value::from(&b"sync hello"[..]);

        let mut tr = client.begin().unwrap();
        tr.set(&[(key.clone(), val.clone())]).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let results = tr.get(&[key]).unwrap();
        tr.commit().unwrap();

        assert_eq!(results[0], Some(val));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sync_rollback_discards_writes() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let key = Key::from(prefix());

        let mut tr = client.begin().unwrap();
        tr.set(&[(key.clone(), Value::from("nope"))]).unwrap();
        tr.rollback().unwrap();

        let mut tr = client.begin().unwrap();
        let results = tr.get(&[key]).unwrap();
        tr.commit().unwrap();

        assert_eq!(results[0], None);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sync_get_range() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let p = prefix();
        let low = Key::from(p.clone());
        let mut high = p.clone();
        high.push(0xFF);
        let high = Key::from(high);

        let mut tr = client.begin().unwrap();
        let entries: Vec<_> = (0u8..10)
            .map(|i| (prefixed(&p, i), Value::from(vec![i])))
            .collect();
        tr.set(&entries).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let results = tr.get_range(low, high, RangeOptions::default()).unwrap();
        tr.commit().unwrap();

        assert_eq!(results.len(), 10);
        for (i, (_, v)) in results.iter().enumerate() {
            assert_eq!(v.as_bytes(), &[i as u8]);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sync_transactional() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let key = Key::from(prefix());
        let val = Value::from("sync-transactional");

        client
            .transactional(|mut tr| {
                tr.set(&[(key.clone(), val.clone())])?;
                tr.commit()
            })
            .unwrap();

        let mut tr = client.begin().unwrap();
        let results = tr.get(&[key]).unwrap();
        tr.commit().unwrap();

        assert_eq!(results[0], Some(val));
    })
    .await
    .unwrap();
}

// ── Keyspace prefix tests ─────────────────────────────────────────────────────

#[tokio::test]
async fn async_prefix_set_get() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns_str = Uuid::new_v4().to_string();
    let ns = Key::from_tuple((ns_str.as_str(),));
    let user_key = Key::from_tuple((42i64, "name"));
    let val = Value::from("Alice");

    let mut tr = client.begin_with_prefix(ns.clone()).await.unwrap();
    tr.set(&[(user_key.clone(), val.clone())]).await.unwrap();
    tr.commit().await.unwrap();

    // Read back through prefixed transaction
    let mut tr = client.begin_with_prefix(ns.clone()).await.unwrap();
    let results = tr.get(std::slice::from_ref(&user_key)).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(results[0], Some(val.clone()));

    // Full key stored correctly — visible via unprefixed transaction
    let full_key = Key::from_tuple((ns_str.as_str(), 42i64, "name"));
    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[full_key]).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(results[0], Some(val));
}

#[tokio::test]
async fn async_prefix_isolation() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns_a = Key::from_tuple((Uuid::new_v4().to_string().as_str(),));
    let ns_b = Key::from_tuple((Uuid::new_v4().to_string().as_str(),));
    let key = Key::from_tuple(("k",));

    let mut tr = client.begin_with_prefix(ns_a).await.unwrap();
    tr.set(&[(key.clone(), Value::from("from-a"))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin_with_prefix(ns_b).await.unwrap();
    let results = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(results[0], None);
}

#[tokio::test]
async fn async_prefix_get_range() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Key::from_tuple((Uuid::new_v4().to_string().as_str(),));

    let mut tr = client.begin_with_prefix(ns.clone()).await.unwrap();
    tr.set(&[
        (Key::from_tuple(("a",)), Value::from("1")),
        (Key::from_tuple(("b",)), Value::from("2")),
        (Key::from_tuple(("c",)), Value::from("3")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin_with_prefix(ns).await.unwrap();
    let mut stream = tr
        .get_range(
            Key::from_tuple(("a",)),
            Key::from_tuple(("c\x00",)),
            RangeOptions::default(),
        )
        .await
        .unwrap();

    let mut results = Vec::new();
    while let Some(item) = stream.next().await {
        results.push(item.unwrap());
    }
    tr.commit().await.unwrap();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, Key::from_tuple(("a",)));
    assert_eq!(results[1].0, Key::from_tuple(("b",)));
    assert_eq!(results[2].0, Key::from_tuple(("c",)));
}

#[tokio::test]
async fn sync_prefix_set_get() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let ns_str = Uuid::new_v4().to_string();
        let ns = Key::from_tuple((ns_str.as_str(),));
        let user_key = Key::from_tuple((42i64, "name"));
        let val = Value::from("SyncAlice");

        let mut tr = client.begin_with_prefix(ns.clone()).unwrap();
        tr.set(&[(user_key.clone(), val.clone())]).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin_with_prefix(ns).unwrap();
        let results = tr.get(&[user_key]).unwrap();
        tr.commit().unwrap();
        assert_eq!(results[0], Some(val));
    })
    .await
    .unwrap();
}

// ── Per-transaction metrics tests ─────────────────────────────────────────────

#[tokio::test]
async fn async_metrics_basic() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let k1 = Key::from_tuple((ns.as_str(), "k1"));
    let k2 = Key::from_tuple((ns.as_str(), "k2"));

    // Write two keys, read one back.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (k1.clone(), Value::from("v1")),
        (k2.clone(), Value::from("v2")),
    ])
    .await
    .unwrap();
    tr.get(std::slice::from_ref(&k1)).await.unwrap();
    let metrics: TransactionMetrics = tr.commit().await.unwrap();

    assert_eq!(metrics.keys_written, 2);
    assert_eq!(metrics.keys_read, 1);
    assert_eq!(metrics.keys_deleted, 0);
    assert_eq!(metrics.range_results, 0);
    assert!(metrics.commit_latency_ms > 0.0);
    assert_eq!(metrics.conflict_retries, 0);
}

#[tokio::test]
async fn async_metrics_delete() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let k1 = Key::from_tuple((ns.as_str(), "k1"));
    let k2 = Key::from_tuple((ns.as_str(), "k2"));

    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (k1.clone(), Value::from("v1")),
        (k2.clone(), Value::from("v2")),
    ])
    .await
    .unwrap();
    tr.delete(&[k1.clone(), k2.clone()]).await.unwrap();
    let metrics = tr.commit().await.unwrap();

    assert_eq!(metrics.keys_written, 2);
    assert_eq!(metrics.keys_deleted, 2);
}

#[tokio::test]
async fn async_metrics_get_range() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let low = Key::from_tuple((ns.as_str(), "a"));
    let high = Key::from_tuple((ns.as_str(), "z"));

    // Write 3 keys then range-scan them.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (Key::from_tuple((ns.as_str(), "a")), Value::from("1")),
        (Key::from_tuple((ns.as_str(), "b")), Value::from("2")),
        (Key::from_tuple((ns.as_str(), "c")), Value::from("3")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let mut stream = tr
        .get_range(low, high, RangeOptions::default())
        .await
        .unwrap();
    while let Some(item) = stream.next().await {
        item.unwrap();
    }
    let metrics = tr.commit().await.unwrap();

    assert_eq!(metrics.range_results, 3);
}

#[tokio::test]
async fn async_metrics_conflict_retries() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "ctr"));

    // A clean transactional that never conflicts should report 0 retries.
    let metrics = client
        .transactional(|mut tr| {
            let key = key.clone();
            async move {
                tr.set(&[(key, Value::from("1"))]).await?;
                tr.commit().await
            }
        })
        .await
        .unwrap();

    assert_eq!(metrics.conflict_retries, 0);
    assert_eq!(metrics.keys_written, 1);
}

#[tokio::test]
async fn sync_metrics_basic() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let ns = Uuid::new_v4().to_string();
        let key = Key::from_tuple((ns.as_str(), "k"));

        let mut tr = client.begin().unwrap();
        tr.set(&[(key.clone(), Value::from("v"))]).unwrap();
        tr.get(std::slice::from_ref(&key)).unwrap();
        let metrics: TransactionMetrics = tr.commit().unwrap();

        assert_eq!(metrics.keys_written, 1);
        assert_eq!(metrics.keys_read, 1);
        assert!(metrics.commit_latency_ms > 0.0);
    })
    .await
    .unwrap();
}

// ── Snapshot tests ────────────────────────────────────────────────────────────

#[tokio::test]
async fn async_snapshot_get_returns_value() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "k"));

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from("snap-val"))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get_snapshot(std::slice::from_ref(&key)).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], Some(Value::from("snap-val")));
}

#[tokio::test]
async fn async_snapshot_get_missing_key() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "missing"));

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get_snapshot(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], None);
}

#[tokio::test]
async fn async_snapshot_get_range() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let low = Key::from_tuple((ns.as_str(), "a"));
    let high = Key::from_tuple((ns.as_str(), "z"));

    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (Key::from_tuple((ns.as_str(), "a")), Value::from("1")),
        (Key::from_tuple((ns.as_str(), "b")), Value::from("2")),
        (Key::from_tuple((ns.as_str(), "c")), Value::from("3")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let mut stream = tr
        .get_range(
            low,
            high,
            RangeOptions {
                snapshot: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut count = 0;
    while let Some(item) = stream.next().await {
        item.unwrap();
        count += 1;
    }
    tr.commit().await.unwrap();

    assert_eq!(count, 3);
}

#[tokio::test]
async fn sync_snapshot_get_returns_value() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();

        let ns = Uuid::new_v4().to_string();
        let key = Key::from_tuple((ns.as_str(), "k"));

        let mut tr = client.begin().unwrap();
        tr.set(&[(key.clone(), Value::from("sync-snap"))]).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let vals = tr.get_snapshot(&[key]).unwrap();
        tr.commit().unwrap();

        assert_eq!(vals[0], Some(Value::from("sync-snap")));
    })
    .await
    .unwrap();
}

// ── clear_range ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn async_clear_range_deletes_keys_in_bounds() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let k = |s: &str| Key::from_tuple((ns.as_str(), s));

    // Write 5 keys
    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (k("a"), Value::from("1")),
        (k("b"), Value::from("2")),
        (k("c"), Value::from("3")),
        (k("d"), Value::from("4")),
        (k("e"), Value::from("5")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    // Clear [b, d) — deletes b and c only
    let mut tr = client.begin().await.unwrap();
    tr.clear_range(k("b"), k("d")).await.unwrap();
    tr.commit().await.unwrap();

    // Verify: a, d, e remain; b and c gone
    let mut tr = client.begin().await.unwrap();
    let vals = tr
        .get(&[k("a"), k("b"), k("c"), k("d"), k("e")])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], Some(Value::from("1")), "a should survive");
    assert_eq!(vals[1], None, "b should be deleted");
    assert_eq!(vals[2], None, "c should be deleted");
    assert_eq!(vals[3], Some(Value::from("4")), "d should survive");
    assert_eq!(vals[4], Some(Value::from("5")), "e should survive");
}

#[tokio::test]
async fn async_clear_range_prefix_deletes_all_prefix_keys() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let ns2 = Uuid::new_v4().to_string();

    // Write keys under two different namespaces
    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (Key::from_tuple((ns.as_str(), "x")), Value::from("1")),
        (Key::from_tuple((ns.as_str(), "y")), Value::from("2")),
        (Key::from_tuple((ns2.as_str(), "z")), Value::from("3")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    // Clear all keys under ns (not ns2)
    let mut tr = client.begin().await.unwrap();
    tr.clear_range_prefix(Key::from_tuple((ns.as_str(),)))
        .await
        .unwrap();
    tr.commit().await.unwrap();

    // ns keys deleted; ns2 key survives
    let mut tr = client.begin().await.unwrap();
    let vals = tr
        .get(&[
            Key::from_tuple((ns.as_str(), "x")),
            Key::from_tuple((ns.as_str(), "y")),
            Key::from_tuple((ns2.as_str(), "z")),
        ])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], None, "ns/x should be deleted");
    assert_eq!(vals[1], None, "ns/y should be deleted");
    assert_eq!(vals[2], Some(Value::from("3")), "ns2/z should survive");
}

// ── get_range_prefix ─────────────────────────────────────────────────────────

#[tokio::test]
async fn async_get_range_prefix_returns_matching_keys() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let ns2 = Uuid::new_v4().to_string();

    let mut tr = client.begin().await.unwrap();
    tr.set(&[
        (Key::from_tuple((ns.as_str(), "a")), Value::from("1")),
        (Key::from_tuple((ns.as_str(), "b")), Value::from("2")),
        (Key::from_tuple((ns.as_str(), "c")), Value::from("3")),
        (Key::from_tuple((ns2.as_str(), "d")), Value::from("4")),
    ])
    .await
    .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let mut stream = tr
        .get_range_prefix(Key::from_tuple((ns.as_str(),)), RangeOptions::default())
        .await
        .unwrap();
    let mut results = Vec::new();
    while let Some(item) = stream.next().await {
        results.push(item.unwrap());
    }
    tr.commit().await.unwrap();

    // Only the 3 ns keys should appear; ns2/d should not
    assert_eq!(results.len(), 3);
    let ns2_prefix_key = Key::from_tuple((ns2.as_str(),));
    assert!(
        results
            .iter()
            .all(|(k, _)| !k.0.starts_with(ns2_prefix_key.0.as_ref())),
        "ns2 key should not appear in prefix scan"
    );
}

// ── sync wrappers ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn sync_clear_range_and_prefix() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();
        let ns = Uuid::new_v4().to_string();
        let k = |s: &str| Key::from_tuple((ns.as_str(), s));

        let mut tr = client.begin().unwrap();
        tr.set(&[
            (k("a"), Value::from("1")),
            (k("b"), Value::from("2")),
            (k("c"), Value::from("3")),
        ])
        .unwrap();
        tr.commit().unwrap();

        // clear_range: delete [a, b) → only "a"
        let mut tr = client.begin().unwrap();
        tr.clear_range(k("a"), k("b")).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let vals = tr.get(&[k("a"), k("b"), k("c")]).unwrap();
        tr.commit().unwrap();
        assert_eq!(vals[0], None, "a should be deleted");
        assert_eq!(vals[1], Some(Value::from("2")));
        assert_eq!(vals[2], Some(Value::from("3")));

        // clear_range_prefix: delete all remaining ns keys
        let mut tr = client.begin().unwrap();
        tr.clear_range_prefix(Key::from_tuple((ns.as_str(),)))
            .unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let vals = tr.get(&[k("b"), k("c")]).unwrap();
        tr.commit().unwrap();
        assert_eq!(vals[0], None);
        assert_eq!(vals[1], None);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sync_get_range_prefix() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();
        let ns = Uuid::new_v4().to_string();

        let mut tr = client.begin().unwrap();
        tr.set(&[
            (Key::from_tuple((ns.as_str(), "a")), Value::from("1")),
            (Key::from_tuple((ns.as_str(), "b")), Value::from("2")),
        ])
        .unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let results = tr
            .get_range_prefix(Key::from_tuple((ns.as_str(),)), RangeOptions::default())
            .unwrap();
        tr.commit().unwrap();

        assert_eq!(results.len(), 2);
    })
    .await
    .unwrap();
}

// ── pipeline clear_range ──────────────────────────────────────────────────────

#[tokio::test]
async fn pipeline_clear_range() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let k = |s: &str| Key::from_tuple((ns.as_str(), s));

    // Setup: write keys then clear_range_prefix in a pipeline
    let results = client
        .pipeline()
        .set(&[
            (k("a"), Value::from("1")),
            (k("b"), Value::from("2")),
            (k("c"), Value::from("3")),
        ])
        .clear_range(k("a"), k("c")) // deletes a and b
        .execute()
        .await
        .unwrap();

    assert!(matches!(results[0], PipelineResult::Set));
    assert!(matches!(results[1], PipelineResult::ClearRange));
    assert!(matches!(results[2], PipelineResult::Commit(_))); // implicit

    // Verify: a and b gone, c survives
    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(&[k("a"), k("b"), k("c")]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], None);
    assert_eq!(vals[1], None);
    assert_eq!(vals[2], Some(Value::from("3")));
}

#[tokio::test]
async fn pipeline_clear_range_prefix() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let k = |s: &str| Key::from_tuple((ns.as_str(), s));

    let results = client
        .pipeline()
        .set(&[(k("x"), Value::from("1")), (k("y"), Value::from("2"))])
        .clear_range_prefix(Key::from_tuple((ns.as_str(),)))
        .execute()
        .await
        .unwrap();

    assert!(matches!(results[1], PipelineResult::ClearRange));

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(&[k("x"), k("y")]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], None);
    assert_eq!(vals[1], None);
}

// ── atomic mutations ──────────────────────────────────────────────────────────

#[tokio::test]
async fn async_add_counter() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "counter"));

    // Initialize to 0
    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from(0i64.to_le_bytes().as_slice()))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    // Increment 3 times
    for _ in 0..3 {
        let mut tr = client.begin().await.unwrap();
        tr.add(key.clone(), 1).await.unwrap();
        tr.commit().await.unwrap();
    }

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(std::slice::from_ref(&key)).await.unwrap();
    tr.commit().await.unwrap();

    let raw = vals[0].as_ref().unwrap();
    let n = i64::from_le_bytes(raw.0.as_ref().try_into().unwrap());
    assert_eq!(n, 3);
}

#[tokio::test]
async fn async_bit_and_mask() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "bits"));

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from([0xFFu8].as_slice()))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    tr.bit_and(key.clone(), Value::from([0x0Fu8].as_slice()))
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], Some(Value::from([0x0Fu8].as_slice())));
}

#[tokio::test]
async fn async_compare_and_clear_match() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "cac"));

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from("expected"))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    tr.compare_and_clear(key.clone(), Value::from("expected"))
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(vals[0], None, "key should have been cleared");
}

#[tokio::test]
async fn async_compare_and_clear_no_match() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "cac"));

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from("actual"))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    tr.compare_and_clear(key.clone(), Value::from("wrong"))
        .await
        .unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(
        vals[0],
        Some(Value::from("actual")),
        "key should be unchanged"
    );
}

#[tokio::test]
async fn pipeline_add_counter() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "counter"));

    // Init + add in one pipeline
    let results = client
        .pipeline()
        .set(&[(key.clone(), Value::from(0i64.to_le_bytes().as_slice()))])
        .add(key.clone(), 1)
        .execute()
        .await
        .unwrap();

    assert!(matches!(results[0], PipelineResult::Set));
    assert!(matches!(results[1], PipelineResult::Mutate));
    assert!(matches!(results[2], PipelineResult::Commit(_))); // implicit

    // Verify value = 1
    let mut tr = client.begin().await.unwrap();
    let vals = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    let raw = vals[0].as_ref().unwrap();
    let n = i64::from_le_bytes(raw.0.as_ref().try_into().unwrap());
    assert_eq!(n, 1);
}

#[tokio::test]
async fn sync_add_counter() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();
        let ns = Uuid::new_v4().to_string();
        let key = Key::from_tuple((ns.as_str(), "counter"));

        let mut tr = client.begin().unwrap();
        tr.set(&[(key.clone(), Value::from(0i64.to_le_bytes().as_slice()))])
            .unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        tr.add(key.clone(), 5).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin().unwrap();
        let vals = tr.get(&[key]).unwrap();
        tr.commit().unwrap();

        let raw = vals[0].as_ref().unwrap();
        let n = i64::from_le_bytes(raw.0.as_ref().try_into().unwrap());
        assert_eq!(n, 5);
    })
    .await
    .unwrap();
}

// ── GetMappedRange ────────────────────────────────────────────────────────────
//
// Layout mirrors the foundationdb-rs crate tests:
//   index keys: ("index", <ns>, <pk>)  → b""      (primary range)
//   data  keys: ("data",  <pk>, "v")   → b"val<pk>" (secondary, fetched by mapper)
//
// Mapper: pack(&("data", "{K[2]}", "{...}"))
//   For each index key ("index", ns, pk), K[2] = pk.
//   FDB scans the range ("data", pk, ...) which contains ("data", pk, "v").
//
// This is the same 3-element mapper format as the foundationdb-rs crate tests.
// We use a ns UUID in the INDEX keys to prevent cross-test collisions; the DATA
// keys also include ns as K[1] in the mapper to make the secondary range unique.
//
// Wait — actually we separate the namespacing:
//   The DATA key is ("data", ns, pk, "v") so we use a 4-element mapper:
//     pack(&("data", ns, "{K[2]}", "{...}"))
//
// This mirrors the approach where the namespace is a literal in the mapper,
// and {K[2]} is substituted with the integer pk.

type KvPairs = Vec<(Key, Value)>;

fn build_mapped_range_data(ns: &str) -> (KvPairs, KvPairs) {
    let mut data = Vec::new();
    let mut index = Vec::new();
    for pk in 0i32..5 {
        // Data has a sub-key "v" so the secondary range "("data", ns, pk, ...)" is non-empty
        data.push((
            Key::from_tuple(("data", ns, pk, "v")),
            Value::from(format!("val{pk}").as_str()),
        ));
        index.push((
            Key::from_tuple(("index", ns, pk)),
            Value::from(b"".as_slice()),
        ));
    }
    (data, index)
}

fn make_mapper(ns: &str) -> bytes::Bytes {
    // Use foundationdb's own tuple::pack (same format FDB expects in get_mapped_range).
    // Mapper: ("data", ns, "{K[2]}", "{...}")
    //   {K[2]} = element at index 2 of the PRIMARY (index) key = pk (i32)
    //   {…}    = scan all keys under ("data", ns, pk)
    // Data keys ("data", ns, pk, "v") start with prefix ("data", ns, pk). ✓
    bytes::Bytes::from(foundationdb::tuple::pack(&("data", ns, "{K[2]}", "{...}")))
}

fn check_mapped_results(results: &[MappedKeyValue], _ns: &str) {
    assert_eq!(results.len(), 5, "expected 5 mapped entries");
    let mut seen: Vec<i32> = results
        .iter()
        .map(|mkv| {
            // primary key = ("index", ns, pk)
            let (_, _, pk): (String, String, i32) = mkv.key.unpack_tuple().unwrap();
            // each mapped entry should contain the data row ("data", ns, pk, "v")
            assert_eq!(
                mkv.mapped.len(),
                1,
                "expected one secondary row per primary"
            );
            let (dk, dv) = &mkv.mapped[0];
            let (_, _, dpk, _field): (String, String, i32, String) = dk.unpack_tuple().unwrap();
            assert_eq!(dpk, pk, "secondary key pk mismatch");
            assert_eq!(dv.as_bytes(), format!("val{pk}").as_bytes());
            pk
        })
        .collect();
    seen.sort();
    assert_eq!(seen, vec![0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn async_get_mapped_range_basic() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let ns = Uuid::new_v4().to_string();
    let (data, index) = build_mapped_range_data(&ns);

    let mut tr = client.begin().await.unwrap();
    tr.set(&data).await.unwrap();
    tr.set(&index).await.unwrap();
    tr.commit().await.unwrap();

    let mapper = make_mapper(&ns);
    // Range over all index keys for this ns
    let low = Key::from_tuple(("index", ns.as_str()));
    let high = {
        let mut packed = low.as_bytes().to_vec();
        let mut i = packed.len();
        while i > 0 && packed[i - 1] == 0xFF {
            i -= 1;
        }
        packed[i - 1] += 1;
        packed.truncate(i);
        Key(bytes::Bytes::from(packed))
    };

    let mut tr = client.begin().await.unwrap();
    let stream = tr
        .get_mapped_range(low, high, mapper, RangeOptions::default())
        .await
        .unwrap();
    futures::pin_mut!(stream);
    let mut results = Vec::new();
    while let Some(item) = stream.next().await {
        results.push(item.unwrap());
    }
    tr.commit().await.unwrap();

    check_mapped_results(&results, &ns);
}

#[tokio::test]
async fn sync_get_mapped_range() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();
        let ns = Uuid::new_v4().to_string();
        let (data, index) = build_mapped_range_data(&ns);

        let mut tr = client.begin().unwrap();
        tr.set(&data).unwrap();
        tr.set(&index).unwrap();
        tr.commit().unwrap();

        let mapper = make_mapper(&ns);
        let low = Key::from_tuple(("index", ns.as_str()));
        let high = {
            let mut packed = low.as_bytes().to_vec();
            let mut i = packed.len();
            while i > 0 && packed[i - 1] == 0xFF {
                i -= 1;
            }
            packed[i - 1] += 1;
            packed.truncate(i);
            Key(bytes::Bytes::from(packed))
        };

        let mut tr = client.begin().unwrap();
        let results = tr
            .get_mapped_range(low, high, mapper, RangeOptions::default())
            .unwrap();
        tr.commit().unwrap();

        check_mapped_results(&results, &ns);
    })
    .await
    .unwrap();
}

// ── Tenant tests ─────────────────────────────────────────────────────────────

/// Create an FDB tenant via fdbcli. Tenant mode is enabled at cluster init.
fn create_fdb_tenant(name: &str) {
    let status = std::process::Command::new("fdbcli")
        .args(["--exec", &format!("tenant create {name}")])
        .status()
        .expect("fdbcli not found — tenant tests must run inside Docker");
    assert!(status.success(), "fdbcli tenant create {name} failed");
}

#[tokio::test]
async fn async_tenant_set_get() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let tenant = format!("test-tenant-{}", Uuid::new_v4().simple());
    create_fdb_tenant(&tenant);

    let k = Key::from_tuple(("tenant-key",));
    let v = Value::from("tenant-value");

    // Write inside tenant
    let mut tr = client.begin_with_tenant(&tenant).await.unwrap();
    tr.set(&[(k.clone(), v.clone())]).await.unwrap();
    tr.commit().await.unwrap();

    // Read back inside tenant
    let mut tr = client.begin_with_tenant(&tenant).await.unwrap();
    let vals = tr.get(std::slice::from_ref(&k)).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(vals[0], Some(v.clone()), "tenant read-back failed");

    // Same key in root keyspace must be absent (tenant isolation)
    let mut tr = client.begin().await.unwrap();
    let root_vals = tr.get(std::slice::from_ref(&k)).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(root_vals[0], None, "key leaked into root keyspace");
}

#[tokio::test]
async fn async_tenant_isolation() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let tenant_a = format!("test-tenant-a-{}", Uuid::new_v4().simple());
    let tenant_b = format!("test-tenant-b-{}", Uuid::new_v4().simple());
    create_fdb_tenant(&tenant_a);
    create_fdb_tenant(&tenant_b);

    let k = Key::from_tuple(("shared-key",));
    let v_a = Value::from("value-from-a");

    // Write in tenant A
    let mut tr = client.begin_with_tenant(&tenant_a).await.unwrap();
    tr.set(&[(k.clone(), v_a.clone())]).await.unwrap();
    tr.commit().await.unwrap();

    // Must not be visible from tenant B
    let mut tr = client.begin_with_tenant(&tenant_b).await.unwrap();
    let vals = tr.get(std::slice::from_ref(&k)).await.unwrap();
    tr.commit().await.unwrap();
    assert_eq!(vals[0], None, "key from tenant A leaked into tenant B");
}

#[tokio::test]
async fn sync_tenant_set_get() {
    let addr = start_server().await;
    tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr}")).unwrap();
        let tenant = format!("test-tenant-sync-{}", Uuid::new_v4().simple());
        create_fdb_tenant(&tenant);

        let k = Key::from_tuple(("sync-tenant-key",));
        let v = Value::from("sync-tenant-value");

        let mut tr = client.begin_with_tenant(&tenant).unwrap();
        tr.set(&[(k.clone(), v.clone())]).unwrap();
        tr.commit().unwrap();

        let mut tr = client.begin_with_tenant(&tenant).unwrap();
        let vals = tr.get(std::slice::from_ref(&k)).unwrap();
        tr.commit().unwrap();
        assert_eq!(vals[0], Some(v));
    })
    .await
    .unwrap();
}

// ── Watch tests ───────────────────────────────────────────────────────────────

#[tokio::test]
async fn async_watch_fires_on_key_change() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let k = Key::from(format!("watch-key-{}", Uuid::new_v4().simple()).into_bytes());
    let v = Value::from("initial");

    // Write an initial value so the key exists.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[(k.clone(), v)]).await.unwrap();
    tr.commit().await.unwrap();

    // Start the watch in the background.
    let client2 = client.clone();
    let k2 = k.clone();
    let watch_task = tokio::spawn(async move { client2.watch(k2).await });

    // Give the watch a moment to register before we modify the key.
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Modify the key — this should fire the watch.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[(k, Value::from("changed"))]).await.unwrap();
    tr.commit().await.unwrap();

    // Watch should resolve within a reasonable timeout.
    tokio::time::timeout(tokio::time::Duration::from_secs(10), watch_task)
        .await
        .expect("watch timed out")
        .expect("task panicked")
        .expect("watch returned error");
}

#[tokio::test]
async fn async_watch_fires_on_new_key() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // Watch a key that doesn't exist yet.
    let k = Key::from(format!("watch-new-{}", Uuid::new_v4().simple()).into_bytes());

    let client2 = client.clone();
    let k2 = k.clone();
    let watch_task = tokio::spawn(async move { client2.watch(k2).await });

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Create the key — watch should fire.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[(k, Value::from("created"))]).await.unwrap();
    tr.commit().await.unwrap();

    tokio::time::timeout(tokio::time::Duration::from_secs(10), watch_task)
        .await
        .expect("watch timed out")
        .expect("task panicked")
        .expect("watch returned error");
}

#[tokio::test]
async fn sync_watch_fires_on_key_change() {
    let addr = start_server().await;

    // Write initial value via the async client.
    let async_client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let k = Key::from(format!("sync-watch-{}", Uuid::new_v4().simple()).into_bytes());
    let mut tr = async_client.begin().await.unwrap();
    tr.set(&[(k.clone(), Value::from("initial"))])
        .await
        .unwrap();
    tr.commit().await.unwrap();

    // Run the blocking sync watch inside spawn_blocking (as all sync tests do).
    let addr2 = addr.clone();
    let k2 = k.clone();
    let watch_task = tokio::task::spawn_blocking(move || {
        let client = FdbGatewayClient::connect(format!("http://{addr2}")).unwrap();
        client.watch(k2)
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Modify the key — watch should fire.
    let mut tr = async_client.begin().await.unwrap();
    tr.set(&[(k, Value::from("changed"))]).await.unwrap();
    tr.commit().await.unwrap();

    tokio::time::timeout(tokio::time::Duration::from_secs(10), watch_task)
        .await
        .expect("watch timed out")
        .expect("task panicked")
        .expect("watch returned error");
}

// ── Versionstamp tests ────────────────────────────────────────────────────────

#[tokio::test]
async fn async_commit_versionstamp_present() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // Build a key with a 10-byte versionstamp placeholder followed by a 4-byte
    // LE offset indicating where the placeholder starts within the key bytes.
    let prefix = format!("vs-{}", Uuid::new_v4()).into_bytes();
    let mut key_bytes = prefix.clone();
    key_bytes.extend_from_slice(&[0u8; 10]); // 10-byte versionstamp placeholder
    key_bytes.extend_from_slice(&(prefix.len() as u32).to_le_bytes()); // 4-byte LE offset

    let mut tr = client.begin().await.unwrap();
    tr.set_versionstamped_key(
        Key::from(bytes::Bytes::from(key_bytes)),
        Value::from("stamped-value"),
    )
    .await
    .unwrap();
    let metrics = tr.commit().await.unwrap();

    let vs = metrics
        .versionstamp
        .expect("expected a versionstamp for a write transaction");
    assert_eq!(vs.len(), 10, "versionstamp must be 10 bytes");
}

#[tokio::test]
async fn async_commit_plain_write_has_versionstamp() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    // Any committed write transaction receives a 10-byte versionstamp from FDB.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[(
        Key::from_tuple((format!("vs-plain-{}", Uuid::new_v4()).as_str(),)),
        Value::from("v"),
    )])
    .await
    .unwrap();
    let metrics = tr.commit().await.unwrap();

    let vs = metrics
        .versionstamp
        .expect("expected a versionstamp for a write transaction");
    assert_eq!(vs.len(), 10, "versionstamp must be 10 bytes");
}

#[tokio::test]
async fn pipeline_commit_has_versionstamp() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "k"));

    // Implicit commit — versionstamp should be present for any write pipeline.
    let results = client
        .pipeline()
        .set(&[(key, Value::from("v"))])
        .execute()
        .await
        .unwrap();

    if let PipelineResult::Commit(vs) = &results[results.len() - 1] {
        let vs = vs
            .as_ref()
            .expect("write pipeline must have a versionstamp");
        assert_eq!(vs.len(), 10);
    } else {
        panic!("last result should be Commit");
    }
}

#[tokio::test]
async fn pipeline_explicit_commit_has_versionstamp() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let ns = Uuid::new_v4().to_string();
    let key = Key::from_tuple((ns.as_str(), "k"));

    // Explicit commit position.
    let results = client
        .pipeline()
        .set(&[(key, Value::from("v"))])
        .commit()
        .execute()
        .await
        .unwrap();

    if let PipelineResult::Commit(vs) = &results[results.len() - 1] {
        let vs = vs
            .as_ref()
            .expect("write pipeline must have a versionstamp");
        assert_eq!(vs.len(), 10);
    } else {
        panic!("last result should be Commit");
    }
}

// ── Read-version pinning ──────────────────────────────────────────────────────

#[tokio::test]
async fn get_read_version_returns_positive() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let mut tr = client.begin().await.unwrap();
    let version = tr.get_read_version().await.unwrap();
    tr.rollback().await.unwrap();

    assert!(
        version > 0,
        "read version should be positive, got {version}"
    );
}

#[tokio::test]
async fn set_read_version_pins_snapshot() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = Key::from(prefix());

    // Write "v1" so the key exists.
    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), Value::from("v1"))]).await.unwrap();
    tr.commit().await.unwrap();

    // Capture a read version *after* v1 is committed.
    let mut tr1 = client.begin().await.unwrap();
    let pinned = tr1.get_read_version().await.unwrap();
    tr1.rollback().await.unwrap();

    // Overwrite with "v2" in a new committed transaction.
    let mut tr2 = client.begin().await.unwrap();
    tr2.set(&[(key.clone(), Value::from("v2"))]).await.unwrap();
    tr2.commit().await.unwrap();

    // A transaction pinned to the old version should still see "v1".
    let mut tr3 = client.begin().await.unwrap();
    tr3.set_read_version(pinned).await.unwrap();
    let results = tr3.get(std::slice::from_ref(&key)).await.unwrap();
    tr3.rollback().await.unwrap();

    assert_eq!(
        results[0],
        Some(Value::from("v1")),
        "pinned transaction should see v1, not v2"
    );
}

// ── Compression ───────────────────────────────────────────────────────────────

/// Round-trip a 64 KB value to verify that gzip-compressed messages are
/// correctly sent and received end-to-end.  The value is highly compressible
/// (single repeated byte) so this exercises both encode and decode paths.
#[tokio::test]
async fn large_value_compression_roundtrip() {
    let addr = start_server().await;
    let client = AsyncFdbGatewayClient::connect(format!("http://{addr}"))
        .await
        .unwrap();

    let key = {
        let mut k = prefix();
        k.push(0x00);
        Key::from(k)
    };
    let large_val = Value::from(vec![0x42u8; 64 * 1024]);

    let mut tr = client.begin().await.unwrap();
    tr.set(&[(key.clone(), large_val.clone())]).await.unwrap();
    tr.commit().await.unwrap();

    let mut tr = client.begin().await.unwrap();
    let results = tr.get(&[key]).await.unwrap();
    tr.commit().await.unwrap();

    assert_eq!(results[0], Some(large_val));
}
