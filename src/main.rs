use std::net::SocketAddr;
use std::sync::Arc;

use axum::routing::get;
use prometheus::{Registry, TextEncoder};

use fdb_gateway::metrics::Metrics;
use fdb_gateway::proto::fdb_gateway_server::FdbGatewayServer;
use fdb_gateway::server::GatewayServer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // SAFETY: called once at process start before any FDB operations
    let _network = unsafe { foundationdb::boot() };

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file)?;

    let registry = Arc::new(Registry::new());
    let metrics = Arc::new(Metrics::new(&registry)?);

    let metrics_addr: SocketAddr = std::env::var("METRICS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:9090".to_string())
        .parse()?;

    tokio::spawn(metrics_server(metrics_addr, Arc::clone(&registry)));

    let svc = GatewayServer::new(db, metrics);

    let addr: SocketAddr = std::env::var("LISTEN_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("fdb-gateway listening on {}", addr);
    tracing::info!("metrics listening on http://{}/metrics", metrics_addr);

    tonic::transport::Server::builder()
        .add_service(FdbGatewayServer::new(svc))
        .serve(addr)
        .await?;

    Ok(())
}

async fn metrics_server(addr: SocketAddr, registry: Arc<Registry>) {
    let app = axum::Router::new().route(
        "/metrics",
        get(move || {
            let registry = Arc::clone(&registry);
            async move {
                let encoder = TextEncoder::new();
                let mut buf = String::new();
                encoder
                    .encode_utf8(&registry.gather(), &mut buf)
                    .expect("metrics encoding failed");
                (
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; version=0.0.4",
                    )],
                    buf,
                )
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind metrics address");
    axum::serve(listener, app)
        .await
        .expect("metrics server failed");
}
