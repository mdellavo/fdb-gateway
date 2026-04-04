use std::net::SocketAddr;
use std::sync::Arc;

use axum::routing::get;
use prometheus::{Registry, TextEncoder};

use fdb_gateway::auth::AuthInterceptor;
use fdb_gateway::metrics::Metrics;
use fdb_gateway::proto::fdb_gateway_server::FdbGatewayServer;
use fdb_gateway::server::GatewayServer;
use tonic::transport::{Identity, ServerTlsConfig};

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
    let auth_interceptor = AuthInterceptor::from_env();

    let addr: SocketAddr = std::env::var("LISTEN_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("fdb-gateway listening on {}", addr);
    tracing::info!("metrics listening on http://{}/metrics", metrics_addr);

    let mut builder = tonic::transport::Server::builder();

    match (
        std::env::var("TLS_CERT_FILE").ok(),
        std::env::var("TLS_KEY_FILE").ok(),
    ) {
        (Some(cert_path), Some(key_path)) => {
            let cert = tokio::fs::read(&cert_path).await?;
            let key = tokio::fs::read(&key_path).await?;
            let identity = Identity::from_pem(cert, key);
            let tls = ServerTlsConfig::new().identity(identity);
            tracing::info!("TLS enabled (cert: {cert_path}, key: {key_path})");
            builder
                .tls_config(tls)?
                .add_service(FdbGatewayServer::with_interceptor(svc, auth_interceptor))
                .serve(addr)
                .await?;
        }
        (None, None) => {
            tracing::info!("TLS not configured, serving plaintext");
            builder
                .add_service(FdbGatewayServer::with_interceptor(svc, auth_interceptor))
                .serve(addr)
                .await?;
        }
        _ => {
            anyhow::bail!("TLS_CERT_FILE and TLS_KEY_FILE must both be set or both be unset");
        }
    }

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
