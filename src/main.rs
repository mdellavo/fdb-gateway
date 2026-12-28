use std::net::SocketAddr;
use std::sync::Arc;

use axum::http::StatusCode;
use axum::routing::get;
use prometheus::{Registry, TextEncoder};
use tokio::sync::watch;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use fdb_gateway::auth::AuthInterceptor;
use fdb_gateway::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use fdb_gateway::concurrency::ConcurrencyLimiter;
use fdb_gateway::http_json::{http_json_server, TlsConfig};
use fdb_gateway::metrics::Metrics;
use fdb_gateway::otel::{init_tracer, TracingInterceptor};
use fdb_gateway::proto::fdb_gateway_server::FdbGatewayServer;
use fdb_gateway::server::GatewayServer;
use tonic::codec::CompressionEncoding;
use tonic::transport::{Certificate, Identity, ServerTlsConfig};
use tonic_web::GrpcWebLayer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialise the OTel tracer provider before the tracing subscriber so the
    // OTel layer is wired up from the very first log line. When OTEL_SDK_DISABLED
    // or OTEL_EXPORTER_OTLP_ENDPOINT is not set the gateway still starts — we
    // log a message and continue without distributed tracing.
    let tracer_provider = match init_tracer() {
        Ok(p) => {
            tracing::debug!("OpenTelemetry OTLP exporter initialised");
            Some(p)
        }
        Err(e) => {
            // eprintln because the tracing subscriber isn't wired up yet.
            eprintln!("info: OpenTelemetry disabled: {e}");
            None
        }
    };

    let env_filter = tracing_subscriber::EnvFilter::from_default_env();

    if let Some(ref provider) = tracer_provider {
        use opentelemetry::trace::TracerProvider as _;
        let tracer = provider.tracer("fdb-gateway");
        let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tracing_subscriber::fmt::layer())
            .with(otel_layer)
            .init();
    } else {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tracing_subscriber::fmt::layer())
            .init();
    }

    // SAFETY: called once at process start before any FDB operations
    let _network = unsafe { foundationdb::boot() };

    let cluster_file = std::env::var("FDB_CLUSTER_FILE")
        .unwrap_or_else(|_| "/etc/foundationdb/fdb.cluster".to_string());

    let db = foundationdb::Database::from_path(&cluster_file)?;
    // Separate handle used only by the health-check endpoint.
    let health_db = foundationdb::Database::from_path(&cluster_file)?;

    let registry = Arc::new(Registry::new());
    let metrics = Arc::new(Metrics::new(&registry)?);

    let metrics_addr: SocketAddr = std::env::var("METRICS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:9090".to_string())
        .parse()?;

    let cb = Arc::new(CircuitBreaker::new(
        CircuitBreakerConfig::from_env(),
        Arc::clone(&metrics),
    ));
    let limiter = Arc::new(ConcurrencyLimiter::from_env(Arc::clone(&metrics)));
    let svc = Arc::new(GatewayServer::new(db, metrics, cb, limiter));
    let auth_interceptor = AuthInterceptor::from_env();

    // Keep a handle to the transaction map so we can drain it after the gRPC
    // server has fully drained in-flight RPCs.
    let transactions = Arc::clone(&svc.transactions);
    let svc_for_http = Arc::clone(&svc);

    let addr: SocketAddr = std::env::var("LISTEN_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("fdb-gateway listening on {}", addr);
    tracing::info!("metrics listening on http://{}/metrics", metrics_addr);

    // Shutdown channel: gRPC server sends `true` once a signal is received so
    // the metrics server can also stop gracefully.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    tokio::spawn(metrics_server(
        metrics_addr,
        Arc::clone(&registry),
        health_db,
        shutdown_rx.clone(),
    ));

    if let Ok(http_addr_str) = std::env::var("HTTP_ADDR") {
        let http_addr: SocketAddr = http_addr_str.parse()?;
        let http_tls = match (
            std::env::var("TLS_CERT_FILE").ok(),
            std::env::var("TLS_KEY_FILE").ok(),
        ) {
            (Some(cert_path), Some(key_path)) => Some(TlsConfig {
                cert_path,
                key_path,
                client_ca_path: std::env::var("TLS_CLIENT_CA_FILE").ok(),
            }),
            _ => None,
        };
        tokio::spawn(http_json_server(
            http_addr,
            Arc::clone(&svc_for_http),
            http_tls,
            shutdown_rx,
        ));
        tracing::info!("http gateway listening on {}", http_addr);
    }

    // TracingInterceptor (outer) runs first: extracts traceparent and stores
    // the OTel Context in request extensions before auth runs.
    // GrpcWebLayer (outermost) translates gRPC-Web framing to standard gRPC
    // before interceptors see the request, so JWT, RBAC, and tracing all work
    // unchanged.  accept_http1(true) is required for gRPC-Web over HTTP/1.1.
    let mut builder = tonic::transport::Server::builder()
        .accept_http1(true)
        .layer(GrpcWebLayer::new())
        .layer(tonic::service::InterceptorLayer::new(TracingInterceptor))
        .layer(tonic::service::InterceptorLayer::new(auth_interceptor));

    // Enable gzip and zstd compression on the service.  The server will:
    //   • accept compressed requests from clients that send them, and
    //   • compress responses when the client advertises it can accept them
    //     (via the grpc-accept-encoding request header).
    let gateway_svc = FdbGatewayServer::new((*svc).clone())
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .send_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Zstd);

    // `serve_with_shutdown` stops accepting new connections when the signal
    // future resolves, then waits for all in-flight RPCs to complete before
    // returning. Open transactions are drained afterwards.
    let signal = async move {
        shutdown_signal().await;
        // Notify the metrics server.
        let _ = shutdown_tx.send(true);
    };

    match (
        std::env::var("TLS_CERT_FILE").ok(),
        std::env::var("TLS_KEY_FILE").ok(),
    ) {
        (Some(cert_path), Some(key_path)) => {
            let cert = tokio::fs::read(&cert_path).await?;
            let key = tokio::fs::read(&key_path).await?;
            let identity = Identity::from_pem(cert, key);
            let mut tls = ServerTlsConfig::new().identity(identity);
            if let Ok(ca_path) = std::env::var("TLS_CLIENT_CA_FILE") {
                let ca_pem = tokio::fs::read(&ca_path).await?;
                tls = tls.client_ca_root(Certificate::from_pem(ca_pem));
                tracing::info!(
                    "mTLS enabled (cert: {cert_path}, key: {key_path}, client CA: {ca_path})"
                );
            } else {
                tracing::info!("TLS enabled (cert: {cert_path}, key: {key_path})");
            }
            builder
                .tls_config(tls)?
                .add_service(gateway_svc)
                .serve_with_shutdown(addr, signal)
                .await?;
        }
        (None, None) => {
            tracing::info!("TLS not configured, serving plaintext");
            builder
                .add_service(gateway_svc)
                .serve_with_shutdown(addr, signal)
                .await?;
        }
        _ => {
            anyhow::bail!("TLS_CERT_FILE and TLS_KEY_FILE must both be set or both be unset");
        }
    }

    // All in-flight RPCs have finished. Roll back any transactions that were
    // open when the signal arrived (e.g. client disconnected mid-flight).
    // Dropping a foundationdb::Transaction causes the FDB C client to abort it.
    let open = transactions.len();
    if open > 0 {
        tracing::info!("shutdown: rolling back {open} open transaction(s)");
        transactions.clear();
    } else {
        tracing::info!("shutdown: no open transactions");
    }

    // Flush any buffered spans before exit.
    if let Some(provider) = tracer_provider {
        if let Err(e) = provider.shutdown() {
            tracing::warn!("OTel tracer shutdown error: {e}");
        }
    }

    tracing::info!("fdb-gateway stopped");
    Ok(())
}

async fn metrics_server(
    addr: SocketAddr,
    registry: Arc<Registry>,
    db: foundationdb::Database,
    mut shutdown: watch::Receiver<bool>,
) {
    let db = Arc::new(db);
    let app = axum::Router::new()
        .route(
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
        )
        .route("/healthz/live", get(|| async { StatusCode::OK }))
        .route(
            "/healthz/ready",
            get(move || {
                let db = Arc::clone(&db);
                async move {
                    let result = async {
                        let tr = db.create_trx()?;
                        tr.get_read_version().await
                    }
                    .await;
                    match result {
                        Ok(_) => StatusCode::OK,
                        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
                    }
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind metrics address");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.wait_for(|v| *v).await;
        })
        .await
        .expect("metrics server failed");
}

/// Resolves when SIGTERM or SIGINT is received.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c  => { tracing::info!("received SIGINT — shutting down"); },
        _ = terminate => { tracing::info!("received SIGTERM — shutting down"); },
    }
}
