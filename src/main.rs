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
    let svc = GatewayServer::new(db);

    let addr = std::env::var("LISTEN_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    tracing::info!("fdb-gateway listening on {}", addr);

    tonic::transport::Server::builder()
        .add_service(FdbGatewayServer::new(svc))
        .serve(addr)
        .await?;

    Ok(())
}
