pub mod auth;
pub mod circuit_breaker;
pub mod metrics;
pub mod otel;
pub mod server;

pub mod proto {
    tonic::include_proto!("fdb_gateway.v1");
}
