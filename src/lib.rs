pub mod server;

pub mod proto {
    tonic::include_proto!("fdb_gateway.v1");
}
