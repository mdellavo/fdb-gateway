fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true) // needed for integration tests
        .compile_protos(&["proto/fdb_gateway.proto"], &["proto"])?;
    Ok(())
}
