fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out_dir = std::env::var("OUT_DIR").unwrap();
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true) // needed for integration tests
        .file_descriptor_set_path(format!("{out_dir}/fdb_gateway_descriptor.bin"))
        .compile_protos(&["proto/fdb_gateway.proto"], &["proto"])?;
    Ok(())
}
