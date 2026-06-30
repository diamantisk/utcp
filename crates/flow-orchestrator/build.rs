fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path("../../target/orchestrator_descriptor.bin")
        .compile_protos(
            &["../../proto/orchestrator/v1/orchestrator.proto"],
            &["../../proto"],
        )?;
    Ok(())
}
