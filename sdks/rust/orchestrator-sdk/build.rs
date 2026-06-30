fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile UTCP Flow Orchestrator protobuf files
    tonic_build::configure()
        .build_server(false) // Client-only SDK
        .build_client(true)
        .build_transport(false)
        .client_mod_attribute(".", "#[allow(clippy::all)]")
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(
            &[
                "../../../proto/orchestrator/v1/orchestrator.proto",
            ],
            &["../../../proto"],
        )?;

    Ok(())
}