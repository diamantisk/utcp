fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Compile UTCP Ephemeral Gateway protobuf files
    tonic_build::configure()
        .build_server(false) // Client-only SDK
        .build_client(true)
        .build_transport(false)
        .client_mod_attribute(".", "#[allow(clippy::all)]")
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(
            &[
                "../../../proto/utcp/ephemeral/v1/ephemeral_tools.proto",
                "../../../proto/utcp/v1/utcp.proto",
            ],
            &["../../../proto"],
        )?;

    Ok(())
}
