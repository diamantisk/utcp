use std::env;
use std::path::{Path, PathBuf};

fn pick_existing(candidates: &[&'static str]) -> &'static str {
    for &p in candidates.iter() {
        if Path::new(p).exists() {
            return p;
        }
    }
    panic!(
        "No candidate proto found. Looked for: {}",
        candidates.join(", ")
    );
}

fn main() {
    // Prefer workspace root protos, fall back to crate-local mirrors
    const UTCP_CANDIDATES: &[&str] = &[
        "../../proto/utcp/v1/utcp.proto", // workspace root
        "proto/utcp/v1/utcp.proto",       // crate-local mirror
        "utcp.proto",
    ];
    const MESH_CANDIDATES: &[&str] = &[
        "../../proto/utcp/mesh/v1/cross_server_gossip.proto", // workspace root
        "proto/utcp/mesh/v1/cross_server_gossip.proto",       // crate-local mirror
        "cross_server_gossip.proto",
    ];
    const EPHEMERAL_CANDIDATES: &[&str] = &[
        "../../proto/utcp/ephemeral/v1/ephemeral_tools.proto", // workspace root
        "proto/utcp/ephemeral/v1/ephemeral_tools.proto",       // crate-local mirror
        "ephemeral_tools.proto",
    ];

    let utcp_path = PathBuf::from(pick_existing(UTCP_CANDIDATES));
    let mesh_path = PathBuf::from(pick_existing(MESH_CANDIDATES));
    let ephemeral_path = PathBuf::from(pick_existing(EPHEMERAL_CANDIDATES));

    // Rebuild when these change (both workspace and crate-local mirrors)
    println!("cargo:rerun-if-changed={}", utcp_path.display());
    println!("cargo:rerun-if-changed={}", mesh_path.display());
    println!("cargo:rerun-if-changed={}", ephemeral_path.display());
    println!("cargo:rerun-if-changed=../../proto");
    println!("cargo:rerun-if-changed=proto");

    let out_dir = env::var("OUT_DIR").expect("OUT_DIR not set");
    let descriptor_path = PathBuf::from(out_dir).join("utcp_descriptor.bin");

    tonic_build::configure()
        .protoc_arg("--experimental_allow_proto3_optional")
        .file_descriptor_set_path(&descriptor_path)
        .compile_protos(
            &[
                utcp_path.as_path(),
                mesh_path.as_path(),
                ephemeral_path.as_path(),
            ],
            &["../../proto", "proto", "."],
        )
        .expect("Failed to compile protos");
}
