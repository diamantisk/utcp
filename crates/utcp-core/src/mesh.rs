//! Mesh Protobuf Module
//!
//! Exposes generated protobuf code for mesh gossip API at `crate::mesh::v1`.

pub mod v1 {
    tonic::include_proto!("utcp.mesh.v1");
}
