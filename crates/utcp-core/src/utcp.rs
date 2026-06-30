//! UTCP Protobuf Module
//!
//! This module exposes the generated protobuf code for the UTCP API at
//! `crate::utcp::v1`, matching references across the codebase.

pub mod v1 {
    tonic::include_proto!("utcp.v1");
}
