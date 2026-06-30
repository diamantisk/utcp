//! # UTCP Ephemeral SDK for Rust
//!
//! This SDK enables Rust applications to register and execute tools locally
//! while integrating with the UTCP Ephemeral Gateway.
//!
//! ## Features
//!
//! - **gRPC Transport**: High-performance bidirectional streaming
//! - **WebSocket Transport**: Universal fallback for browsers/proxies
//! - **Authentication**: JWT tokens, API keys, mTLS support
//! - **Auto-reconnect**: Exponential backoff on connection loss
//! - **Heartbeat**: Keep-alive mechanism to maintain connections
//! - **Streaming**: Support for partial results and logs
//! - **Type-safe**: Compile-time guarantees via Rust's type system
//!
//! ## Quick Start
//!
//! ```no_run
//! use utcp_ephemeral_sdk::{EphemeralClient, ToolInterface, Param, ParamType};
//! use serde_json::json;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = EphemeralClient::builder()
//!         .endpoint("https://gateway.example.com:50053")
//!         .session_id("session_xyz")
//!         .jwt_token("eyJ...")
//!         .build()
//!         .await?;
//!
//!     client.register_tool(
//!         "local.file_search.v1",
//!         ToolInterface {
//!             description: "Search local files".into(),
//!             input_params: vec![
//!                 Param::new("query", ParamType::String),
//!             ],
//!             output_params: vec![
//!                 Param::new("results", ParamType::Array),
//!             ],
//!             ..Default::default()
//!         },
//!         |params, _ctx| async move {
//!             let query: String = params.get("query")?;
//!             let results = search_files(&query).await?;
//!             Ok(json!({"results": results}))
//!         }
//!     ).await?;
//!
//!     client.run().await?;
//!     Ok(())
//! }
//! ```

pub mod client;
pub mod config;
pub mod error;
pub mod handler;
pub mod transport;
pub mod types;

// Re-export commonly used types
pub use client::EphemeralClient;
pub use config::{ClientConfig, ClientConfigBuilder};
pub use error::{Error, Result};
pub use handler::{StreamingContext, ToolHandler, ToolHandlerFn};
pub use types::{Param, ParamType, ParamValue, ToolInterface, ToolMetadata};

// Include generated protobuf code
pub mod proto {
    pub mod utcp {
        pub mod ephemeral {
            pub mod v1 {
                tonic::include_proto!("utcp.ephemeral.v1");
            }
        }
        pub mod v1 {
            tonic::include_proto!("utcp.v1");
        }
    }
}
