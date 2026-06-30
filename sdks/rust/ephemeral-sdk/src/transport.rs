use crate::config::{ClientConfig, TransportType};
use crate::error::Result;
use async_trait::async_trait;

pub mod grpc;
pub mod websocket;

/// Transport abstraction for connecting to Ephemeral Gateway
#[async_trait]
pub trait Transport: Send + Sync {
    /// Connect to the gateway
    async fn connect(&mut self) -> Result<()>;

    /// Disconnect from the gateway
    async fn disconnect(&mut self) -> Result<()>;

    /// Check if connected
    fn is_connected(&self) -> bool;

    /// Send a message
    async fn send(&mut self, message: TransportMessage) -> Result<()>;

    /// Receive a message (blocking)
    async fn recv(&mut self) -> Result<Option<TransportMessage>>;
}

/// Transport message types
#[derive(Debug, Clone)]
pub enum TransportMessage {
    /// Client hello (initial registration)
    ClientHello {
        session_id: Option<String>,
        tenant_id: Option<String>,
        auth_token: String,
    },

    /// Register a tool
    RegisterTool {
        tool_name: String,
        interface: String, // JSON-encoded ToolInterface
    },

    /// Unregister a tool
    UnregisterTool { tool_name: String },

    /// Tool invocation assignment
    InvokeAssignment {
        invocation_id: String,
        tool_name: String,
        parameters: String, // JSON-encoded parameters
    },

    /// Tool execution started
    ExecutionStarted { invocation_id: String },

    /// Partial result
    PartialResult {
        invocation_id: String,
        data: String, // JSON-encoded partial data
    },

    /// Log message
    LogMessage {
        invocation_id: String,
        level: String,
        message: String,
    },

    /// Metrics
    Metrics {
        invocation_id: String,
        metrics: String, // JSON-encoded metrics
    },

    /// Execution completed successfully
    ExecutionSuccess {
        invocation_id: String,
        result: String, // JSON-encoded result
    },

    /// Execution failed
    ExecutionFailure {
        invocation_id: String,
        error: String,
    },

    /// Heartbeat ping
    Heartbeat,

    /// Heartbeat pong
    HeartbeatAck,

    /// Server disconnect
    Disconnect { reason: String },

    /// Error message
    Error { message: String },
}

/// Create transport based on configuration
pub async fn create_transport(config: &ClientConfig) -> Result<Box<dyn Transport>> {
    match config.transport {
        TransportType::Grpc => {
            let transport = grpc::GrpcTransport::new(config.clone());
            Ok(Box::new(transport))
        }
        TransportType::WebSocket => {
            let transport = websocket::WebSocketTransport::new(config.clone());
            Ok(Box::new(transport))
        }
    }
}
