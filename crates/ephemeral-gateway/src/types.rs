/// Common types and re-exports
pub use crate::client_registry::{
    CancellationMessage, ClientEvent, ErrorMessage, InvocationRequestMessage, InvocationResponse,
    RegisteredTool, ScopeType, ServerMessage, WelcomeMessage,
};

/// Configuration for ephemeral gateway
#[derive(Debug, Clone)]
pub struct Config {
    /// gRPC listen address
    pub grpc_addr: String,

    /// WebSocket listen address
    pub websocket_addr: String,

    /// Main UTCP gateway address
    pub utcp_addr: String,

    /// JWT secret for verification
    pub jwt_secret: Option<String>,

    /// JWT issuer (expected in token)
    pub jwt_issuer: String,

    /// API keys file path
    pub api_keys_file: Option<String>,

    /// Heartbeat interval (seconds)
    pub heartbeat_interval_secs: u32,

    /// Heartbeat timeout (seconds)
    pub heartbeat_timeout_secs: u64,

    /// Registry sweep interval (seconds)
    pub registry_sweep_interval_secs: u64,

    /// Max tools per client
    pub max_tools_per_client: u32,

    /// Rate limit per client (requests/min)
    pub rate_limit_per_client: u32,

    /// Rate limit per tenant (requests/min)
    pub rate_limit_per_tenant: u32,

    /// Max invocation timeout (seconds)
    pub max_invocation_timeout_secs: u32,

    /// Protocol version
    pub protocol_version: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            grpc_addr: std::env::var("EPHEMERAL_GATEWAY_ADDR")
                .unwrap_or_else(|_| "0.0.0.0:50053".to_string()),
            websocket_addr: std::env::var("EPHEMERAL_WEBSOCKET_ADDR")
                .unwrap_or_else(|_| "0.0.0.0:8081".to_string()),
            utcp_addr: std::env::var("EPHEMERAL_UTCP_ADDR")
                .unwrap_or_else(|_| "http://127.0.0.1:50051".to_string()),
            jwt_secret: std::env::var("EPHEMERAL_JWT_SECRET").ok(),
            jwt_issuer: std::env::var("EPHEMERAL_JWT_ISSUER")
                .unwrap_or_else(|_| "utcp-auth".to_string()),
            api_keys_file: std::env::var("EPHEMERAL_API_KEYS_FILE").ok(),
            heartbeat_interval_secs: std::env::var("EPHEMERAL_HEARTBEAT_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(30),
            heartbeat_timeout_secs: std::env::var("EPHEMERAL_HEARTBEAT_TIMEOUT_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(90),
            registry_sweep_interval_secs: std::env::var("EPHEMERAL_REGISTRY_SWEEP_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(60),
            max_tools_per_client: std::env::var("EPHEMERAL_MAX_TOOLS_PER_CLIENT")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(50),
            rate_limit_per_client: std::env::var("EPHEMERAL_RATE_LIMIT_PER_CLIENT")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(100),
            rate_limit_per_tenant: std::env::var("EPHEMERAL_RATE_LIMIT_PER_TENANT")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(1000),
            max_invocation_timeout_secs: std::env::var("EPHEMERAL_MAX_INVOCATION_TIMEOUT_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(300),
            protocol_version: "1.0".to_string(),
        }
    }
}

/// Authentication result
#[derive(Debug, Clone)]
pub struct AuthResult {
    /// Session ID (if session-scoped)
    pub session_id: Option<String>,

    /// Tenant ID (if tenant-scoped)
    pub tenant_id: Option<String>,

    /// User ID (from JWT sub claim or API key)
    pub user_id: String,
}

/// API key entry
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct ApiKeyEntry {
    pub key: String,
    pub tenant_id: String,
    pub description: Option<String>,
    pub created_at: String,
    pub expires_at: Option<String>,
}

/// JWT claims
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct JwtClaims {
    pub sub: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub scope: String,
    pub exp: i64,
    pub iat: i64,
    pub iss: String,
}
