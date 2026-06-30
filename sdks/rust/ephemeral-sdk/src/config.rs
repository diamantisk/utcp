use crate::error::{Error, Result};
use std::time::Duration;

/// Client configuration
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Ephemeral Gateway endpoint (e.g., "gateway.example.com:50053")
    pub endpoint: String,

    /// Session ID (for session-scoped tools)
    pub session_id: Option<String>,

    /// Tenant ID (for tenant-scoped tools)
    pub tenant_id: Option<String>,

    /// JWT authentication token
    pub jwt_token: Option<String>,

    /// API key authentication
    pub api_key: Option<String>,

    /// Use TLS (default: true)
    pub use_tls: bool,

    /// Transport type
    pub transport: TransportType,

    /// Heartbeat interval (default: 30s)
    pub heartbeat_interval: Duration,

    /// Connection timeout (default: 10s)
    pub connect_timeout: Duration,

    /// Reconnection settings
    pub reconnect: ReconnectConfig,

    /// Tool prefix (default: "local")
    pub tool_prefix: String,

    /// Maximum concurrent tool executions (default: 10)
    pub max_concurrent_executions: usize,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            endpoint: "127.0.0.1:50053".to_string(),
            session_id: None,
            tenant_id: None,
            jwt_token: None,
            api_key: None,
            use_tls: false,
            transport: TransportType::Grpc,
            heartbeat_interval: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            reconnect: ReconnectConfig::default(),
            tool_prefix: "local".to_string(),
            max_concurrent_executions: 10,
        }
    }
}

/// Transport type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportType {
    /// gRPC transport (preferred)
    Grpc,
    /// WebSocket transport (fallback)
    WebSocket,
}

/// Reconnection configuration
#[derive(Debug, Clone)]
pub struct ReconnectConfig {
    /// Enable automatic reconnection (default: true)
    pub enabled: bool,

    /// Initial backoff delay (default: 2s)
    pub initial_backoff: Duration,

    /// Maximum backoff delay (default: 32s)
    pub max_backoff: Duration,

    /// Backoff multiplier (default: 2.0)
    pub backoff_multiplier: f64,

    /// Maximum reconnection attempts (default: unlimited)
    pub max_attempts: Option<usize>,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            initial_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(32),
            backoff_multiplier: 2.0,
            max_attempts: None,
        }
    }
}

/// Client configuration builder
pub struct ClientConfigBuilder {
    config: ClientConfig,
}

impl ClientConfigBuilder {
    /// Create a new builder
    pub fn new() -> Self {
        Self {
            config: ClientConfig::default(),
        }
    }

    /// Set endpoint
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.config.endpoint = endpoint.into();
        self
    }

    /// Set session ID
    pub fn session_id(mut self, session_id: impl Into<String>) -> Self {
        self.config.session_id = Some(session_id.into());
        self
    }

    /// Set tenant ID
    pub fn tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.config.tenant_id = Some(tenant_id.into());
        self
    }

    /// Set JWT token
    pub fn jwt_token(mut self, token: impl Into<String>) -> Self {
        self.config.jwt_token = Some(token.into());
        self
    }

    /// Set API key
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.config.api_key = Some(key.into());
        self
    }

    /// Enable/disable TLS
    pub fn use_tls(mut self, use_tls: bool) -> Self {
        self.config.use_tls = use_tls;
        self
    }

    /// Set transport type
    pub fn transport(mut self, transport: TransportType) -> Self {
        self.config.transport = transport;
        self
    }

    /// Set heartbeat interval
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.config.heartbeat_interval = interval;
        self
    }

    /// Set connection timeout
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.config.connect_timeout = timeout;
        self
    }

    /// Set reconnection config
    pub fn reconnect(mut self, reconnect: ReconnectConfig) -> Self {
        self.config.reconnect = reconnect;
        self
    }

    /// Set tool prefix
    pub fn tool_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.config.tool_prefix = prefix.into();
        self
    }

    /// Set max concurrent executions
    pub fn max_concurrent_executions(mut self, max: usize) -> Self {
        self.config.max_concurrent_executions = max;
        self
    }

    /// Build the configuration
    pub fn build(self) -> Result<ClientConfig> {
        // Validate configuration
        if self.config.endpoint.is_empty() {
            return Err(Error::Config("Endpoint cannot be empty".to_string()));
        }

        // Require at least one authentication method
        if self.config.jwt_token.is_none() && self.config.api_key.is_none() {
            return Err(Error::Config(
                "At least one authentication method (JWT token or API key) is required".to_string(),
            ));
        }

        // Require at least one scope identifier
        if self.config.session_id.is_none() && self.config.tenant_id.is_none() {
            return Err(Error::Config(
                "At least one scope identifier (session_id or tenant_id) is required".to_string(),
            ));
        }

        Ok(self.config)
    }
}

impl Default for ClientConfigBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = ClientConfig::default();
        assert_eq!(config.endpoint, "127.0.0.1:50053");
        assert!(config.reconnect.enabled);
        assert_eq!(config.tool_prefix, "local");
    }

    #[test]
    fn test_builder() {
        let config = ClientConfigBuilder::new()
            .endpoint("gateway.example.com:50053")
            .session_id("test_session")
            .jwt_token("test_token")
            .use_tls(true)
            .build()
            .unwrap();

        assert_eq!(config.endpoint, "gateway.example.com:50053");
        assert_eq!(config.session_id, Some("test_session".to_string()));
        assert_eq!(config.jwt_token, Some("test_token".to_string()));
        assert!(config.use_tls);
    }

    #[test]
    fn test_builder_validation_empty_endpoint() {
        let result = ClientConfigBuilder::new()
            .endpoint("")
            .session_id("test")
            .jwt_token("token")
            .build();

        assert!(result.is_err());
    }

    #[test]
    fn test_builder_validation_no_auth() {
        let result = ClientConfigBuilder::new()
            .endpoint("gateway.example.com:50053")
            .session_id("test")
            .build();

        assert!(result.is_err());
    }

    #[test]
    fn test_builder_validation_no_scope() {
        let result = ClientConfigBuilder::new()
            .endpoint("gateway.example.com:50053")
            .jwt_token("token")
            .build();

        assert!(result.is_err());
    }
}
