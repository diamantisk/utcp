use std::env;

/// Storage Metadata Service configuration
#[derive(Debug, Clone)]
pub struct Config {
    // Server
    pub listen_addr: String,
    pub public_url: String,

    // Database
    pub postgres_url: String,
    pub redis_url: String,

    // UTCP Gateway
    pub utcp_gateway_url: String,

    // Storage defaults
    pub default_upload_ttl_secs: i64,
    pub max_upload_size_bytes: i64,

    // Rate limiting
    pub rate_limit_requests_per_minute: u32,
    pub rate_limit_burst: u32,

    // Security
    pub require_https: bool,
    pub allowed_origins: Vec<String>,

    // Cleanup
    pub cleanup_sweep_interval_secs: u64,
    pub expired_session_cleanup_days: i64,
}

impl Config {
    /// Load configuration from environment variables
    pub fn from_env() -> Result<Self, String> {
        Ok(Self {
            // Server
            listen_addr: env::var("METADATA_LISTEN_ADDR")
                .unwrap_or_else(|_| "0.0.0.0:9100".to_string()),
            public_url: env::var("METADATA_PUBLIC_URL")
                .unwrap_or_else(|_| "http://localhost:9100".to_string()),

            // Database
            postgres_url: env::var("METADATA_POSTGRES_URL")
                .map_err(|_| "METADATA_POSTGRES_URL not set".to_string())?,
            redis_url: env::var("METADATA_REDIS_URL")
                .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string()),

            // UTCP Gateway
            utcp_gateway_url: env::var("METADATA_UTCP_GATEWAY")
                .unwrap_or_else(|_| "http://127.0.0.1:50051".to_string()),

            // Storage defaults
            default_upload_ttl_secs: env::var("METADATA_DEFAULT_UPLOAD_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3600), // 1 hour
            max_upload_size_bytes: env::var("METADATA_MAX_UPLOAD_SIZE_BYTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5_368_709_120), // 5 GB

            // Rate limiting
            rate_limit_requests_per_minute: env::var("METADATA_RATE_LIMIT_RPM")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(100),
            rate_limit_burst: env::var("METADATA_RATE_LIMIT_BURST")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(20),

            // Security
            require_https: env::var("METADATA_REQUIRE_HTTPS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(false),
            allowed_origins: env::var("METADATA_ALLOWED_ORIGINS")
                .unwrap_or_else(|_| "*".to_string())
                .split(',')
                .map(|s| s.trim().to_string())
                .collect(),

            // Cleanup
            cleanup_sweep_interval_secs: env::var("METADATA_CLEANUP_SWEEP_INTERVAL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3600), // 1 hour
            expired_session_cleanup_days: env::var("METADATA_EXPIRED_SESSION_CLEANUP_DAYS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(7), // 7 days
        })
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<(), String> {
        if self.default_upload_ttl_secs < 60 || self.default_upload_ttl_secs > 86400 {
            return Err("Default upload TTL should be between 1 minute and 24 hours".to_string());
        }

        if self.max_upload_size_bytes < 1_048_576 {
            return Err("Max upload size must be at least 1 MB".to_string());
        }

        if self.require_https && !self.public_url.starts_with("https://") {
            return Err("PUBLIC_URL must use HTTPS when REQUIRE_HTTPS is enabled".to_string());
        }

        Ok(())
    }
}
