use std::env;

/// Authentication server configuration
#[derive(Debug, Clone)]
pub struct Config {
    // Server
    pub listen_addr: String,
    pub public_url: String,

    // JWT
    pub jwt_secret: String,
    pub jwt_issuer: String,
    pub access_token_ttl_secs: i64,  // 15 minutes default
    pub refresh_token_ttl_secs: i64, // 7 days default

    // Database
    pub postgres_url: String,
    pub redis_url: String,

    // Rate limiting
    pub rate_limit_requests_per_minute: u32,
    pub rate_limit_burst: u32,

    // Security
    pub require_https: bool,
    pub allowed_origins: Vec<String>,

    // Session
    pub session_max_idle_secs: i64, // Max idle time before session expires
    pub max_sessions_per_user: usize,
}

impl Config {
    /// Load configuration from environment variables
    pub fn from_env() -> Result<Self, String> {
        Ok(Self {
            // Server
            listen_addr: env::var("AUTH_LISTEN_ADDR")
                .unwrap_or_else(|_| "0.0.0.0:8090".to_string()),
            public_url: env::var("AUTH_PUBLIC_URL")
                .unwrap_or_else(|_| "http://localhost:8090".to_string()),

            // JWT
            jwt_secret: env::var("AUTH_JWT_SECRET")
                .map_err(|_| "AUTH_JWT_SECRET not set".to_string())?,
            jwt_issuer: env::var("AUTH_JWT_ISSUER")
                .unwrap_or_else(|_| "utcp-auth".to_string()),
            access_token_ttl_secs: env::var("AUTH_ACCESS_TOKEN_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(900), // 15 minutes
            refresh_token_ttl_secs: env::var("AUTH_REFRESH_TOKEN_TTL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(604800), // 7 days

            // Database
            postgres_url: env::var("AUTH_POSTGRES_URL")
                .map_err(|_| "AUTH_POSTGRES_URL not set".to_string())?,
            redis_url: env::var("AUTH_REDIS_URL")
                .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string()),

            // Rate limiting
            rate_limit_requests_per_minute: env::var("AUTH_RATE_LIMIT_RPM")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(60),
            rate_limit_burst: env::var("AUTH_RATE_LIMIT_BURST")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(10),

            // Security
            require_https: env::var("AUTH_REQUIRE_HTTPS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(false),
            allowed_origins: env::var("AUTH_ALLOWED_ORIGINS")
                .unwrap_or_else(|_| "*".to_string())
                .split(',')
                .map(|s| s.trim().to_string())
                .collect(),

            // Session
            session_max_idle_secs: env::var("AUTH_SESSION_MAX_IDLE_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3600), // 1 hour
            max_sessions_per_user: env::var("AUTH_MAX_SESSIONS_PER_USER")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(5),
        })
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<(), String> {
        if self.jwt_secret.len() < 32 {
            return Err("JWT secret must be at least 32 characters".to_string());
        }

        if self.access_token_ttl_secs < 60 || self.access_token_ttl_secs > 3600 {
            return Err("Access token TTL should be between 1-60 minutes".to_string());
        }

        if self.refresh_token_ttl_secs < 3600 || self.refresh_token_ttl_secs > 2592000 {
            return Err("Refresh token TTL should be between 1 hour and 30 days".to_string());
        }

        if self.require_https && !self.public_url.starts_with("https://") {
            return Err("PUBLIC_URL must use HTTPS when REQUIRE_HTTPS is enabled".to_string());
        }

        Ok(())
    }
}
