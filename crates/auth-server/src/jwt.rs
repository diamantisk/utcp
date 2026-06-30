use crate::config::Config;
use crate::models::{Claims, TokenType};
use anyhow::{anyhow, Result};
use chrono::Utc;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use uuid::Uuid;

/// JWT token manager
#[derive(Clone)]
pub struct JwtManager {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    issuer: String,
    access_token_ttl: i64,
    refresh_token_ttl: i64,
}

impl JwtManager {
    /// Create a new JWT manager
    pub fn new(config: &Config) -> Self {
        let secret = config.jwt_secret.as_bytes();

        Self {
            encoding_key: EncodingKey::from_secret(secret),
            decoding_key: DecodingKey::from_secret(secret),
            issuer: config.jwt_issuer.clone(),
            access_token_ttl: config.access_token_ttl_secs,
            refresh_token_ttl: config.refresh_token_ttl_secs,
        }
    }

    /// Generate an access token
    pub fn generate_access_token(
        &self,
        user_id: &str,
        session_id: &str,
        tenant_id: &str,
        permissions: Vec<String>,
    ) -> Result<String> {
        let now = Utc::now().timestamp();
        let exp = now + self.access_token_ttl;

        let claims = Claims {
            sub: user_id.to_string(),
            session_id: session_id.to_string(),
            tenant_id: tenant_id.to_string(),
            permissions,
            exp,
            iat: now,
            iss: self.issuer.clone(),
            token_type: TokenType::Access,
        };

        encode(&Header::default(), &claims, &self.encoding_key)
            .map_err(|e| anyhow!("Failed to encode access token: {}", e))
    }

    /// Generate a refresh token
    pub fn generate_refresh_token(
        &self,
        user_id: &str,
        session_id: &str,
        tenant_id: &str,
    ) -> Result<String> {
        let now = Utc::now().timestamp();
        let exp = now + self.refresh_token_ttl;

        let claims = Claims {
            sub: user_id.to_string(),
            session_id: session_id.to_string(),
            tenant_id: tenant_id.to_string(),
            permissions: vec![], // Refresh tokens don't carry permissions
            exp,
            iat: now,
            iss: self.issuer.clone(),
            token_type: TokenType::Refresh,
        };

        encode(&Header::default(), &claims, &self.encoding_key)
            .map_err(|e| anyhow!("Failed to encode refresh token: {}", e))
    }

    /// Validate and decode a token
    pub fn validate_token(&self, token: &str) -> Result<Claims> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[&self.issuer]);

        let token_data = decode::<Claims>(token, &self.decoding_key, &validation)
            .map_err(|e| anyhow!("Failed to decode token: {}", e))?;

        Ok(token_data.claims)
    }

    /// Validate an access token specifically
    pub fn validate_access_token(&self, token: &str) -> Result<Claims> {
        let claims = self.validate_token(token)?;

        if claims.token_type != TokenType::Access {
            return Err(anyhow!("Token is not an access token"));
        }

        Ok(claims)
    }

    /// Validate a refresh token specifically
    pub fn validate_refresh_token(&self, token: &str) -> Result<Claims> {
        let claims = self.validate_token(token)?;

        if claims.token_type != TokenType::Refresh {
            return Err(anyhow!("Token is not a refresh token"));
        }

        Ok(claims)
    }

    /// Generate a new session ID
    pub fn generate_session_id() -> String {
        format!("session_{}", Uuid::new_v4())
    }

    /// Check if a token is expired
    pub fn is_expired(claims: &Claims) -> bool {
        let now = Utc::now().timestamp();
        claims.exp < now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> Config {
        Config {
            listen_addr: "0.0.0.0:8090".to_string(),
            public_url: "http://localhost:8090".to_string(),
            jwt_secret: "test_secret_at_least_32_characters_long".to_string(),
            jwt_issuer: "test-issuer".to_string(),
            access_token_ttl_secs: 900,
            refresh_token_ttl_secs: 604800,
            postgres_url: "".to_string(),
            redis_url: "".to_string(),
            rate_limit_requests_per_minute: 60,
            rate_limit_burst: 10,
            require_https: false,
            allowed_origins: vec!["*".to_string()],
            session_max_idle_secs: 3600,
            max_sessions_per_user: 5,
        }
    }

    #[test]
    fn test_generate_and_validate_access_token() {
        let config = test_config();
        let jwt_manager = JwtManager::new(&config);

        let token = jwt_manager
            .generate_access_token(
                "user_123",
                "session_abc",
                "tenant_xyz",
                vec!["read".to_string(), "write".to_string()],
            )
            .unwrap();

        let claims = jwt_manager.validate_access_token(&token).unwrap();

        assert_eq!(claims.sub, "user_123");
        assert_eq!(claims.session_id, "session_abc");
        assert_eq!(claims.tenant_id, "tenant_xyz");
        assert_eq!(claims.permissions, vec!["read", "write"]);
        assert_eq!(claims.token_type, TokenType::Access);
    }

    #[test]
    fn test_generate_and_validate_refresh_token() {
        let config = test_config();
        let jwt_manager = JwtManager::new(&config);

        let token = jwt_manager
            .generate_refresh_token("user_123", "session_abc", "tenant_xyz")
            .unwrap();

        let claims = jwt_manager.validate_refresh_token(&token).unwrap();

        assert_eq!(claims.sub, "user_123");
        assert_eq!(claims.session_id, "session_abc");
        assert_eq!(claims.tenant_id, "tenant_xyz");
        assert_eq!(claims.token_type, TokenType::Refresh);
    }

    #[test]
    fn test_validate_wrong_token_type() {
        let config = test_config();
        let jwt_manager = JwtManager::new(&config);

        let refresh_token = jwt_manager
            .generate_refresh_token("user_123", "session_abc", "tenant_xyz")
            .unwrap();

        // Try to validate refresh token as access token
        let result = jwt_manager.validate_access_token(&refresh_token);
        assert!(result.is_err());
    }
}
