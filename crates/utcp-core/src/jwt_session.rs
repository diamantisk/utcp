//! JWT session ID support for resumable invocations
//!
//! Session IDs embed routing information (storage_backend_id) to enable
//! global routing without sticky sessions. Resume tokens have the format:
//! `{base64(jwt_session)}.{resume_id}`

use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;
use uuid::Uuid;

/// JWT session claims for resumable invocations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionClaims {
    /// Subject: unique session ID (UUID v7)
    pub sub: String,
    /// Issuer: gateway node ID
    pub iss: String,
    /// Issued at: Unix timestamp (seconds)
    pub iat: u64,
    /// Expiration: Unix timestamp (seconds)
    pub exp: u64,
    /// Storage backend ID for routing resume requests
    pub storage_backend_id: String,
    /// Optional workflow ID for multi-tool orchestration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    /// Optional tenant for multi-tenancy
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
}

/// JWT session configuration
#[derive(Debug, Clone)]
pub struct JwtSessionConfig {
    /// Enable JWT session IDs (default: false for backward compatibility)
    pub enabled: bool,
    /// Shared secret for signing JWTs (UTCP_JWT_SECRET)
    pub secret: String,
    /// Session expiration in seconds (default: 86400 = 24 hours)
    pub expiration_secs: u64,
    /// Gateway node ID (issuer)
    pub node_id: String,
    /// Storage backend ID (for routing)
    pub storage_backend_id: String,
}

impl Default for JwtSessionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            secret: "CHANGE_ME_IN_PRODUCTION".to_string(),
            expiration_secs: 86400, // 24 hours
            node_id: "gateway-default".to_string(),
            storage_backend_id: "default-backend".to_string(),
        }
    }
}

impl JwtSessionConfig {
    /// Load from environment variables
    pub fn from_env(node_id: String, backend_id: String) -> Self {
        let enabled = std::env::var("UTCP_JWT_ENABLED")
            .ok()
            .and_then(|s| s.parse::<bool>().ok())
            .unwrap_or(false);

        let secret = std::env::var("UTCP_JWT_SECRET")
            .unwrap_or_else(|_| "CHANGE_ME_IN_PRODUCTION".to_string());

        if enabled && secret == "CHANGE_ME_IN_PRODUCTION" {
            warn!("UTCP_JWT_ENABLED=true but UTCP_JWT_SECRET not set. Using insecure default!");
        }

        let expiration_secs = std::env::var("UTCP_JWT_EXPIRATION_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(86400);

        Self {
            enabled,
            secret,
            expiration_secs,
            node_id,
            storage_backend_id: backend_id,
        }
    }
}

/// Create a new JWT session ID
///
/// Returns a base64-encoded JWT containing routing information.
pub fn create_session_jwt(
    config: &JwtSessionConfig,
    workflow_id: Option<String>,
    tenant: Option<String>,
) -> Result<String, String> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let claims = SessionClaims {
        sub: Uuid::now_v7().to_string(),
        iss: config.node_id.clone(),
        iat: now,
        exp: now + config.expiration_secs,
        storage_backend_id: config.storage_backend_id.clone(),
        workflow_id,
        tenant,
    };

    encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(config.secret.as_bytes()),
    )
    .map_err(|e| format!("Failed to encode JWT: {e}"))
}

/// Decode and validate a JWT session ID
///
/// Returns the embedded claims, including storage_backend_id for routing.
pub fn decode_session_jwt(token: &str, secret: &str) -> Result<SessionClaims, String> {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.validate_exp = true;

    decode::<SessionClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .map(|data| data.claims)
    .map_err(|e| format!("Failed to decode JWT: {e}"))
}

/// Create a resume token: `{base64(jwt_session)}.{resume_id}`
///
/// The resume_id is typically a UUID uniquely identifying the deferred invocation.
pub fn create_resume_token(jwt_session: &str, resume_id: &str) -> String {
    format!("{jwt_session}.{resume_id}")
}

/// Parse a resume token into (jwt_session, resume_id)
pub fn parse_resume_token(resume_token: &str) -> Result<(String, String), String> {
    let parts: Vec<&str> = resume_token.splitn(2, '.').collect();

    // JWT has 3 parts (header.payload.signature), so total should be 4 parts
    // when split by '.': jwt_header, jwt_payload, jwt_signature, resume_id
    if parts.len() < 2 {
        return Err("Invalid resume token format: missing resume_id".to_string());
    }

    // Rejoin all but the last part as the JWT (handles JWT's own dots)
    let last_dot_idx = resume_token.rfind('.').unwrap();
    let jwt_session = &resume_token[..last_dot_idx];
    let resume_id = &resume_token[last_dot_idx + 1..];

    if jwt_session.is_empty() || resume_id.is_empty() {
        return Err("Invalid resume token format: empty components".to_string());
    }

    Ok((jwt_session.to_string(), resume_id.to_string()))
}

/// Extract storage_backend_id from a resume token without full validation
///
/// This is useful for quick routing decisions. For security-critical operations,
/// always use `decode_session_jwt` with full validation.
pub fn extract_backend_id_from_token(resume_token: &str) -> Result<String, String> {
    let (jwt_session, _) = parse_resume_token(resume_token)?;

    // Decode without validation (just to extract backend_id for routing)
    let mut validation = Validation::new(Algorithm::HS256);
    validation.validate_exp = false;
    validation.insecure_disable_signature_validation();

    decode::<SessionClaims>(
        &jwt_session,
        &DecodingKey::from_secret(b"dummy"), // Not used when validation is disabled
        &validation,
    )
    .map(|data| data.claims.storage_backend_id)
    .map_err(|e| format!("Failed to extract backend_id: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};

    #[test]
    fn test_create_and_decode_jwt() {
        let config = JwtSessionConfig {
            enabled: true,
            secret: "test-secret-key".to_string(),
            expiration_secs: 3600,
            node_id: "gateway-1".to_string(),
            storage_backend_id: "backend-redis-1".to_string(),
        };

        let jwt = create_session_jwt(&config, Some("workflow-123".to_string()), None).unwrap();
        let claims = decode_session_jwt(&jwt, &config.secret).unwrap();

        assert_eq!(claims.iss, "gateway-1");
        assert_eq!(claims.storage_backend_id, "backend-redis-1");
        assert_eq!(claims.workflow_id, Some("workflow-123".to_string()));
        assert!(claims.exp > claims.iat);
    }

    #[test]
    fn test_resume_token_format() {
        let config = JwtSessionConfig::default();
        let jwt = create_session_jwt(&config, None, None).unwrap();
        let resume_id = Uuid::now_v7().to_string();

        let resume_token = create_resume_token(&jwt, &resume_id);
        let (parsed_jwt, parsed_id) = parse_resume_token(&resume_token).unwrap();

        assert_eq!(parsed_jwt, jwt);
        assert_eq!(parsed_id, resume_id);
    }

    #[test]
    fn test_extract_backend_id() {
        let config = JwtSessionConfig {
            enabled: true,
            secret: "test-secret".to_string(),
            expiration_secs: 3600,
            node_id: "node-1".to_string(),
            storage_backend_id: "redis-cluster-1".to_string(),
        };

        let jwt = create_session_jwt(&config, None, None).unwrap();
        let resume_token = create_resume_token(&jwt, "resume-123");

        let backend_id = extract_backend_id_from_token(&resume_token).unwrap();
        assert_eq!(backend_id, "redis-cluster-1");
    }

    #[test]
    fn test_jwt_expiration() {
        // Create JWT that expired in the past (100 seconds ago, well past any leeway)
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let claims = SessionClaims {
            sub: Uuid::now_v7().to_string(),
            iss: "test-node".to_string(),
            iat: now.saturating_sub(200),
            exp: now.saturating_sub(100), // Expired 100 seconds ago
            storage_backend_id: "backend-1".to_string(),
            workflow_id: None,
            tenant: None,
        };

        let jwt = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(b"test-secret"),
        )
        .unwrap();

        // Should fail due to expiration
        let result = decode_session_jwt(&jwt, "test-secret");
        if let Err(err) = &result {
            assert!(
                err.contains("Expired") || err.contains("expired"),
                "Expected expiration error, got: {err}"
            );
        } else {
            panic!("Expected JWT decode to fail with expiration error, but it succeeded");
        }
    }

    #[test]
    fn test_invalid_resume_token() {
        assert!(parse_resume_token("invalid").is_err());
        assert!(parse_resume_token("").is_err());
        assert!(parse_resume_token(".").is_err());
    }
}
