use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

use crate::types::{ApiKeyEntry, AuthResult, JwtClaims};

/// AuthValidator validates JWT tokens and API keys
pub struct AuthValidator {
    /// JWT secret for verification
    jwt_secret: Option<String>,

    /// Expected JWT issuer
    jwt_issuer: String,

    /// API keys store (key → ApiKeyEntry)
    api_keys: Arc<RwLock<HashMap<String, ApiKeyEntry>>>,
}

impl AuthValidator {
    /// Create a new AuthValidator
    pub fn new(jwt_secret: Option<String>, jwt_issuer: String) -> Self {
        Self {
            jwt_secret,
            jwt_issuer,
            api_keys: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Load API keys from JSON file
    pub fn load_api_keys(&self, file_path: &str) -> Result<(), String> {
        let content = std::fs::read_to_string(file_path)
            .map_err(|e| format!("Failed to read API keys file: {}", e))?;

        let keys: Vec<ApiKeyEntry> = serde_json::from_str(&content)
            .map_err(|e| format!("Failed to parse API keys file: {}", e))?;

        let mut store = self.api_keys.write();
        store.clear();
        for key_entry in keys {
            store.insert(key_entry.key.clone(), key_entry);
        }

        tracing::info!("Loaded {} API keys", store.len());
        Ok(())
    }

    /// Validate authentication token (JWT or API key)
    pub fn validate(&self, token: &str) -> Result<AuthResult, String> {
        // Try JWT first
        if let Ok(result) = self.validate_jwt(token) {
            return Ok(result);
        }

        // Try API key
        self.validate_api_key(token)
    }

    /// Validate JWT token
    fn validate_jwt(&self, token: &str) -> Result<AuthResult, String> {
        let jwt_secret = self
            .jwt_secret
            .as_ref()
            .ok_or("JWT authentication not configured")?;

        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[&self.jwt_issuer]);
        validation.validate_exp = true;

        let decoding_key = DecodingKey::from_secret(jwt_secret.as_bytes());

        let token_data = decode::<JwtClaims>(token, &decoding_key, &validation)
            .map_err(|e| format!("JWT validation failed: {}", e))?;

        let claims = token_data.claims;

        // Validate scope
        if claims.scope != "ephemeral_tools" {
            return Err(format!("Invalid scope: {}", claims.scope));
        }

        Ok(AuthResult {
            session_id: claims.session_id,
            tenant_id: claims.tenant_id,
            user_id: claims.sub,
        })
    }

    /// Validate API key
    fn validate_api_key(&self, key: &str) -> Result<AuthResult, String> {
        let store = self.api_keys.read();

        let entry = store.get(key).ok_or("Invalid API key")?;

        // Check expiration
        if let Some(expires_at) = &entry.expires_at {
            let expires = chrono::DateTime::parse_from_rfc3339(expires_at)
                .map_err(|e| format!("Invalid expires_at format: {}", e))?;

            if chrono::Utc::now() > expires {
                return Err("API key expired".to_string());
            }
        }

        Ok(AuthResult {
            session_id: None,
            tenant_id: Some(entry.tenant_id.clone()),
            user_id: format!("apikey_{}", entry.tenant_id),
        })
    }

    /// Add or update an API key programmatically
    pub fn add_api_key(&self, entry: ApiKeyEntry) {
        let mut store = self.api_keys.write();
        store.insert(entry.key.clone(), entry);
    }

    /// Remove an API key
    pub fn remove_api_key(&self, key: &str) -> bool {
        let mut store = self.api_keys.write();
        store.remove(key).is_some()
    }

    /// Get API key count
    pub fn api_key_count(&self) -> usize {
        self.api_keys.read().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};

    #[test]
    fn test_jwt_validation() {
        let secret = "test_secret";
        let issuer = "test_issuer";
        let validator = AuthValidator::new(Some(secret.to_string()), issuer.to_string());

        // Create a valid JWT
        let claims = JwtClaims {
            sub: "user_123".to_string(),
            tenant_id: Some("tenant_abc".to_string()),
            session_id: Some("session_xyz".to_string()),
            scope: "ephemeral_tools".to_string(),
            exp: (chrono::Utc::now() + chrono::Duration::hours(1)).timestamp(),
            iat: chrono::Utc::now().timestamp(),
            iss: issuer.to_string(),
        };

        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();

        // Validate
        let result = validator.validate(&token).unwrap();
        assert_eq!(result.user_id, "user_123");
        assert_eq!(result.tenant_id, Some("tenant_abc".to_string()));
        assert_eq!(result.session_id, Some("session_xyz".to_string()));
    }

    #[test]
    fn test_api_key_validation() {
        let validator = AuthValidator::new(None, "test_issuer".to_string());

        // Add API key
        let entry = ApiKeyEntry {
            key: "test_key_123".to_string(),
            tenant_id: "tenant_xyz".to_string(),
            description: Some("Test key".to_string()),
            created_at: chrono::Utc::now().to_rfc3339(),
            expires_at: None,
        };
        validator.add_api_key(entry);

        // Validate
        let result = validator.validate("test_key_123").unwrap();
        assert_eq!(result.tenant_id, Some("tenant_xyz".to_string()));
        assert_eq!(result.user_id, "apikey_tenant_xyz");
    }

    #[test]
    fn test_expired_api_key() {
        let validator = AuthValidator::new(None, "test_issuer".to_string());

        // Add expired API key
        let entry = ApiKeyEntry {
            key: "expired_key".to_string(),
            tenant_id: "tenant_xyz".to_string(),
            description: Some("Expired key".to_string()),
            created_at: chrono::Utc::now().to_rfc3339(),
            expires_at: Some((chrono::Utc::now() - chrono::Duration::hours(1)).to_rfc3339()),
        };
        validator.add_api_key(entry);

        // Should fail
        let result = validator.validate("expired_key");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("expired"));
    }
}
