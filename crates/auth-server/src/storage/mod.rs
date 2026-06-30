pub mod postgres;
pub mod redis;

use crate::models::{AuditLog, Session, User};
use anyhow::Result;
use async_trait::async_trait;

/// Storage backend trait for session and user data
#[async_trait]
pub trait StorageBackend: Send + Sync {
    // User operations
    async fn get_user(&self, username: &str, tenant_id: &str) -> Result<Option<User>>;
    async fn create_user(&self, user: &User) -> Result<()>;
    async fn update_user(&self, user: &User) -> Result<()>;

    // Session operations
    async fn create_session(&self, session: &Session) -> Result<()>;
    async fn get_session(&self, session_id: &str) -> Result<Option<Session>>;
    async fn update_session(&self, session: &Session) -> Result<()>;
    async fn revoke_session(&self, session_id: &str) -> Result<()>;
    async fn revoke_all_user_sessions(&self, user_id: &str) -> Result<()>;
    async fn get_user_sessions(&self, user_id: &str) -> Result<Vec<Session>>;
    async fn cleanup_expired_sessions(&self) -> Result<usize>;

    // Audit log
    async fn log_audit(&self, log: &AuditLog) -> Result<()>;
}

/// Cache backend trait for fast token validation
#[async_trait]
pub trait CacheBackend: Send + Sync {
    /// Cache a session for fast lookup
    async fn cache_session(&self, session_id: &str, session: &Session, ttl_secs: i64) -> Result<()>;

    /// Get cached session
    async fn get_cached_session(&self, session_id: &str) -> Result<Option<Session>>;

    /// Invalidate cached session
    async fn invalidate_session(&self, session_id: &str) -> Result<()>;

    /// Check if refresh token is revoked (blacklist)
    async fn is_token_revoked(&self, token_hash: &str) -> Result<bool>;

    /// Revoke a refresh token (add to blacklist)
    async fn revoke_token(&self, token_hash: &str, ttl_secs: i64) -> Result<()>;
}
