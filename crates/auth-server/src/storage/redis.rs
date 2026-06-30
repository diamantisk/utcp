use crate::models::Session;
use crate::storage::CacheBackend;
use anyhow::{Context, Result};
use async_trait::async_trait;
use redis::AsyncCommands;

/// Redis cache backend
#[derive(Clone)]
pub struct RedisCache {
    client: redis::Client,
}

impl RedisCache {
    /// Create a new Redis cache backend
    pub async fn new(redis_url: &str) -> Result<Self> {
        let client = redis::Client::open(redis_url)
            .context("Failed to create Redis client")?;

        // Test connection
        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .context("Failed to connect to Redis")?;

        redis::cmd("PING")
            .query_async::<_, String>(&mut conn)
            .await
            .context("Failed to ping Redis")?;

        Ok(Self { client })
    }

    /// Get a Redis connection
    async fn get_connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        self.client
            .get_multiplexed_async_connection()
            .await
            .context("Failed to get Redis connection")
    }

    /// Build session cache key
    fn session_key(session_id: &str) -> String {
        format!("session:{}", session_id)
    }

    /// Build token revocation key
    fn revoked_token_key(token_hash: &str) -> String {
        format!("revoked:{}", token_hash)
    }
}

#[async_trait]
impl CacheBackend for RedisCache {
    async fn cache_session(&self, session_id: &str, session: &Session, ttl_secs: i64) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let key = Self::session_key(session_id);

        let session_json = serde_json::to_string(session)
            .context("Failed to serialize session")?;

        conn.set_ex(&key, session_json, ttl_secs as u64)
            .await
            .context("Failed to cache session in Redis")?;

        Ok(())
    }

    async fn get_cached_session(&self, session_id: &str) -> Result<Option<Session>> {
        let mut conn = self.get_connection().await?;
        let key = Self::session_key(session_id);

        let session_json: Option<String> = conn
            .get(&key)
            .await
            .context("Failed to get session from Redis")?;

        match session_json {
            Some(json) => {
                let session = serde_json::from_str(&json)
                    .context("Failed to deserialize session")?;
                Ok(Some(session))
            }
            None => Ok(None),
        }
    }

    async fn invalidate_session(&self, session_id: &str) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let key = Self::session_key(session_id);

        conn.del(&key)
            .await
            .context("Failed to invalidate session in Redis")?;

        Ok(())
    }

    async fn is_token_revoked(&self, token_hash: &str) -> Result<bool> {
        let mut conn = self.get_connection().await?;
        let key = Self::revoked_token_key(token_hash);

        let exists: bool = conn
            .exists(&key)
            .await
            .context("Failed to check token revocation in Redis")?;

        Ok(exists)
    }

    async fn revoke_token(&self, token_hash: &str, ttl_secs: i64) -> Result<()> {
        let mut conn = self.get_connection().await?;
        let key = Self::revoked_token_key(token_hash);

        conn.set_ex(&key, "1", ttl_secs as u64)
            .await
            .context("Failed to revoke token in Redis")?;

        Ok(())
    }
}
