use crate::models::UploadSession;
use anyhow::{Context, Result};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Client};
use tracing::error;

/// Redis cache manager
pub struct CacheManager {
    client: ConnectionManager,
}

impl CacheManager {
    /// Create a new cache manager
    pub async fn new(redis_url: &str) -> Result<Self> {
        let client = Client::open(redis_url).context("Failed to create Redis client")?;
        let conn = ConnectionManager::new(client)
            .await
            .context("Failed to connect to Redis")?;

        Ok(Self { client: conn })
    }

    /// Cache an upload session
    pub async fn cache_session(
        &self,
        session_id: &str,
        session: &UploadSession,
        ttl_secs: i64,
    ) -> Result<()> {
        let key = format!("session:{}", session_id);
        let value = serde_json::to_string(session)?;

        let mut conn = self.client.clone();
        conn.set_ex(&key, value, ttl_secs as u64).await?;

        Ok(())
    }

    /// Get cached session
    pub async fn get_cached_session(&self, session_id: &str) -> Result<Option<UploadSession>> {
        let key = format!("session:{}", session_id);

        let mut conn = self.client.clone();
        let value: Option<String> = conn.get(&key).await?;

        match value {
            Some(v) => {
                let session: UploadSession = serde_json::from_str(&v)?;
                Ok(Some(session))
            }
            None => Ok(None),
        }
    }

    /// Invalidate cached session
    pub async fn invalidate_session(&self, session_id: &str) -> Result<()> {
        let key = format!("session:{}", session_id);

        let mut conn = self.client.clone();
        let _: () = conn.del(&key).await?;

        Ok(())
    }

    /// Update session status in cache
    pub async fn update_session_status(
        &self,
        session_id: &str,
        session: &UploadSession,
        ttl_secs: i64,
    ) -> Result<()> {
        // Re-cache with updated data
        self.cache_session(session_id, session, ttl_secs).await
    }
}
