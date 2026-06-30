use crate::models::{AuditLog, Session, User};
use crate::storage::StorageBackend;
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use sqlx::{PgPool, Postgres, QueryBuilder};

/// PostgreSQL storage backend
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Create a new PostgreSQL storage backend
    pub async fn new(database_url: &str) -> Result<Self> {
        let pool = PgPool::connect(database_url)
            .await
            .context("Failed to connect to PostgreSQL")?;

        Ok(Self { pool })
    }

    /// Run database migrations
    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .context("Failed to run database migrations")?;

        Ok(())
    }
}

#[async_trait]
impl StorageBackend for PostgresStorage {
    async fn get_user(&self, username: &str, tenant_id: &str) -> Result<Option<User>> {
        let user = sqlx::query_as!(
            User,
            r#"
            SELECT user_id, username, password_hash, tenant_id,
                   permissions as "permissions: Vec<String>",
                   enabled, created_at, updated_at
            FROM users
            WHERE username = $1 AND tenant_id = $2
            "#,
            username,
            tenant_id
        )
        .fetch_optional(&self.pool)
        .await?;

        Ok(user)
    }

    async fn create_user(&self, user: &User) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO users (user_id, username, password_hash, tenant_id, permissions, enabled, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            "#,
            user.user_id,
            user.username,
            user.password_hash,
            user.tenant_id,
            &user.permissions,
            user.enabled,
            user.created_at,
            user.updated_at
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn update_user(&self, user: &User) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE users
            SET password_hash = $1, permissions = $2, enabled = $3, updated_at = $4
            WHERE user_id = $5
            "#,
            user.password_hash,
            &user.permissions,
            user.enabled,
            user.updated_at,
            user.user_id
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn create_session(&self, session: &Session) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO sessions (session_id, user_id, tenant_id, refresh_token_hash, created_at, expires_at, last_accessed, revoked, user_agent, ip_address)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
            session.session_id,
            session.user_id,
            session.tenant_id,
            session.refresh_token_hash,
            session.created_at,
            session.expires_at,
            session.last_accessed,
            session.revoked,
            session.user_agent,
            session.ip_address
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_session(&self, session_id: &str) -> Result<Option<Session>> {
        let session = sqlx::query_as!(
            Session,
            r#"
            SELECT session_id, user_id, tenant_id, refresh_token_hash, created_at, expires_at, last_accessed, revoked, user_agent, ip_address
            FROM sessions
            WHERE session_id = $1
            "#,
            session_id
        )
        .fetch_optional(&self.pool)
        .await?;

        Ok(session)
    }

    async fn update_session(&self, session: &Session) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE sessions
            SET last_accessed = $1, revoked = $2
            WHERE session_id = $3
            "#,
            session.last_accessed,
            session.revoked,
            session.session_id
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn revoke_session(&self, session_id: &str) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE sessions
            SET revoked = true
            WHERE session_id = $1
            "#,
            session_id
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn revoke_all_user_sessions(&self, user_id: &str) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE sessions
            SET revoked = true
            WHERE user_id = $1 AND revoked = false
            "#,
            user_id
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_user_sessions(&self, user_id: &str) -> Result<Vec<Session>> {
        let sessions = sqlx::query_as!(
            Session,
            r#"
            SELECT session_id, user_id, tenant_id, refresh_token_hash, created_at, expires_at, last_accessed, revoked, user_agent, ip_address
            FROM sessions
            WHERE user_id = $1 AND revoked = false AND expires_at > NOW()
            ORDER BY last_accessed DESC
            "#,
            user_id
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(sessions)
    }

    async fn cleanup_expired_sessions(&self) -> Result<usize> {
        let result = sqlx::query!(
            r#"
            DELETE FROM sessions
            WHERE expires_at < NOW() OR revoked = true
            "#
        )
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() as usize)
    }

    async fn log_audit(&self, log: &AuditLog) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO audit_logs (id, timestamp, event_type, user_id, session_id, tenant_id, ip_address, user_agent, success, error_message, metadata)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
            log.id,
            log.timestamp,
            serde_json::to_value(&log.event_type)?,
            log.user_id,
            log.session_id,
            log.tenant_id,
            log.ip_address,
            log.user_agent,
            log.success,
            log.error_message,
            log.metadata
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}
