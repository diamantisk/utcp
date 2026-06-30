use crate::models::{
    AuditLog, FileOwnership, FileStatus, UploadScope, UploadSession, UploadStatus,
};
use anyhow::{Context, Result};
use chrono::Utc;
use sqlx::{PgPool, Postgres};
use uuid::Uuid;

/// PostgreSQL database backend
pub struct Database {
    pool: PgPool,
}

impl Database {
    /// Create a new database connection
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

    // ========================================================================
    // Upload Session Operations
    // ========================================================================

    /// Create a new upload session
    pub async fn create_session(&self, session: &UploadSession) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO upload_sessions (
                session_id, s3_key, filename, size_bytes, content_type,
                backend_id, bucket, tenant_id, flow_session_id, user_id,
                scope, status, progress, created_at, expires_at,
                verified_at, metadata, callback_webhook_url
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
            "#,
            session.session_id,
            session.s3_key,
            session.filename,
            session.size_bytes,
            session.content_type,
            session.backend_id,
            session.bucket,
            session.tenant_id,
            session.flow_session_id,
            session.user_id,
            session.scope.as_str(),
            session.status.as_str(),
            session.progress,
            session.created_at,
            session.expires_at,
            session.verified_at,
            session.metadata,
            session.callback_webhook_url,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Get upload session by ID
    pub async fn get_session(&self, session_id: Uuid) -> Result<Option<UploadSession>> {
        let row = sqlx::query!(
            r#"
            SELECT session_id, s3_key, filename, size_bytes, content_type,
                   backend_id, bucket, tenant_id, flow_session_id, user_id,
                   scope, status, progress, created_at, expires_at,
                   verified_at, metadata, callback_webhook_url
            FROM upload_sessions
            WHERE session_id = $1
            "#,
            session_id
        )
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| UploadSession {
            session_id: r.session_id,
            s3_key: r.s3_key,
            filename: r.filename,
            size_bytes: r.size_bytes,
            content_type: r.content_type,
            backend_id: r.backend_id,
            bucket: r.bucket,
            tenant_id: r.tenant_id,
            flow_session_id: r.flow_session_id,
            user_id: r.user_id,
            scope: UploadScope::from_str(&r.scope).unwrap_or(UploadScope::Global),
            status: match r.status.as_str() {
                "initialized" => UploadStatus::Initialized,
                "url_generated" => UploadStatus::UrlGenerated,
                "uploading" => UploadStatus::Uploading,
                "completed" => UploadStatus::Completed,
                "failed" => UploadStatus::Failed,
                "expired" => UploadStatus::Expired,
                _ => UploadStatus::Initialized,
            },
            progress: r.progress,
            created_at: r.created_at,
            expires_at: r.expires_at,
            verified_at: r.verified_at,
            metadata: r.metadata,
            callback_webhook_url: r.callback_webhook_url,
        }))
    }

    /// Update session status
    pub async fn update_session_status(
        &self,
        session_id: Uuid,
        status: UploadStatus,
        progress: Option<f32>,
    ) -> Result<()> {
        if let Some(prog) = progress {
            sqlx::query!(
                r#"
                UPDATE upload_sessions
                SET status = $1, progress = $2
                WHERE session_id = $3
                "#,
                status.as_str(),
                prog,
                session_id
            )
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query!(
                r#"
                UPDATE upload_sessions
                SET status = $1
                WHERE session_id = $2
                "#,
                status.as_str(),
                session_id
            )
            .execute(&self.pool)
            .await?;
        }

        Ok(())
    }

    /// Mark session as verified
    pub async fn mark_session_verified(&self, session_id: Uuid) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE upload_sessions
            SET status = $1, verified_at = $2, progress = 1.0
            WHERE session_id = $3
            "#,
            UploadStatus::Completed.as_str(),
            Utc::now(),
            session_id
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Cleanup expired sessions
    pub async fn cleanup_expired_sessions(&self, days: i64) -> Result<usize> {
        let cutoff = Utc::now() - chrono::Duration::days(days);

        let result = sqlx::query!(
            r#"
            DELETE FROM upload_sessions
            WHERE expires_at < $1
            "#,
            cutoff
        )
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() as usize)
    }

    // ========================================================================
    // File Ownership Operations
    // ========================================================================

    /// Create file ownership record
    pub async fn create_file_ownership(&self, file: &FileOwnership) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO file_ownership (
                file_id, s3_key, backend_id, bucket, filename,
                size_bytes, content_type, etag, tenant_id, flow_session_id,
                user_id, scope, session_id, status, created_at,
                verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
            "#,
            file.file_id,
            file.s3_key,
            file.backend_id,
            file.bucket,
            file.filename,
            file.size_bytes,
            file.content_type,
            file.etag,
            file.tenant_id,
            file.flow_session_id,
            file.user_id,
            file.scope.as_str(),
            file.session_id,
            file.status.as_str(),
            file.created_at,
            file.verified_at,
            file.deleted_at,
            file.metadata,
            file.cleanup_policy,
            file.cleanup_after,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    /// Get file by ID
    pub async fn get_file(&self, file_id: Uuid) -> Result<Option<FileOwnership>> {
        let row = sqlx::query!(
            r#"
            SELECT file_id, s3_key, backend_id, bucket, filename,
                   size_bytes, content_type, etag, tenant_id, flow_session_id,
                   user_id, scope, session_id, status, created_at,
                   verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
            FROM file_ownership
            WHERE file_id = $1
            "#,
            file_id
        )
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| FileOwnership {
            file_id: r.file_id,
            s3_key: r.s3_key,
            backend_id: r.backend_id,
            bucket: r.bucket,
            filename: r.filename,
            size_bytes: r.size_bytes,
            content_type: r.content_type,
            etag: r.etag,
            tenant_id: r.tenant_id,
            flow_session_id: r.flow_session_id,
            user_id: r.user_id,
            scope: UploadScope::from_str(&r.scope).unwrap_or(UploadScope::Global),
            session_id: r.session_id,
            status: match r.status.as_str() {
                "active" => FileStatus::Active,
                "deleted" => FileStatus::Deleted,
                "archived" => FileStatus::Archived,
                _ => FileStatus::Active,
            },
            created_at: r.created_at,
            verified_at: r.verified_at,
            deleted_at: r.deleted_at,
            metadata: r.metadata,
            cleanup_policy: r.cleanup_policy,
            cleanup_after: r.cleanup_after,
        }))
    }

    /// List files by scope
    pub async fn list_files_by_scope(
        &self,
        scope: &str,
        scope_id: &str,
        status: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<FileOwnership>> {
        let rows = match scope {
            "tenant" => {
                if let Some(st) = status {
                    sqlx::query!(
                        r#"
                        SELECT file_id, s3_key, backend_id, bucket, filename,
                               size_bytes, content_type, etag, tenant_id, flow_session_id,
                               user_id, scope, session_id, status, created_at,
                               verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
                        FROM file_ownership
                        WHERE tenant_id = $1 AND status = $2
                        ORDER BY created_at DESC
                        LIMIT $3 OFFSET $4
                        "#,
                        scope_id,
                        st,
                        limit,
                        offset
                    )
                    .fetch_all(&self.pool)
                    .await?
                } else {
                    sqlx::query!(
                        r#"
                        SELECT file_id, s3_key, backend_id, bucket, filename,
                               size_bytes, content_type, etag, tenant_id, flow_session_id,
                               user_id, scope, session_id, status, created_at,
                               verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
                        FROM file_ownership
                        WHERE tenant_id = $1
                        ORDER BY created_at DESC
                        LIMIT $2 OFFSET $3
                        "#,
                        scope_id,
                        limit,
                        offset
                    )
                    .fetch_all(&self.pool)
                    .await?
                }
            }
            "session" => {
                if let Some(st) = status {
                    sqlx::query!(
                        r#"
                        SELECT file_id, s3_key, backend_id, bucket, filename,
                               size_bytes, content_type, etag, tenant_id, flow_session_id,
                               user_id, scope, session_id, status, created_at,
                               verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
                        FROM file_ownership
                        WHERE flow_session_id = $1 AND status = $2
                        ORDER BY created_at DESC
                        LIMIT $3 OFFSET $4
                        "#,
                        scope_id,
                        st,
                        limit,
                        offset
                    )
                    .fetch_all(&self.pool)
                    .await?
                } else {
                    sqlx::query!(
                        r#"
                        SELECT file_id, s3_key, backend_id, bucket, filename,
                               size_bytes, content_type, etag, tenant_id, flow_session_id,
                               user_id, scope, session_id, status, created_at,
                               verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
                        FROM file_ownership
                        WHERE flow_session_id = $1
                        ORDER BY created_at DESC
                        LIMIT $2 OFFSET $3
                        "#,
                        scope_id,
                        limit,
                        offset
                    )
                    .fetch_all(&self.pool)
                    .await?
                }
            }
            "user" => {
                if let Some(st) = status {
                    sqlx::query!(
                        r#"
                        SELECT file_id, s3_key, backend_id, bucket, filename,
                               size_bytes, content_type, etag, tenant_id, flow_session_id,
                               user_id, scope, session_id, status, created_at,
                               verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
                        FROM file_ownership
                        WHERE user_id = $1 AND status = $2
                        ORDER BY created_at DESC
                        LIMIT $3 OFFSET $4
                        "#,
                        scope_id,
                        st,
                        limit,
                        offset
                    )
                    .fetch_all(&self.pool)
                    .await?
                } else {
                    sqlx::query!(
                        r#"
                        SELECT file_id, s3_key, backend_id, bucket, filename,
                               size_bytes, content_type, etag, tenant_id, flow_session_id,
                               user_id, scope, session_id, status, created_at,
                               verified_at, deleted_at, metadata, cleanup_policy, cleanup_after
                        FROM file_ownership
                        WHERE user_id = $1
                        ORDER BY created_at DESC
                        LIMIT $2 OFFSET $3
                        "#,
                        scope_id,
                        limit,
                        offset
                    )
                    .fetch_all(&self.pool)
                    .await?
                }
            }
            _ => vec![],
        };

        Ok(rows
            .into_iter()
            .map(|r| FileOwnership {
                file_id: r.file_id,
                s3_key: r.s3_key,
                backend_id: r.backend_id,
                bucket: r.bucket,
                filename: r.filename,
                size_bytes: r.size_bytes,
                content_type: r.content_type,
                etag: r.etag,
                tenant_id: r.tenant_id,
                flow_session_id: r.flow_session_id,
                user_id: r.user_id,
                scope: UploadScope::from_str(&r.scope).unwrap_or(UploadScope::Global),
                session_id: r.session_id,
                status: match r.status.as_str() {
                    "active" => FileStatus::Active,
                    "deleted" => FileStatus::Deleted,
                    "archived" => FileStatus::Archived,
                    _ => FileStatus::Active,
                },
                created_at: r.created_at,
                verified_at: r.verified_at,
                deleted_at: r.deleted_at,
                metadata: r.metadata,
                cleanup_policy: r.cleanup_policy,
                cleanup_after: r.cleanup_after,
            })
            .collect())
    }

    /// Mark file as deleted (soft delete)
    pub async fn mark_file_deleted(&self, file_id: Uuid) -> Result<()> {
        sqlx::query!(
            r#"
            UPDATE file_ownership
            SET status = $1, deleted_at = $2
            WHERE file_id = $3
            "#,
            FileStatus::Deleted.as_str(),
            Utc::now(),
            file_id
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    // ========================================================================
    // Audit Log Operations
    // ========================================================================

    /// Log audit event
    pub async fn log_audit(&self, log: &AuditLog) -> Result<()> {
        sqlx::query!(
            r#"
            INSERT INTO audit_log (
                event_type, resource_type, resource_id,
                tenant_id, user_id, flow_session_id,
                action, details, success, error_message, created_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
            log.event_type,
            log.resource_type,
            log.resource_id,
            log.tenant_id,
            log.user_id,
            log.flow_session_id,
            log.action,
            log.details,
            log.success,
            log.error_message,
            log.created_at,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}
