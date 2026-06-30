use crate::database::Database;
use crate::models::AuditLog;
use chrono::Utc;
use std::sync::Arc;
use tracing::error;

/// Audit logger
pub struct AuditLogger {
    db: Arc<Database>,
}

impl AuditLogger {
    pub fn new(db: Arc<Database>) -> Self {
        Self { db }
    }

    /// Log session created event
    pub async fn log_session_created(
        &self,
        session_id: &str,
        tenant_id: Option<String>,
        user_id: &str,
        flow_session_id: Option<String>,
        s3_key: &str,
    ) {
        let log = AuditLog {
            log_id: 0, // Auto-generated
            event_type: "session_created".to_string(),
            resource_type: "upload_session".to_string(),
            resource_id: session_id.to_string(),
            tenant_id,
            user_id: Some(user_id.to_string()),
            flow_session_id,
            action: "create".to_string(),
            details: Some(serde_json::json!({
                "s3_key": s3_key,
            })),
            success: true,
            error_message: None,
            created_at: Utc::now(),
        };

        if let Err(e) = self.db.log_audit(&log).await {
            error!("Failed to log audit event: {}", e);
        }
    }

    /// Log upload verified event
    pub async fn log_upload_verified(
        &self,
        session_id: &str,
        tenant_id: Option<String>,
        user_id: &str,
        flow_session_id: Option<String>,
        s3_key: &str,
        size_bytes: i64,
    ) {
        let log = AuditLog {
            log_id: 0,
            event_type: "upload_verified".to_string(),
            resource_type: "upload_session".to_string(),
            resource_id: session_id.to_string(),
            tenant_id,
            user_id: Some(user_id.to_string()),
            flow_session_id,
            action: "verify".to_string(),
            details: Some(serde_json::json!({
                "s3_key": s3_key,
                "size_bytes": size_bytes,
            })),
            success: true,
            error_message: None,
            created_at: Utc::now(),
        };

        if let Err(e) = self.db.log_audit(&log).await {
            error!("Failed to log audit event: {}", e);
        }
    }

    /// Log file deleted event
    pub async fn log_file_deleted(
        &self,
        file_id: &str,
        tenant_id: Option<String>,
        user_id: Option<String>,
        flow_session_id: Option<String>,
        s3_key: &str,
    ) {
        let log = AuditLog {
            log_id: 0,
            event_type: "file_deleted".to_string(),
            resource_type: "file".to_string(),
            resource_id: file_id.to_string(),
            tenant_id,
            user_id,
            flow_session_id,
            action: "delete".to_string(),
            details: Some(serde_json::json!({
                "s3_key": s3_key,
            })),
            success: true,
            error_message: None,
            created_at: Utc::now(),
        };

        if let Err(e) = self.db.log_audit(&log).await {
            error!("Failed to log audit event: {}", e);
        }
    }

    /// Log batch cleanup event
    pub async fn log_batch_cleanup(
        &self,
        scope: &str,
        scope_id: &str,
        tenant_id: Option<String>,
        deleted_count: usize,
        total_size_bytes: i64,
    ) {
        let log = AuditLog {
            log_id: 0,
            event_type: "batch_cleanup".to_string(),
            resource_type: "files".to_string(),
            resource_id: format!("{}:{}", scope, scope_id),
            tenant_id,
            user_id: None,
            flow_session_id: if scope == "session" {
                Some(scope_id.to_string())
            } else {
                None
            },
            action: "batch_delete".to_string(),
            details: Some(serde_json::json!({
                "deleted_count": deleted_count,
                "total_size_bytes": total_size_bytes,
            })),
            success: true,
            error_message: None,
            created_at: Utc::now(),
        };

        if let Err(e) = self.db.log_audit(&log).await {
            error!("Failed to log audit event: {}", e);
        }
    }

    /// Log error event
    pub async fn log_error(
        &self,
        event_type: &str,
        resource_type: &str,
        resource_id: &str,
        error_message: &str,
        tenant_id: Option<String>,
        user_id: Option<String>,
    ) {
        let log = AuditLog {
            log_id: 0,
            event_type: event_type.to_string(),
            resource_type: resource_type.to_string(),
            resource_id: resource_id.to_string(),
            tenant_id,
            user_id,
            flow_session_id: None,
            action: "error".to_string(),
            details: None,
            success: false,
            error_message: Some(error_message.to_string()),
            created_at: Utc::now(),
        };

        if let Err(e) = self.db.log_audit(&log).await {
            error!("Failed to log audit event: {}", e);
        }
    }
}
