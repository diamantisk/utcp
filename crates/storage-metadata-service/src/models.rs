use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use validator::Validate;

// ============================================================================
// Request/Response Models
// ============================================================================

/// Create upload session request
#[derive(Debug, Deserialize, Validate)]
pub struct CreateSessionRequest {
    #[validate(length(min = 1, max = 255))]
    pub filename: String,

    pub size_bytes: Option<i64>,

    #[validate(length(min = 1, max = 255))]
    pub content_type: String,

    pub tenant_id: Option<String>,
    pub flow_session_id: Option<String>,

    #[validate(length(min = 1))]
    pub user_id: String,

    #[validate(length(min = 1))]
    pub scope: String, // "global", "tenant", "session"

    pub ttl_seconds: Option<i64>,
    pub backend_hint: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub callback_webhook_url: Option<String>,
}

/// Create upload session response
#[derive(Debug, Serialize)]
pub struct CreateSessionResponse {
    pub session_id: Uuid,
    pub s3_key: String,
    pub backend_id: String,
    pub bucket: String,
    pub scope: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub status: String,
}

/// Get presigned URL response
#[derive(Debug, Serialize)]
pub struct GetPresignedUrlResponse {
    pub session_id: Uuid,
    pub upload_url: String,
    pub method: String,
    pub expires_in_seconds: i64,
    pub s3_key: String,
    pub backend_id: String,
}

/// Verify upload request
#[derive(Debug, Deserialize)]
pub struct VerifyUploadRequest {
    pub etag: Option<String>,
}

/// Verify upload response
#[derive(Debug, Serialize)]
pub struct VerifyUploadResponse {
    pub session_id: Uuid,
    pub status: String,
    pub s3_key: String,
    pub size_bytes: i64,
    pub etag: Option<String>,
    pub verified_at: DateTime<Utc>,
}

/// List files request (via query params)
#[derive(Debug, Deserialize)]
pub struct ListFilesQuery {
    pub scope: String,
    pub scope_id: String,
    pub status: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// List files response
#[derive(Debug, Serialize)]
pub struct ListFilesResponse {
    pub files: Vec<FileOwnershipInfo>,
    pub total: usize,
    pub scope: String,
    pub scope_id: String,
}

/// File ownership info for list response
#[derive(Debug, Serialize)]
pub struct FileOwnershipInfo {
    pub file_id: Uuid,
    pub s3_key: String,
    pub filename: String,
    pub size_bytes: i64,
    pub content_type: String,
    pub backend_id: String,
    pub bucket: String,
    pub tenant_id: Option<String>,
    pub flow_session_id: Option<String>,
    pub user_id: String,
    pub scope: String,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub verified_at: DateTime<Utc>,
}

/// Cleanup files request
#[derive(Debug, Deserialize, Validate)]
pub struct CleanupFilesRequest {
    #[validate(length(min = 1))]
    pub scope: String,

    #[validate(length(min = 1))]
    pub scope_id: String,

    pub include_statuses: Option<Vec<String>>,
    pub dry_run: Option<bool>,
}

/// Cleanup files response
#[derive(Debug, Serialize)]
pub struct CleanupFilesResponse {
    pub deleted_count: usize,
    pub total_size_bytes: i64,
    pub files_deleted: Vec<DeletedFileInfo>,
    pub deleted_at: Option<DateTime<Utc>>,
    pub dry_run: bool,
}

/// Deleted file info
#[derive(Debug, Serialize)]
pub struct DeletedFileInfo {
    pub s3_key: String,
    pub size_bytes: i64,
    pub backend_id: String,
}

// ============================================================================
// Database Models
// ============================================================================

/// Upload session stored in database
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSession {
    pub session_id: Uuid,
    pub s3_key: String,
    pub filename: String,
    pub size_bytes: Option<i64>,
    pub content_type: String,
    pub backend_id: String,
    pub bucket: String,
    pub tenant_id: Option<String>,
    pub flow_session_id: Option<String>,
    pub user_id: String,
    pub scope: UploadScope,
    pub status: UploadStatus,
    pub progress: f32,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub verified_at: Option<DateTime<Utc>>,
    pub metadata: Option<serde_json::Value>,
    pub callback_webhook_url: Option<String>,
}

/// File ownership record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileOwnership {
    pub file_id: Uuid,
    pub s3_key: String,
    pub backend_id: String,
    pub bucket: String,
    pub filename: String,
    pub size_bytes: i64,
    pub content_type: String,
    pub etag: Option<String>,
    pub tenant_id: Option<String>,
    pub flow_session_id: Option<String>,
    pub user_id: String,
    pub scope: UploadScope,
    pub session_id: Option<Uuid>,
    pub status: FileStatus,
    pub created_at: DateTime<Utc>,
    pub verified_at: DateTime<Utc>,
    pub deleted_at: Option<DateTime<Utc>>,
    pub metadata: Option<serde_json::Value>,
    pub cleanup_policy: Option<String>,
    pub cleanup_after: Option<DateTime<Utc>>,
}

/// Upload scope enum
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text")]
pub enum UploadScope {
    Global,
    Tenant,
    Session,
}

impl UploadScope {
    pub fn from_str(s: &str) -> Result<Self, String> {
        match s.to_lowercase().as_str() {
            "global" => Ok(Self::Global),
            "tenant" => Ok(Self::Tenant),
            "session" => Ok(Self::Session),
            _ => Err(format!("Invalid scope: {}", s)),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Global => "global",
            Self::Tenant => "tenant",
            Self::Session => "session",
        }
    }
}

/// Upload status enum
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text")]
pub enum UploadStatus {
    Initialized,
    UrlGenerated,
    Uploading,
    Completed,
    Failed,
    Expired,
}

impl UploadStatus {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Initialized => "initialized",
            Self::UrlGenerated => "url_generated",
            Self::Uploading => "uploading",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Expired => "expired",
        }
    }
}

/// File status enum
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, sqlx::Type)]
#[sqlx(type_name = "text")]
pub enum FileStatus {
    Active,
    Deleted,
    Archived,
}

impl FileStatus {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Active => "active",
            Self::Deleted => "deleted",
            Self::Archived => "archived",
        }
    }
}

/// Audit log entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLog {
    pub log_id: i64,
    pub event_type: String,
    pub resource_type: String,
    pub resource_id: String,
    pub tenant_id: Option<String>,
    pub user_id: Option<String>,
    pub flow_session_id: Option<String>,
    pub action: String,
    pub details: Option<serde_json::Value>,
    pub success: bool,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
}

// ============================================================================
// Error Response
// ============================================================================

/// Error response
#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

impl ErrorResponse {
    pub fn new(error: &str, message: &str) -> Self {
        Self {
            error: error.to_string(),
            message: message.to_string(),
            details: None,
        }
    }

    pub fn with_details(error: &str, message: &str, details: serde_json::Value) -> Self {
        Self {
            error: error.to_string(),
            message: message.to_string(),
            details: Some(details),
        }
    }
}
