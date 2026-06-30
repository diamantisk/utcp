use crate::audit::AuditLogger;
use crate::cache::CacheManager;
use crate::config::Config;
use crate::database::Database;
use crate::models::*;
use crate::storage_client::StorageClient;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{Duration, Utc};
use std::sync::Arc;
use tracing::{error, info, warn};
use uuid::Uuid;
use validator::Validate;

/// Shared application state
pub struct AppState {
    pub config: Config,
    pub db: Arc<Database>,
    pub cache: Arc<CacheManager>,
    pub storage_client: Arc<StorageClient>,
    pub audit: Arc<AuditLogger>,
}

// ============================================================================
// Handlers
// ============================================================================

/// Health check handler
pub async fn health_handler() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "healthy",
        "service": "storage-metadata-service",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

/// Create upload session handler
pub async fn create_session_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, AppError> {
    // Validate request
    req.validate()
        .map_err(|e| AppError::BadRequest(format!("Validation error: {}", e)))?;

    info!(
        "Creating upload session for file: {} (user: {})",
        req.filename, req.user_id
    );

    // Validate size
    if let Some(size) = req.size_bytes {
        if size > state.config.max_upload_size_bytes {
            return Err(AppError::BadRequest(format!(
                "File size exceeds maximum allowed ({} bytes)",
                state.config.max_upload_size_bytes
            )));
        }
    }

    // Parse scope
    let scope = UploadScope::from_str(&req.scope).map_err(|e| AppError::BadRequest(e))?;

    // Generate session ID and S3 key
    let session_id = Uuid::new_v4();
    let s3_key = generate_s3_key(&req, &session_id);

    // Calculate expiry
    let ttl_secs = req
        .ttl_seconds
        .unwrap_or(state.config.default_upload_ttl_secs);
    let expires_at = Utc::now() + Duration::seconds(ttl_secs);

    // TODO: Call storage worker to select backend (for now, use default)
    let backend_id = req.backend_hint.unwrap_or_else(|| "default".to_string());
    let bucket = "utcp-uploads".to_string(); // TODO: Get from storage worker

    // Create session
    let session = UploadSession {
        session_id,
        s3_key: s3_key.clone(),
        filename: req.filename.clone(),
        size_bytes: req.size_bytes,
        content_type: req.content_type.clone(),
        backend_id: backend_id.clone(),
        bucket: bucket.clone(),
        tenant_id: req.tenant_id.clone(),
        flow_session_id: req.flow_session_id.clone(),
        user_id: req.user_id.clone(),
        scope: scope.clone(),
        status: UploadStatus::Initialized,
        progress: 0.0,
        created_at: Utc::now(),
        expires_at,
        verified_at: None,
        metadata: req.metadata.clone(),
        callback_webhook_url: req.callback_webhook_url.clone(),
    };

    // Store in database
    state.db.create_session(&session).await.map_err(|e| {
        error!("Failed to create session in database: {}", e);
        AppError::InternalError("Database error".to_string())
    })?;

    // Cache session
    let _ = state
        .cache
        .cache_session(&session_id.to_string(), &session, ttl_secs)
        .await;

    // Audit log
    state
        .audit
        .log_session_created(
            &session_id.to_string(),
            req.tenant_id.clone(),
            &req.user_id,
            req.flow_session_id.clone(),
            &s3_key,
        )
        .await;

    info!("Created upload session: {}", session_id);

    Ok(Json(CreateSessionResponse {
        session_id,
        s3_key,
        backend_id,
        bucket,
        scope: scope.as_str().to_string(),
        created_at: session.created_at,
        expires_at: session.expires_at,
        status: UploadStatus::Initialized.as_str().to_string(),
    }))
}

/// Get presigned URL handler
pub async fn get_presigned_url_handler(
    State(state): State<Arc<AppState>>,
    Path(session_id): Path<Uuid>,
) -> Result<Json<GetPresignedUrlResponse>, AppError> {
    info!("Generating presigned URL for session: {}", session_id);

    // Get session from cache or database
    let session = match state
        .cache
        .get_cached_session(&session_id.to_string())
        .await
    {
        Ok(Some(s)) => s,
        _ => {
            // Fallback to database
            state
                .db
                .get_session(session_id)
                .await
                .map_err(|e| {
                    error!("Database error: {}", e);
                    AppError::InternalError("Database error".to_string())
                })?
                .ok_or_else(|| AppError::NotFound("Session not found".to_string()))?
        }
    };

    // Check expiry
    if session.expires_at < Utc::now() {
        return Err(AppError::BadRequest("Session expired".to_string()));
    }

    // Generate presigned URL via storage client
    let presigned = state
        .storage_client
        .generate_presigned_url(
            &session.s3_key,
            &session.backend_id,
            &session.content_type,
            900, // 15 minutes
        )
        .await
        .map_err(|e| {
            error!("Failed to generate presigned URL: {}", e);
            AppError::InternalError("Storage service error".to_string())
        })?;

    // Update session status
    let _ = state
        .db
        .update_session_status(session_id, UploadStatus::UrlGenerated, None)
        .await;

    Ok(Json(GetPresignedUrlResponse {
        session_id,
        upload_url: presigned.upload_url,
        method: presigned.method,
        expires_in_seconds: presigned.expires_in_seconds,
        s3_key: session.s3_key,
        backend_id: session.backend_id,
    }))
}

/// Verify upload handler
pub async fn verify_upload_handler(
    State(state): State<Arc<AppState>>,
    Path(session_id): Path<Uuid>,
    Json(_req): Json<VerifyUploadRequest>,
) -> Result<Json<VerifyUploadResponse>, AppError> {
    info!("Verifying upload for session: {}", session_id);

    // Get session
    let session = state
        .db
        .get_session(session_id)
        .await
        .map_err(|e| {
            error!("Database error: {}", e);
            AppError::InternalError("Database error".to_string())
        })?
        .ok_or_else(|| AppError::NotFound("Session not found".to_string()))?;

    // Verify object exists in S3
    let verify_result = state
        .storage_client
        .verify_object(&session.s3_key, &session.backend_id)
        .await
        .map_err(|e| {
            error!("Failed to verify object: {}", e);
            AppError::InternalError("Storage service error".to_string())
        })?;

    if !verify_result.exists {
        return Err(AppError::BadRequest(
            "File not found in storage".to_string(),
        ));
    }

    let size_bytes = verify_result.size_bytes.unwrap_or(0);

    // Mark session as verified
    state
        .db
        .mark_session_verified(session_id)
        .await
        .map_err(|e| {
            error!("Failed to mark session verified: {}", e);
            AppError::InternalError("Database error".to_string())
        })?;

    // Create file ownership record
    let file = FileOwnership {
        file_id: Uuid::new_v4(),
        s3_key: session.s3_key.clone(),
        backend_id: session.backend_id.clone(),
        bucket: session.bucket.clone(),
        filename: session.filename.clone(),
        size_bytes,
        content_type: session.content_type.clone(),
        etag: verify_result.etag.clone(),
        tenant_id: session.tenant_id.clone(),
        flow_session_id: session.flow_session_id.clone(),
        user_id: session.user_id.clone(),
        scope: session.scope.clone(),
        session_id: Some(session_id),
        status: FileStatus::Active,
        created_at: session.created_at,
        verified_at: Utc::now(),
        deleted_at: None,
        metadata: session.metadata.clone(),
        cleanup_policy: None, // TODO: Set based on scope
        cleanup_after: None,
    };

    state.db.create_file_ownership(&file).await.map_err(|e| {
        error!("Failed to create file ownership: {}", e);
        AppError::InternalError("Database error".to_string())
    })?;

    // Invalidate cache
    let _ = state
        .cache
        .invalidate_session(&session_id.to_string())
        .await;

    // Audit log
    state
        .audit
        .log_upload_verified(
            &session_id.to_string(),
            session.tenant_id.clone(),
            &session.user_id,
            session.flow_session_id.clone(),
            &session.s3_key,
            size_bytes,
        )
        .await;

    info!("Upload verified: {} ({} bytes)", session_id, size_bytes);

    Ok(Json(VerifyUploadResponse {
        session_id,
        status: UploadStatus::Completed.as_str().to_string(),
        s3_key: session.s3_key,
        size_bytes,
        etag: verify_result.etag,
        verified_at: Utc::now(),
    }))
}

/// Get session status handler
pub async fn get_session_handler(
    State(state): State<Arc<AppState>>,
    Path(session_id): Path<Uuid>,
) -> Result<Json<UploadSession>, AppError> {
    // Try cache first
    if let Ok(Some(session)) = state
        .cache
        .get_cached_session(&session_id.to_string())
        .await
    {
        return Ok(Json(session));
    }

    // Fallback to database
    let session = state
        .db
        .get_session(session_id)
        .await
        .map_err(|e| {
            error!("Database error: {}", e);
            AppError::InternalError("Database error".to_string())
        })?
        .ok_or_else(|| AppError::NotFound("Session not found".to_string()))?;

    Ok(Json(session))
}

/// List files handler
pub async fn list_files_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ListFilesQuery>,
) -> Result<Json<ListFilesResponse>, AppError> {
    let limit = query.limit.unwrap_or(100).min(1000);
    let offset = query.offset.unwrap_or(0);

    let files = state
        .db
        .list_files_by_scope(
            &query.scope,
            &query.scope_id,
            query.status.as_deref(),
            limit,
            offset,
        )
        .await
        .map_err(|e| {
            error!("Database error: {}", e);
            AppError::InternalError("Database error".to_string())
        })?;

    let total = files.len();

    let file_infos: Vec<FileOwnershipInfo> = files
        .into_iter()
        .map(|f| FileOwnershipInfo {
            file_id: f.file_id,
            s3_key: f.s3_key,
            filename: f.filename,
            size_bytes: f.size_bytes,
            content_type: f.content_type,
            backend_id: f.backend_id,
            bucket: f.bucket,
            tenant_id: f.tenant_id,
            flow_session_id: f.flow_session_id,
            user_id: f.user_id,
            scope: f.scope.as_str().to_string(),
            status: f.status.as_str().to_string(),
            created_at: f.created_at,
            verified_at: f.verified_at,
        })
        .collect();

    Ok(Json(ListFilesResponse {
        files: file_infos,
        total,
        scope: query.scope,
        scope_id: query.scope_id,
    }))
}

/// Cleanup files handler
pub async fn cleanup_files_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CleanupFilesRequest>,
) -> Result<Json<CleanupFilesResponse>, AppError> {
    req.validate()
        .map_err(|e| AppError::BadRequest(format!("Validation error: {}", e)))?;

    let dry_run = req.dry_run.unwrap_or(false);

    info!(
        "Cleanup request for scope={}, scope_id={}, dry_run={}",
        req.scope, req.scope_id, dry_run
    );

    // Get files to delete
    let files = state
        .db
        .list_files_by_scope(&req.scope, &req.scope_id, None, 10000, 0)
        .await
        .map_err(|e| {
            error!("Database error: {}", e);
            AppError::InternalError("Database error".to_string())
        })?;

    // Filter by status if requested
    let files_to_delete: Vec<_> = if let Some(statuses) = &req.include_statuses {
        files
            .into_iter()
            .filter(|f| statuses.contains(&f.status.as_str().to_string()))
            .collect()
    } else {
        files
    };

    let mut deleted_files = Vec::new();
    let mut total_size = 0i64;

    // Delete files
    for file in &files_to_delete {
        if !dry_run {
            // Delete from S3
            match state
                .storage_client
                .delete_object(&file.s3_key, &file.backend_id)
                .await
            {
                Ok(true) => {
                    // Mark as deleted in database
                    let _ = state.db.mark_file_deleted(file.file_id).await;

                    deleted_files.push(DeletedFileInfo {
                        s3_key: file.s3_key.clone(),
                        size_bytes: file.size_bytes,
                        backend_id: file.backend_id.clone(),
                    });

                    total_size += file.size_bytes;
                }
                Ok(false) => {
                    warn!("Failed to delete file: {}", file.s3_key);
                }
                Err(e) => {
                    error!("Error deleting file {}: {}", file.s3_key, e);
                }
            }
        } else {
            // Dry run - just count
            deleted_files.push(DeletedFileInfo {
                s3_key: file.s3_key.clone(),
                size_bytes: file.size_bytes,
                backend_id: file.backend_id.clone(),
            });
            total_size += file.size_bytes;
        }
    }

    // Audit log
    if !dry_run {
        state
            .audit
            .log_batch_cleanup(
                &req.scope,
                &req.scope_id,
                None, // TODO: Get tenant_id from scope
                deleted_files.len(),
                total_size,
            )
            .await;
    }

    info!(
        "Cleanup completed: {} files ({} bytes)",
        deleted_files.len(),
        total_size
    );

    Ok(Json(CleanupFilesResponse {
        deleted_count: deleted_files.len(),
        total_size_bytes: total_size,
        files_deleted: deleted_files,
        deleted_at: if dry_run { None } else { Some(Utc::now()) },
        dry_run,
    }))
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Generate S3 key for upload
fn generate_s3_key(req: &CreateSessionRequest, session_id: &Uuid) -> String {
    let prefix = match (&req.tenant_id, &req.flow_session_id) {
        (Some(tenant), Some(flow)) => format!("uploads/{}/{}", tenant, flow),
        (Some(tenant), None) => format!("uploads/{}", tenant),
        (None, Some(flow)) => format!("uploads/global/{}", flow),
        (None, None) => "uploads/global".to_string(),
    };

    // Sanitize filename
    let safe_filename = req
        .filename
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect::<String>();

    format!("{}/{}-{}", prefix, session_id, safe_filename)
}

// ============================================================================
// Error Handling
// ============================================================================

#[derive(Debug)]
pub enum AppError {
    BadRequest(String),
    NotFound(String),
    InternalError(String),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, error, message) = match self {
            AppError::BadRequest(msg) => (StatusCode::BAD_REQUEST, "bad_request", msg),
            AppError::NotFound(msg) => (StatusCode::NOT_FOUND, "not_found", msg),
            AppError::InternalError(msg) => {
                (StatusCode::INTERNAL_SERVER_ERROR, "internal_error", msg)
            }
        };

        let body = Json(ErrorResponse::new(error, &message));
        (status, body).into_response()
    }
}
