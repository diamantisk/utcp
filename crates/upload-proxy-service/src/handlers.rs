use axum::{
    extract::{Multipart, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
};
use serde::Serialize;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tracing::{error, info, warn};

use crate::AppState;

#[derive(Debug, Serialize)]
pub struct UploadResponse {
    pub success: bool,
    pub key: String,
    pub size_bytes: u64,
    pub etag: String,
    pub backend_id: String,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
    pub details: Option<String>,
}

impl IntoResponse for ErrorResponse {
    fn into_response(self) -> Response {
        (StatusCode::INTERNAL_SERVER_ERROR, Json(self)).into_response()
    }
}

/// Handle file upload via multipart form data
/// POST /upload/:key
///
/// Headers:
/// - X-Backend-ID: Optional backend identifier (defaults to "local")
/// - X-Tenant-ID: Optional tenant identifier for multi-tenancy
///
/// Body: multipart/form-data with file field
pub async fn handle_upload(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Result<Json<UploadResponse>, Response> {
    info!("Received upload request for key: {}", key);

    // Extract backend_id from headers (default to "local")
    let backend_id = headers
        .get("X-Backend-ID")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("local");

    // Extract tenant_id for multi-tenancy (optional)
    let tenant_id = headers.get("X-Tenant-ID").and_then(|v| v.to_str().ok());

    // Sanitize key to prevent directory traversal
    let sanitized_key = sanitize_key(&key);
    if sanitized_key != key {
        warn!("Key sanitized from '{}' to '{}'", key, sanitized_key);
    }

    // Build file path with optional tenant prefix
    let file_path = if let Some(tenant) = tenant_id {
        format!(
            "{}/{}/{}",
            state.config.upload_proxy_storage_base_path, tenant, sanitized_key
        )
    } else {
        format!(
            "{}/{}",
            state.config.upload_proxy_storage_base_path, sanitized_key
        )
    };

    info!("Saving file to: {}", file_path);

    // Ensure parent directory exists
    if let Some(parent) = std::path::Path::new(&file_path).parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|e| {
            error!("Failed to create directory: {}", e);
            ErrorResponse {
                error: "Failed to create storage directory".into(),
                details: Some(e.to_string()),
            }
            .into_response()
        })?;
    }

    // Open file for writing
    let mut file = tokio::fs::File::create(&file_path).await.map_err(|e| {
        error!("Failed to create file: {}", e);
        ErrorResponse {
            error: "Failed to create file".into(),
            details: Some(e.to_string()),
        }
        .into_response()
    })?;

    let mut total_bytes = 0u64;
    let max_size = state.config.upload_proxy_max_upload_size_bytes;

    // Stream multipart data to file
    while let Some(mut field) = multipart.next_field().await.map_err(|e| {
        error!("Failed to read multipart field: {}", e);
        ErrorResponse {
            error: "Failed to read upload data".into(),
            details: Some(e.to_string()),
        }
        .into_response()
    })? {
        let field_name = field.name().unwrap_or("unknown").to_string();
        info!("Processing field: {}", field_name);

        while let Some(chunk) = field.chunk().await.map_err(|e| {
            error!("Failed to read chunk: {}", e);
            ErrorResponse {
                error: "Failed to read upload chunk".into(),
                details: Some(e.to_string()),
            }
            .into_response()
        })? {
            // Check size limit
            if total_bytes + chunk.len() as u64 > max_size {
                error!(
                    "Upload exceeds max size: {} bytes (limit: {} bytes)",
                    total_bytes + chunk.len() as u64,
                    max_size
                );
                // Clean up partial file
                let _ = tokio::fs::remove_file(&file_path).await;
                return Err(ErrorResponse {
                    error: "File size exceeds maximum allowed".into(),
                    details: Some(format!("Max size: {} bytes", max_size)),
                }
                .into_response());
            }

            file.write_all(&chunk).await.map_err(|e| {
                error!("Failed to write chunk: {}", e);
                ErrorResponse {
                    error: "Failed to write file data".into(),
                    details: Some(e.to_string()),
                }
                .into_response()
            })?;
            total_bytes += chunk.len() as u64;
        }
    }

    // Flush and sync file
    file.flush().await.map_err(|e| {
        error!("Failed to flush file: {}", e);
        ErrorResponse {
            error: "Failed to finalize file".into(),
            details: Some(e.to_string()),
        }
        .into_response()
    })?;

    file.sync_all().await.map_err(|e| {
        error!("Failed to sync file: {}", e);
        ErrorResponse {
            error: "Failed to sync file to disk".into(),
            details: Some(e.to_string()),
        }
        .into_response()
    })?;

    drop(file); // Explicitly close file before computing ETag

    // Compute ETag (MD5 hash)
    let etag = compute_etag(&file_path).await.map_err(|e| {
        error!("Failed to compute ETag: {}", e);
        ErrorResponse {
            error: "Failed to compute file checksum".into(),
            details: Some(e.to_string()),
        }
        .into_response()
    })?;

    info!(
        "Upload complete: key={}, size={} bytes, etag={}",
        key, total_bytes, etag
    );

    Ok(Json(UploadResponse {
        success: true,
        key: key.clone(),
        size_bytes: total_bytes,
        etag,
        backend_id: backend_id.to_string(),
    }))
}

/// Compute MD5 hash of file for ETag
async fn compute_etag(file_path: &str) -> Result<String, std::io::Error> {
    let content = tokio::fs::read(file_path).await?;
    Ok(format!("{:x}", md5::compute(content)))
}

/// Sanitize file key to prevent directory traversal attacks
fn sanitize_key(key: &str) -> String {
    key.replace("..", "")
        .replace("//", "/")
        .trim_start_matches('/')
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_key() {
        assert_eq!(sanitize_key("foo/bar.txt"), "foo/bar.txt");
        assert_eq!(sanitize_key("../etc/passwd"), "etc/passwd");
        assert_eq!(sanitize_key("/etc/passwd"), "etc/passwd");
        assert_eq!(sanitize_key("foo//bar"), "foo/bar");
        assert_eq!(sanitize_key("foo/../bar"), "foo/bar");
    }
}
