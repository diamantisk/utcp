use super::{
    BackendType, BatchDeleteResult, HealthStatus, ObjectInfo, ObjectMetadata, StorageBackend,
    UploadType, UploadUrl,
};
use crate::config::BackendConfig;
use anyhow::Result;
use async_trait::async_trait;
use std::path::PathBuf;
use std::time::Instant;
use tokio::fs;
use tracing::{info, warn};

/// Local filesystem backend (for development/testing)
pub struct LocalFilesystemBackend {
    config: BackendConfig,
    base_path: PathBuf,
    upload_proxy_url: String,
}

impl LocalFilesystemBackend {
    pub fn from_config(config: BackendConfig) -> Result<Self> {
        // Extract filesystem-specific configuration
        let base_path = config.endpoint.clone().ok_or_else(|| {
            anyhow::anyhow!("Local filesystem backend requires 'endpoint' field for base_path")
        })?;

        let upload_proxy_url = format!("http://localhost:8090"); // Default proxy URL

        info!(
            "Initialized Local Filesystem backend: id={}, base_path={}, proxy={}",
            config.id, base_path, upload_proxy_url
        );

        Ok(Self {
            config,
            base_path: PathBuf::from(base_path),
            upload_proxy_url,
        })
    }

    fn validate_content_type(&self, content_type: &str) -> Result<()> {
        // Allow wildcard
        if self
            .config
            .allowed_content_types
            .contains(&"*/*".to_string())
        {
            return Ok(());
        }

        // Check if content type matches any allowed pattern
        let matches = self
            .config
            .allowed_content_types
            .iter()
            .any(|allowed| content_type.starts_with(allowed));

        if !matches {
            anyhow::bail!(
                "Content type '{}' not allowed for backend '{}'. Allowed: {:?}",
                content_type,
                self.config.id,
                self.config.allowed_content_types
            );
        }

        Ok(())
    }

    fn validate_file_size(&self, size_bytes: u64) -> Result<()> {
        if size_bytes > self.config.max_file_size_bytes {
            anyhow::bail!(
                "File size {} bytes exceeds maximum {} bytes for backend '{}'",
                size_bytes,
                self.config.max_file_size_bytes,
                self.config.id
            );
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for LocalFilesystemBackend {
    // ===== Identification =====
    fn backend_id(&self) -> &str {
        &self.config.id
    }

    fn backend_type(&self) -> BackendType {
        BackendType::LocalFilesystem
    }

    fn bucket_or_container(&self) -> &str {
        &self.config.bucket
    }

    // ===== Cost and Performance =====
    fn cost_per_gb(&self) -> f64 {
        0.0 // Local storage has no cost
    }

    fn max_file_size(&self) -> u64 {
        self.config.max_file_size_bytes
    }

    fn performance_tier(&self) -> &str {
        "local"
    }

    // ===== Capabilities =====
    fn supports_presigned_urls(&self) -> bool {
        false // Local filesystem requires proxy upload
    }

    fn supports_multipart_upload(&self) -> bool {
        false
    }

    fn allowed_content_types(&self) -> &[String] {
        &self.config.allowed_content_types
    }

    // ===== Operations =====
    async fn create_upload_url(
        &self,
        key: &str,
        content_type: &str,
        size_bytes: Option<u64>,
        ttl_seconds: u64,
    ) -> Result<UploadUrl> {
        // Validate content type
        self.validate_content_type(content_type)?;

        // Validate size if provided
        if let Some(size) = size_bytes {
            self.validate_file_size(size)?;
        }

        // Ensure parent directory exists
        let file_path = self.base_path.join(key);
        if let Some(parent) = file_path.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(|e| anyhow::anyhow!("Failed to create directory: {}", e))?;
        }

        // Return proxy upload URL
        let url = format!(
            "{}/upload/{}",
            self.upload_proxy_url,
            urlencoding::encode(key)
        );

        info!(
            "Generated proxy upload URL for backend={}, key={}, ttl={}s",
            self.config.id, key, ttl_seconds
        );

        Ok(UploadUrl {
            url,
            method: "POST".to_string(),
            upload_type: UploadType::ProxyUpload,
            expires_in_seconds: ttl_seconds,
            headers: vec![],
            fields: vec![
                ("backend_id".to_string(), self.backend_id().to_string()),
                ("key".to_string(), key.to_string()),
                ("content_type".to_string(), content_type.to_string()),
            ],
        })
    }

    async fn verify_object(&self, key: &str) -> Result<ObjectMetadata> {
        let file_path = self.base_path.join(key);
        let metadata = fs::metadata(&file_path)
            .await
            .map_err(|e| anyhow::anyhow!("Object not found or error: {}", e))?;

        // Get file modified time
        let modified = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .map(|secs| {
                chrono::DateTime::from_timestamp(secs as i64, 0)
                    .map(|dt| dt.to_rfc3339())
                    .unwrap_or_default()
            });

        // Read file to compute ETag (simple MD5 hash)
        let content = fs::read(&file_path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to read file: {}", e))?;
        let etag = format!("{:x}", md5::compute(&content));

        Ok(ObjectMetadata {
            size_bytes: metadata.len(),
            etag,
            content_type: "application/octet-stream".to_string(),
            last_modified: modified,
            custom_metadata: std::collections::HashMap::new(),
        })
    }

    async fn delete_object(&self, key: &str) -> Result<()> {
        let file_path = self.base_path.join(key);
        fs::remove_file(&file_path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to delete file: {}", e))?;

        info!("Deleted file: backend={}, key={}", self.config.id, key);
        Ok(())
    }

    async fn delete_batch(&self, keys: Vec<String>) -> Result<BatchDeleteResult> {
        let total_requested = keys.len();
        let mut deleted = Vec::new();
        let mut failed = Vec::new();

        for key in keys {
            match self.delete_object(&key).await {
                Ok(_) => deleted.push(key),
                Err(e) => failed.push((key, e.to_string())),
            }
        }

        info!(
            "Batch delete: backend={}, deleted={}, failed={}, total={}",
            self.config.id,
            deleted.len(),
            failed.len(),
            total_requested
        );

        Ok(BatchDeleteResult {
            deleted,
            failed,
            total_requested,
        })
    }

    async fn list_objects(&self, prefix: &str, max_keys: usize) -> Result<Vec<ObjectInfo>> {
        let mut objects = Vec::new();
        let search_path = self.base_path.join(prefix);

        // Recursively walk directory
        let mut entries = fs::read_dir(&search_path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to read directory: {}", e))?;

        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to read entry: {}", e))?
        {
            let path = entry.path();
            if path.is_file() {
                let metadata = entry
                    .metadata()
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to read metadata: {}", e))?;

                let key = path
                    .strip_prefix(&self.base_path)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .to_string();

                let modified = metadata
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_secs())
                    .map(|secs| {
                        chrono::DateTime::from_timestamp(secs as i64, 0)
                            .map(|dt| dt.to_rfc3339())
                            .unwrap_or_default()
                    });

                objects.push(ObjectInfo {
                    key,
                    size_bytes: metadata.len(),
                    last_modified: modified,
                    etag: "".to_string(), // Skip ETag computation for listing
                });

                if objects.len() >= max_keys {
                    break;
                }
            }
        }

        info!(
            "Listed {} files: backend={}, prefix={}",
            objects.len(),
            self.config.id,
            prefix
        );

        Ok(objects)
    }

    async fn health_check(&self) -> Result<HealthStatus> {
        let start = Instant::now();

        // Check if base path exists and is accessible
        match fs::metadata(&self.base_path).await {
            Ok(metadata) => {
                if metadata.is_dir() {
                    let latency_ms = start.elapsed().as_millis() as u64;
                    info!(
                        "Health check passed: backend={}, latency={}ms",
                        self.config.id, latency_ms
                    );
                    Ok(HealthStatus {
                        healthy: true,
                        latency_ms: Some(latency_ms),
                        error_message: None,
                    })
                } else {
                    let error_msg = format!("Base path is not a directory: {:?}", self.base_path);
                    warn!(
                        "Health check failed: backend={}, error={}",
                        self.config.id, error_msg
                    );
                    Ok(HealthStatus {
                        healthy: false,
                        latency_ms: None,
                        error_message: Some(error_msg),
                    })
                }
            }
            Err(e) => {
                let error_msg = format!("Cannot access base path: {}", e);
                warn!(
                    "Health check failed: backend={}, error={}",
                    self.config.id, error_msg
                );
                Ok(HealthStatus {
                    healthy: false,
                    latency_ms: None,
                    error_message: Some(error_msg),
                })
            }
        }
    }
}
