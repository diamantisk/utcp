use super::{
    BackendType, BatchDeleteResult, HealthStatus, ObjectInfo, ObjectMetadata, StorageBackend,
    UploadType, UploadUrl,
};
use crate::config::BackendConfig;
use anyhow::Result;
use async_trait::async_trait;
use google_cloud_storage::client::{Client, ClientConfig};
use google_cloud_storage::http::objects::{
    delete::DeleteObjectRequest,
    get::GetObjectRequest,
    list::ListObjectsRequest,
    upload::{Media, UploadObjectRequest, UploadType as GcsUploadType},
};
use google_cloud_storage::sign::{SignBy, SignedURLMethod, SignedURLOptions};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Google Cloud Storage backend
pub struct GCSBackend {
    client: Client,
    config: BackendConfig,
    project_id: String,
}

impl GCSBackend {
    pub async fn from_config(config: BackendConfig) -> Result<Self> {
        // Extract GCS-specific configuration
        let project_id = config.region.clone(); // Reuse region field for project_id

        // Create GCS client
        let client_config = ClientConfig::default()
            .with_auth()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to create GCS client config: {}", e))?;

        let client = Client::new(client_config);

        info!(
            "Initialized GCS backend: id={}, bucket={}, project={}",
            config.id, config.bucket, project_id
        );

        Ok(Self {
            client,
            config,
            project_id,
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
impl StorageBackend for GCSBackend {
    // ===== Identification =====
    fn backend_id(&self) -> &str {
        &self.config.id
    }

    fn backend_type(&self) -> BackendType {
        BackendType::GoogleCloudStorage
    }

    fn bucket_or_container(&self) -> &str {
        &self.config.bucket
    }

    // ===== Cost and Performance =====
    fn cost_per_gb(&self) -> f64 {
        self.config.cost_per_gb
    }

    fn max_file_size(&self) -> u64 {
        self.config.max_file_size_bytes
    }

    fn performance_tier(&self) -> &str {
        &self.config.performance_tier
    }

    // ===== Capabilities =====
    fn supports_presigned_urls(&self) -> bool {
        true // GCS supports signed URLs
    }

    fn supports_multipart_upload(&self) -> bool {
        true // GCS supports resumable uploads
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

        // Generate signed URL
        let duration = Duration::from_secs(ttl_seconds);
        let url_options = SignedURLOptions {
            method: SignedURLMethod::PUT,
            expires: duration,
            content_type: Some(content_type.to_string()),
            ..Default::default()
        };

        let signed_url = self
            .client
            .signed_url(&self.config.bucket, key, url_options)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to generate signed URL: {}", e))?;

        info!(
            "Generated signed URL for backend={}, key={}, ttl={}s",
            self.config.id, key, ttl_seconds
        );

        Ok(UploadUrl {
            url: signed_url,
            method: "PUT".to_string(),
            upload_type: UploadType::PresignedUrl,
            expires_in_seconds: ttl_seconds,
            headers: vec![("Content-Type".to_string(), content_type.to_string())],
            fields: vec![],
        })
    }

    async fn verify_object(&self, key: &str) -> Result<ObjectMetadata> {
        let request = GetObjectRequest {
            bucket: self.config.bucket.clone(),
            object: key.to_string(),
            ..Default::default()
        };

        let object = self
            .client
            .get_object(&request)
            .await
            .map_err(|e| anyhow::anyhow!("Object not found or error: {}", e))?;

        let custom_metadata: HashMap<String, String> =
            object.metadata.unwrap_or_default().into_iter().collect();

        Ok(ObjectMetadata {
            size_bytes: object.size.unwrap_or(0),
            etag: object.etag.unwrap_or_default(),
            content_type: object.content_type.unwrap_or_default(),
            last_modified: object.updated.map(|dt| dt.to_string()),
            custom_metadata,
        })
    }

    async fn delete_object(&self, key: &str) -> Result<()> {
        let request = DeleteObjectRequest {
            bucket: self.config.bucket.clone(),
            object: key.to_string(),
            ..Default::default()
        };

        self.client
            .delete_object(&request)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to delete object: {}", e))?;

        info!("Deleted object: backend={}, key={}", self.config.id, key);
        Ok(())
    }

    async fn delete_batch(&self, keys: Vec<String>) -> Result<BatchDeleteResult> {
        // GCS doesn't have native batch delete API, so we delete one by one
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

        let request = ListObjectsRequest {
            bucket: self.config.bucket.clone(),
            prefix: Some(prefix.to_string()),
            max_results: Some(max_keys.min(1000) as i32),
            ..Default::default()
        };

        let response = self
            .client
            .list_objects(&request)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to list objects: {}", e))?;

        if let Some(items) = response.items {
            for item in items {
                objects.push(ObjectInfo {
                    key: item.name,
                    size_bytes: item.size.unwrap_or(0),
                    last_modified: item.updated.map(|dt| dt.to_string()),
                    etag: item.etag.unwrap_or_default(),
                });

                if objects.len() >= max_keys {
                    break;
                }
            }
        }

        info!(
            "Listed {} objects: backend={}, prefix={}",
            objects.len(),
            self.config.id,
            prefix
        );

        Ok(objects)
    }

    async fn health_check(&self) -> Result<HealthStatus> {
        let start = Instant::now();

        // Try listing with max 1 object to check connectivity
        let request = ListObjectsRequest {
            bucket: self.config.bucket.clone(),
            max_results: Some(1),
            ..Default::default()
        };

        match self.client.list_objects(&request).await {
            Ok(_) => {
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
            }
            Err(e) => {
                let error_msg = e.to_string();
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
