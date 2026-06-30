use super::{
    BackendType, BatchDeleteResult, HealthStatus, ObjectInfo, ObjectMetadata, StorageBackend,
    UploadType, UploadUrl,
};
use crate::config::BackendConfig;
use anyhow::Result;
use async_trait::async_trait;
use aws_config;
use aws_credential_types::Credentials;
use aws_sdk_s3::{presigning::PresigningConfig, Client};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Generic S3-compatible backend (AWS, MinIO, Hetzner, R2, Wasabi, etc.)
pub struct S3CompatibleBackend {
    client: Client,
    config: BackendConfig,
}

impl S3CompatibleBackend {
    pub async fn from_config(config: BackendConfig) -> Result<Self> {
        // Build AWS SDK credentials
        let creds = Credentials::new(
            config.credentials.access_key_id.clone(),
            config.credentials.secret_access_key.clone(),
            None, // session token
            None, // expiry
            "storage-worker",
        );

        // Build AWS config with region
        let mut aws_config_builder = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(config.region.clone()))
            .credentials_provider(creds);

        // Custom endpoint for S3-compatible services (MinIO, Hetzner, R2, etc.)
        if let Some(ref endpoint) = config.endpoint {
            aws_config_builder = aws_config_builder.endpoint_url(endpoint);
        }

        let aws_config = aws_config_builder.load().await;
        let client = Client::new(&aws_config);

        info!(
            "Initialized S3 backend: id={}, bucket={}, endpoint={:?}, region={}",
            config.id, config.bucket, config.endpoint, config.region
        );

        Ok(Self { client, config })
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
impl StorageBackend for S3CompatibleBackend {
    // ===== Identification =====
    fn backend_id(&self) -> &str {
        &self.config.id
    }

    fn backend_type(&self) -> BackendType {
        BackendType::S3Compatible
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
        true
    }

    fn supports_multipart_upload(&self) -> bool {
        true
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

        // Build PutObject request
        let mut put_request = self
            .client
            .put_object()
            .bucket(&self.config.bucket)
            .key(key)
            .content_type(content_type);

        // Add content-length constraint
        if let Some(size) = size_bytes {
            put_request = put_request.content_length(size as i64);
        }

        // Generate presigned URL with custom TTL
        let presigned = put_request
            .presigned(PresigningConfig::expires_in(Duration::from_secs(
                ttl_seconds,
            ))?)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to generate presigned URL: {}", e))?;

        info!(
            "Generated presigned URL for backend={}, key={}, ttl={}s",
            self.config.id, key, ttl_seconds
        );

        // Collect headers from the presigned request
        let headers: Vec<(String, String)> = presigned
            .headers()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();

        Ok(UploadUrl {
            url: presigned.uri().to_string(),
            method: "PUT".to_string(),
            upload_type: UploadType::PresignedUrl,
            expires_in_seconds: ttl_seconds,
            headers,
            fields: vec![],
        })
    }

    async fn verify_object(&self, key: &str) -> Result<ObjectMetadata> {
        let head_result = self
            .client
            .head_object()
            .bucket(&self.config.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("Object not found or error: {}", e))?;

        Ok(ObjectMetadata {
            size_bytes: head_result.content_length().unwrap_or(0) as u64,
            etag: head_result
                .e_tag()
                .unwrap_or("")
                .trim_matches('"')
                .to_string(),
            content_type: head_result.content_type().unwrap_or("").to_string(),
            last_modified: head_result.last_modified().map(|dt| dt.to_string()),
            custom_metadata: head_result
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        })
    }

    async fn delete_object(&self, key: &str) -> Result<()> {
        self.client
            .delete_object()
            .bucket(&self.config.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to delete object: {}", e))?;

        info!("Deleted object: backend={}, key={}", self.config.id, key);
        Ok(())
    }

    async fn delete_batch(&self, keys: Vec<String>) -> Result<BatchDeleteResult> {
        use aws_sdk_s3::types::{Delete, ObjectIdentifier};

        let total_requested = keys.len();
        let mut deleted = Vec::new();
        let mut failed = Vec::new();

        // S3 batch delete supports max 1000 keys per request
        for chunk in keys.chunks(1000) {
            let object_identifiers: Vec<ObjectIdentifier> = chunk
                .iter()
                .map(|key| ObjectIdentifier::builder().key(key).build().unwrap())
                .collect();

            let delete_request = Delete::builder()
                .set_objects(Some(object_identifiers))
                .build()
                .map_err(|e| anyhow::anyhow!("Failed to build delete request: {}", e))?;

            match self
                .client
                .delete_objects()
                .bucket(&self.config.bucket)
                .delete(delete_request)
                .send()
                .await
            {
                Ok(output) => {
                    // Track deleted objects
                    if let Some(del) = output.deleted() {
                        for obj in del {
                            if let Some(key) = obj.key() {
                                deleted.push(key.to_string());
                            }
                        }
                    }

                    // Track failed deletions
                    if let Some(errors) = output.errors() {
                        for err in errors {
                            if let (Some(key), Some(msg)) = (err.key(), err.message()) {
                                failed.push((key.to_string(), msg.to_string()));
                            }
                        }
                    }
                }
                Err(e) => {
                    // If entire request fails, mark all keys in this chunk as failed
                    for key in chunk {
                        failed.push((key.clone(), e.to_string()));
                    }
                }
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
        let mut continuation_token: Option<String> = None;

        loop {
            let mut request = self
                .client
                .list_objects_v2()
                .bucket(&self.config.bucket)
                .prefix(prefix)
                .max_keys(max_keys.min(1000) as i32);

            if let Some(token) = continuation_token {
                request = request.continuation_token(token);
            }

            let output = request
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("Failed to list objects: {}", e))?;

            if let Some(contents) = output.contents() {
                for obj in contents {
                    objects.push(ObjectInfo {
                        key: obj.key().unwrap_or("").to_string(),
                        size_bytes: obj.size().unwrap_or(0) as u64,
                        last_modified: obj.last_modified().map(|dt| dt.to_string()),
                        etag: obj.e_tag().unwrap_or("").trim_matches('"').to_string(),
                    });

                    if objects.len() >= max_keys {
                        return Ok(objects);
                    }
                }
            }

            // Check if there are more pages
            if output.is_truncated().unwrap_or(false) {
                continuation_token = output.next_continuation_token().map(|s| s.to_string());
            } else {
                break;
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

        match self
            .client
            .list_objects_v2()
            .bucket(&self.config.bucket)
            .max_keys(1)
            .send()
            .await
        {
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
