use super::{
    BackendType, BatchDeleteResult, HealthStatus, ObjectInfo, ObjectMetadata, StorageBackend,
    UploadType, UploadUrl,
};
use crate::config::BackendConfig;
use anyhow::Result;
use async_trait::async_trait;
use azure_core::prelude::*;
use azure_storage::prelude::*;
use azure_storage_blobs::prelude::*;
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

/// Azure Blob Storage backend
pub struct AzureBlobBackend {
    container_client: ContainerClient,
    config: BackendConfig,
    account_name: String,
    account_key: String,
}

impl AzureBlobBackend {
    pub async fn from_config(config: BackendConfig) -> Result<Self> {
        // Extract Azure-specific credentials
        let account_name = config.credentials.access_key_id.clone(); // Reuse access_key_id for account name
        let account_key = config.credentials.secret_access_key.clone();

        // Create storage account client
        let storage_credentials =
            StorageCredentials::access_key(account_name.clone(), account_key.clone());
        let storage_client = BlobServiceClient::new(account_name.clone(), storage_credentials);

        // Get container client
        let container_client = storage_client.container_client(&config.bucket);

        info!(
            "Initialized Azure Blob backend: id={}, container={}, account={}",
            config.id, config.bucket, account_name
        );

        Ok(Self {
            container_client,
            config,
            account_name,
            account_key,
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

    /// Generate SAS (Shared Access Signature) token for upload
    fn generate_sas_token(&self, blob_name: &str, ttl_seconds: u64) -> Result<String> {
        use azure_storage::shared_access_signature::service_sas::{
            BlobSasPermissions, BlobSharedAccessSignature,
        };
        use time::OffsetDateTime;

        let start = OffsetDateTime::now_utc();
        let expiry = start + time::Duration::seconds(ttl_seconds as i64);

        let permissions = BlobSasPermissions {
            read: false,
            add: false,
            create: true,
            write: true,
            delete: false,
            delete_version: false,
            permanent_delete: false,
            list: false,
            tags: false,
            move_: false,
            execute: false,
            ownership: false,
            permissions: false,
            set_immutability_policy: false,
        };

        let sas = BlobSharedAccessSignature::new(
            &self.account_name,
            &self.config.bucket,
            blob_name,
            permissions,
            expiry,
        )
        .start(start);

        let sas_token = sas.token(&self.account_key)?;
        Ok(sas_token)
    }
}

#[async_trait]
impl StorageBackend for AzureBlobBackend {
    // ===== Identification =====
    fn backend_id(&self) -> &str {
        &self.config.id
    }

    fn backend_type(&self) -> BackendType {
        BackendType::AzureBlob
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
        true // Azure uses SAS tokens
    }

    fn supports_multipart_upload(&self) -> bool {
        true // Azure supports block blobs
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

        // Generate SAS token
        let sas_token = self.generate_sas_token(key, ttl_seconds)?;

        // Build Azure Blob URL with SAS token
        let url = format!(
            "https://{}.blob.core.windows.net/{}/{}?{}",
            self.account_name,
            self.config.bucket,
            urlencoding::encode(key),
            sas_token
        );

        info!(
            "Generated SAS URL for backend={}, key={}, ttl={}s",
            self.config.id, key, ttl_seconds
        );

        Ok(UploadUrl {
            url,
            method: "PUT".to_string(),
            upload_type: UploadType::PresignedUrl,
            expires_in_seconds: ttl_seconds,
            headers: vec![
                ("x-ms-blob-type".to_string(), "BlockBlob".to_string()),
                ("Content-Type".to_string(), content_type.to_string()),
            ],
            fields: vec![],
        })
    }

    async fn verify_object(&self, key: &str) -> Result<ObjectMetadata> {
        let blob_client = self.container_client.blob_client(key);
        let properties = blob_client
            .get_properties()
            .await
            .map_err(|e| anyhow::anyhow!("Object not found or error: {}", e))?;

        let metadata: HashMap<String, String> = properties
            .blob
            .metadata
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        Ok(ObjectMetadata {
            size_bytes: properties.blob.properties.content_length,
            etag: properties.blob.properties.etag.to_string(),
            content_type: properties.blob.properties.content_type.unwrap_or_default(),
            last_modified: Some(properties.blob.properties.last_modified.to_string()),
            custom_metadata: metadata,
        })
    }

    async fn delete_object(&self, key: &str) -> Result<()> {
        let blob_client = self.container_client.blob_client(key);
        blob_client
            .delete()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to delete blob: {}", e))?;

        info!("Deleted blob: backend={}, key={}", self.config.id, key);
        Ok(())
    }

    async fn delete_batch(&self, keys: Vec<String>) -> Result<BatchDeleteResult> {
        // Azure doesn't have native batch delete API, so we delete one by one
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

        let mut stream = self
            .container_client
            .list_blobs()
            .prefix(prefix)
            .max_results(max_keys.min(5000) as u32)
            .into_stream();

        use futures::StreamExt;
        while let Some(result) = stream.next().await {
            let response = result.map_err(|e| anyhow::anyhow!("Failed to list blobs: {}", e))?;

            for blob in response.blobs.blobs() {
                objects.push(ObjectInfo {
                    key: blob.name.clone(),
                    size_bytes: blob.properties.content_length,
                    last_modified: Some(blob.properties.last_modified.to_string()),
                    etag: blob.properties.etag.to_string(),
                });

                if objects.len() >= max_keys {
                    info!(
                        "Listed {} blobs: backend={}, prefix={}",
                        objects.len(),
                        self.config.id,
                        prefix
                    );
                    return Ok(objects);
                }
            }
        }

        info!(
            "Listed {} blobs: backend={}, prefix={}",
            objects.len(),
            self.config.id,
            prefix
        );

        Ok(objects)
    }

    async fn health_check(&self) -> Result<HealthStatus> {
        let start = Instant::now();

        match self.container_client.get_properties().await {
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
