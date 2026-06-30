use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[cfg(feature = "azure")]
pub mod azure_blob;
pub mod factory;
#[cfg(feature = "gcs")]
pub mod gcs;
pub mod local_filesystem;
#[cfg(feature = "s3")]
pub mod s3_compatible;

pub use factory::create_backend;

#[cfg(feature = "azure")]
pub use azure_blob::AzureBlobBackend;
#[cfg(feature = "gcs")]
pub use gcs::GCSBackend;
pub use local_filesystem::LocalFilesystemBackend;
#[cfg(feature = "s3")]
pub use s3_compatible::S3CompatibleBackend;

/// Backend type enumeration
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BackendType {
    S3Compatible,
    AzureBlob,
    GoogleCloudStorage,
    LocalFilesystem,
    Custom { name: String },
}

impl std::fmt::Display for BackendType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::S3Compatible => write!(f, "S3Compatible"),
            Self::AzureBlob => write!(f, "AzureBlob"),
            Self::GoogleCloudStorage => write!(f, "GoogleCloudStorage"),
            Self::LocalFilesystem => write!(f, "LocalFilesystem"),
            Self::Custom { name } => write!(f, "Custom({})", name),
        }
    }
}

/// Upload type - presigned URL or proxy upload
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadType {
    PresignedUrl,
    ProxyUpload,
}

/// Upload URL information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadUrl {
    pub url: String,
    pub method: String, // "PUT", "POST"
    pub upload_type: UploadType,
    pub expires_in_seconds: u64,
    pub headers: Vec<(String, String)>,
    pub fields: Vec<(String, String)>, // For form-based uploads
}

/// Object metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectMetadata {
    pub size_bytes: u64,
    pub etag: String,
    pub content_type: String,
    pub last_modified: Option<String>,
    pub custom_metadata: HashMap<String, String>,
}

/// Batch delete result
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchDeleteResult {
    pub deleted: Vec<String>,
    pub failed: Vec<(String, String)>, // (key, error)
    pub total_requested: usize,
}

/// Object info for listing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectInfo {
    pub key: String,
    pub size_bytes: u64,
    pub last_modified: Option<String>,
    pub etag: String,
}

/// Health check status
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthStatus {
    pub healthy: bool,
    pub latency_ms: Option<u64>,
    pub error_message: Option<String>,
}

/// Generic storage backend trait
#[async_trait]
pub trait StorageBackend: Send + Sync {
    // ===== Identification =====
    fn backend_id(&self) -> &str;
    fn backend_type(&self) -> BackendType;
    fn bucket_or_container(&self) -> &str;

    // ===== Cost and Performance =====
    fn cost_per_gb(&self) -> f64;
    fn max_file_size(&self) -> u64;
    fn performance_tier(&self) -> &str;

    // ===== Capabilities =====
    fn supports_presigned_urls(&self) -> bool;
    fn supports_multipart_upload(&self) -> bool;
    fn allowed_content_types(&self) -> &[String];

    // ===== Operations =====

    /// Generate presigned upload URL or proxy upload URL
    async fn create_upload_url(
        &self,
        key: &str,
        content_type: &str,
        size_bytes: Option<u64>,
        ttl_seconds: u64,
    ) -> Result<UploadUrl>;

    /// Verify object exists and get metadata
    async fn verify_object(&self, key: &str) -> Result<ObjectMetadata>;

    /// Delete a single object
    async fn delete_object(&self, key: &str) -> Result<()>;

    /// Delete multiple objects in batch
    async fn delete_batch(&self, keys: Vec<String>) -> Result<BatchDeleteResult>;

    /// List objects with prefix
    async fn list_objects(&self, prefix: &str, max_keys: usize) -> Result<Vec<ObjectInfo>>;

    /// Health check
    async fn health_check(&self) -> Result<HealthStatus>;
}

// Legacy compatibility: Re-export old types
#[deprecated(note = "Use UploadUrl instead")]
pub type PresignedUpload = UploadUrl;
