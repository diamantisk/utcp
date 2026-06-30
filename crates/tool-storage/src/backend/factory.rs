use super::{LocalFilesystemBackend, StorageBackend};
use crate::config::BackendConfig;
use anyhow::Result;

#[cfg(feature = "s3")]
use super::S3CompatibleBackend;

#[cfg(feature = "azure")]
use super::AzureBlobBackend;

#[cfg(feature = "gcs")]
use super::GCSBackend;

/// Create backend instance from configuration
pub async fn create_backend(config: BackendConfig) -> Result<Box<dyn StorageBackend>> {
    match config.backend_type.as_str() {
        #[cfg(feature = "s3")]
        "s3" => Ok(Box::new(S3CompatibleBackend::from_config(config).await?)),

        #[cfg(feature = "azure")]
        "azure_blob" | "azure" => Ok(Box::new(AzureBlobBackend::from_config(config).await?)),

        #[cfg(feature = "gcs")]
        "gcs" | "google_cloud_storage" => Ok(Box::new(GCSBackend::from_config(config).await?)),

        "local_filesystem" | "local" => Ok(Box::new(LocalFilesystemBackend::from_config(config)?)),

        _ => {
            anyhow::bail!(
                "Unsupported backend type: '{}'. Available types: {}",
                config.backend_type,
                get_available_backends()
            )
        }
    }
}

/// Get list of available backends based on enabled features
fn get_available_backends() -> String {
    let mut backends = vec!["local_filesystem"];

    #[cfg(feature = "s3")]
    backends.push("s3");

    #[cfg(feature = "azure")]
    backends.push("azure_blob");

    #[cfg(feature = "gcs")]
    backends.push("gcs");

    backends.join(", ")
}
