/// Storage backend abstraction for future extensibility
///
/// Currently supports local filesystem only, but designed to support:
/// - S3-compatible storage
/// - Azure Blob Storage
/// - Google Cloud Storage
/// - Custom HTTP endpoints
use async_trait::async_trait;
use std::path::PathBuf;

#[async_trait]
pub trait StorageBackend: Send + Sync {
    /// Store file data at the given key
    async fn store(&self, key: &str, data: &[u8]) -> Result<StorageMetadata, StorageError>;

    /// Retrieve file data by key
    async fn retrieve(&self, key: &str) -> Result<Vec<u8>, StorageError>;

    /// Delete file by key
    async fn delete(&self, key: &str) -> Result<(), StorageError>;

    /// Check if file exists
    async fn exists(&self, key: &str) -> Result<bool, StorageError>;
}

#[derive(Debug, Clone)]
pub struct StorageMetadata {
    pub key: String,
    pub size_bytes: u64,
    pub etag: String,
    pub content_type: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    #[error("Storage backend error: {0}")]
    Backend(String),
}

/// Local filesystem storage backend
pub struct LocalFilesystemBackend {
    base_path: PathBuf,
}

impl LocalFilesystemBackend {
    pub fn new(base_path: impl Into<PathBuf>) -> Self {
        Self {
            base_path: base_path.into(),
        }
    }

    fn resolve_path(&self, key: &str) -> PathBuf {
        let sanitized = key.replace("..", "").trim_start_matches('/').to_string();
        self.base_path.join(sanitized)
    }
}

#[async_trait]
impl StorageBackend for LocalFilesystemBackend {
    async fn store(&self, key: &str, data: &[u8]) -> Result<StorageMetadata, StorageError> {
        let path = self.resolve_path(key);

        // Ensure parent directory exists
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        // Write file
        tokio::fs::write(&path, data).await?;

        // Compute ETag
        let etag = format!("{:x}", md5::compute(data));

        Ok(StorageMetadata {
            key: key.to_string(),
            size_bytes: data.len() as u64,
            etag,
            content_type: None,
        })
    }

    async fn retrieve(&self, key: &str) -> Result<Vec<u8>, StorageError> {
        let path = self.resolve_path(key);

        if !path.exists() {
            return Err(StorageError::NotFound(key.to_string()));
        }

        tokio::fs::read(&path).await.map_err(Into::into)
    }

    async fn delete(&self, key: &str) -> Result<(), StorageError> {
        let path = self.resolve_path(key);

        if !path.exists() {
            return Err(StorageError::NotFound(key.to_string()));
        }

        tokio::fs::remove_file(&path).await.map_err(Into::into)
    }

    async fn exists(&self, key: &str) -> Result<bool, StorageError> {
        let path = self.resolve_path(key);
        Ok(path.exists())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_local_backend_store_retrieve() {
        let temp_dir = std::env::temp_dir().join("utcp_storage_test");
        let backend = LocalFilesystemBackend::new(&temp_dir);

        let key = "test/file.txt";
        let data = b"Hello, World!";

        // Store
        let metadata = backend.store(key, data).await.unwrap();
        assert_eq!(metadata.size_bytes, data.len() as u64);

        // Retrieve
        let retrieved = backend.retrieve(key).await.unwrap();
        assert_eq!(retrieved, data);

        // Exists
        assert!(backend.exists(key).await.unwrap());

        // Delete
        backend.delete(key).await.unwrap();
        assert!(!backend.exists(key).await.unwrap());

        // Cleanup
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    }
}
