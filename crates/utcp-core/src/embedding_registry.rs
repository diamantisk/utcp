use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use thiserror::Error;

/// Unique identifier for embedding models
/// Format: "provider:model_name" (e.g., "fastembed:all-MiniLM-L6-v2")
pub type ModelId = String;

/// Information about an embedding model
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EmbeddingModelInfo {
    /// Unique model identifier (e.g., "fastembed:all-MiniLM-L6-v2")
    pub model_id: ModelId,

    /// Human-readable name (e.g., "FastEmbed All-MiniLM-L6-v2")
    pub display_name: String,

    /// Provider name (e.g., "fastembed", "openai", "cohere")
    pub provider: String,

    /// Embedding dimensions (e.g., 384, 1536)
    pub dimensions: usize,

    /// Model version for tracking updates (e.g., "v1", "v2")
    pub version: String,

    /// Quality score (0.0-1.0, higher = better semantic quality)
    pub quality_score: f32,

    /// Cost per 1M tokens in USD (0.0 for local models)
    pub cost_per_1m_tokens: f64,

    /// Average latency in milliseconds (for reference)
    pub avg_latency_ms: u64,
}

impl EmbeddingModelInfo {
    /// Check if this model is compatible with another for search operations
    /// Models are compatible if they have the same model_id
    pub fn is_compatible_with(&self, other: &EmbeddingModelInfo) -> bool {
        self.model_id == other.model_id
    }

    /// Check if this is a local model (zero cost)
    pub fn is_local(&self) -> bool {
        self.cost_per_1m_tokens == 0.0
    }
}

#[derive(Debug, Error)]
pub enum EmbeddingError {
    #[error("Model mismatch: session uses '{session_model}' but query uses '{query_model}'. Cannot search across different embedding models.")]
    ModelMismatch {
        session_model: ModelId,
        query_model: ModelId,
    },

    #[error("Session has no embedding model set")]
    NoModelSet,

    #[error("Model not found: {0}")]
    ModelNotFound(ModelId),

    #[error("Invalid model ID format: {0}")]
    InvalidModelId(String),

    #[error("Embedding generation failed: {0}")]
    GenerationFailed(String),

    #[error("Backend error: {0}")]
    Backend(String),
}

/// Registry for tracking embedding models used per session
///
/// Key Responsibilities:
/// 1. Track which embedding model each (tenant, session) uses
/// 2. Enforce model consistency within a session
/// 3. Validate search operations use compatible models
/// 4. Store model metadata for reference
///
/// Once a session sets an embedding model, it's locked for the lifetime
/// of that session to ensure search consistency. Changing models requires
/// a migration (re-embedding all events).
pub struct EmbeddingRegistry {
    /// Map of (tenant_id, session_id) -> model_id
    /// This tracks which model each session is using
    session_models: Arc<DashMap<(String, String), ModelId>>,

    /// Registry of known embedding models and their metadata
    /// Used for validation and information retrieval
    known_models: Arc<DashMap<ModelId, EmbeddingModelInfo>>,
}

impl EmbeddingRegistry {
    /// Create a new empty embedding registry
    pub fn new() -> Self {
        Self {
            session_models: Arc::new(DashMap::new()),
            known_models: Arc::new(DashMap::new()),
        }
    }

    /// Register a known embedding model
    ///
    /// This allows the registry to provide metadata about available models
    /// and validate model compatibility.
    pub fn register_model(&self, model: EmbeddingModelInfo) {
        tracing::debug!(
            "Registering embedding model: {} ({}d, quality: {:.2})",
            model.model_id,
            model.dimensions,
            model.quality_score
        );
        self.known_models.insert(model.model_id.clone(), model);
    }

    /// Get information about a registered model
    pub fn get_model_info(&self, model_id: &str) -> Option<EmbeddingModelInfo> {
        self.known_models.get(model_id).map(|r| r.clone())
    }

    /// List all registered models
    pub fn list_models(&self) -> Vec<EmbeddingModelInfo> {
        self.known_models
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Get the embedding model being used by a session
    ///
    /// Returns None if the session hasn't set a model yet.
    pub fn get_session_model(&self, tenant_id: &str, session_id: &str) -> Option<ModelId> {
        let key = (tenant_id.to_string(), session_id.to_string());
        self.session_models.get(&key).map(|r| r.clone())
    }

    /// Set the embedding model for a session
    ///
    /// This operation is idempotent - if the session already has the same model,
    /// it's a no-op. If the session has a different model, this returns an error.
    ///
    /// Once set, a session's model cannot be changed without explicit migration.
    pub fn set_session_model(
        &self,
        tenant_id: &str,
        session_id: &str,
        model_id: ModelId,
    ) -> Result<(), EmbeddingError> {
        let key = (tenant_id.to_string(), session_id.to_string());

        // Check if model exists in known models
        if !self.known_models.contains_key(&model_id) {
            tracing::warn!(
                "Setting unknown model {} for session {}/{}",
                model_id,
                tenant_id,
                session_id
            );
        }

        // Try to insert, or validate if already exists
        match self.session_models.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(entry) => {
                let existing = entry.get();
                if existing != &model_id {
                    return Err(EmbeddingError::ModelMismatch {
                        session_model: existing.clone(),
                        query_model: model_id,
                    });
                }
                // Same model, no-op
                Ok(())
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                tracing::info!(
                    "Setting embedding model {} for session {}/{}",
                    model_id,
                    tenant_id,
                    session_id
                );
                entry.insert(model_id);
                Ok(())
            }
        }
    }

    /// Validate that a search query uses a compatible model with the session
    ///
    /// This is called before performing semantic search to ensure the query
    /// embedding and stored embeddings are in the same vector space.
    ///
    /// Returns Ok(()) if compatible, Err if incompatible or missing model.
    pub fn validate_search(
        &self,
        tenant_id: &str,
        session_id: &str,
        query_model: &str,
    ) -> Result<(), EmbeddingError> {
        let session_model = self
            .get_session_model(tenant_id, session_id)
            .ok_or(EmbeddingError::NoModelSet)?;

        if session_model != query_model {
            return Err(EmbeddingError::ModelMismatch {
                session_model,
                query_model: query_model.to_string(),
            });
        }

        Ok(())
    }

    /// Get or set the session model (with auto-initialization)
    ///
    /// If the session has no model, sets it to the provided default.
    /// If the session has a model, returns that model.
    ///
    /// This is useful for the first event in a session where you want
    /// to automatically initialize the model.
    pub fn get_or_set_session_model(
        &self,
        tenant_id: &str,
        session_id: &str,
        default_model: ModelId,
    ) -> Result<ModelId, EmbeddingError> {
        let key = (tenant_id.to_string(), session_id.to_string());

        match self.session_models.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(entry) => Ok(entry.get().clone()),
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                tracing::info!(
                    "Auto-initializing embedding model {} for session {}/{}",
                    default_model,
                    tenant_id,
                    session_id
                );
                entry.insert(default_model.clone());
                Ok(default_model)
            }
        }
    }

    /// Clear a session's model (use with caution!)
    ///
    /// This should only be called during migration or cleanup.
    /// After clearing, the session can select a new model, but all
    /// existing embeddings will be incompatible.
    pub fn clear_session_model(&self, tenant_id: &str, session_id: &str) -> bool {
        let key = (tenant_id.to_string(), session_id.to_string());
        self.session_models.remove(&key).is_some()
    }

    /// Get statistics about registry usage
    pub fn stats(&self) -> RegistryStats {
        let sessions_count = self.session_models.len();
        let models_count = self.known_models.len();

        // Count sessions per model
        let mut model_usage = std::collections::HashMap::new();
        for entry in self.session_models.iter() {
            let model_id = entry.value();
            *model_usage.entry(model_id.clone()).or_insert(0) += 1;
        }

        RegistryStats {
            total_sessions: sessions_count,
            registered_models: models_count,
            model_usage,
        }
    }
}

impl Default for EmbeddingRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics about embedding registry usage
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegistryStats {
    /// Total number of sessions tracked
    pub total_sessions: usize,

    /// Number of registered models
    pub registered_models: usize,

    /// Usage count per model
    pub model_usage: std::collections::HashMap<ModelId, usize>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_model(id: &str, dimensions: usize) -> EmbeddingModelInfo {
        EmbeddingModelInfo {
            model_id: id.to_string(),
            display_name: format!("Test Model {}", id),
            provider: "test".to_string(),
            dimensions,
            version: "v1".to_string(),
            quality_score: 0.8,
            cost_per_1m_tokens: 0.0,
            avg_latency_ms: 50,
        }
    }

    #[test]
    fn test_model_registration() {
        let registry = EmbeddingRegistry::new();
        let model = sample_model("test:model-1", 384);

        registry.register_model(model.clone());

        let retrieved = registry.get_model_info("test:model-1").unwrap();
        assert_eq!(retrieved.model_id, "test:model-1");
        assert_eq!(retrieved.dimensions, 384);
    }

    #[test]
    fn test_session_model_assignment() {
        let registry = EmbeddingRegistry::new();

        // First assignment should succeed
        assert!(registry
            .set_session_model("tenant1", "session1", "model-a".to_string())
            .is_ok());

        // Same model again should succeed (idempotent)
        assert!(registry
            .set_session_model("tenant1", "session1", "model-a".to_string())
            .is_ok());

        // Different model should fail
        let result = registry.set_session_model("tenant1", "session1", "model-b".to_string());
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            EmbeddingError::ModelMismatch { .. }
        ));
    }

    #[test]
    fn test_get_or_set_session_model() {
        let registry = EmbeddingRegistry::new();

        // First call should set the model
        let model = registry
            .get_or_set_session_model("tenant1", "session1", "model-a".to_string())
            .unwrap();
        assert_eq!(model, "model-a");

        // Second call should return existing model
        let model = registry
            .get_or_set_session_model("tenant1", "session1", "model-b".to_string())
            .unwrap();
        assert_eq!(model, "model-a"); // Still model-a, not model-b
    }

    #[test]
    fn test_search_validation() {
        let registry = EmbeddingRegistry::new();
        registry
            .set_session_model("tenant1", "session1", "model-a".to_string())
            .unwrap();

        // Matching model should succeed
        assert!(registry
            .validate_search("tenant1", "session1", "model-a")
            .is_ok());

        // Different model should fail
        let result = registry.validate_search("tenant1", "session1", "model-b");
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            EmbeddingError::ModelMismatch { .. }
        ));

        // Session without model should fail
        let result = registry.validate_search("tenant1", "session2", "model-a");
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), EmbeddingError::NoModelSet));
    }

    #[test]
    fn test_model_compatibility() {
        let model1 = sample_model("test:model-1", 384);
        let model2 = sample_model("test:model-1", 384);
        let model3 = sample_model("test:model-2", 384);

        assert!(model1.is_compatible_with(&model2));
        assert!(!model1.is_compatible_with(&model3));
    }

    #[test]
    fn test_registry_stats() {
        let registry = EmbeddingRegistry::new();

        registry.register_model(sample_model("model-a", 384));
        registry.register_model(sample_model("model-b", 768));

        registry
            .set_session_model("tenant1", "session1", "model-a".to_string())
            .unwrap();
        registry
            .set_session_model("tenant1", "session2", "model-a".to_string())
            .unwrap();
        registry
            .set_session_model("tenant2", "session1", "model-b".to_string())
            .unwrap();

        let stats = registry.stats();
        assert_eq!(stats.total_sessions, 3);
        assert_eq!(stats.registered_models, 2);
        assert_eq!(stats.model_usage.get("model-a"), Some(&2));
        assert_eq!(stats.model_usage.get("model-b"), Some(&1));
    }

    #[test]
    fn test_clear_session_model() {
        let registry = EmbeddingRegistry::new();
        registry
            .set_session_model("tenant1", "session1", "model-a".to_string())
            .unwrap();

        assert!(registry.get_session_model("tenant1", "session1").is_some());

        // Clear should remove the model
        assert!(registry.clear_session_model("tenant1", "session1"));
        assert!(registry.get_session_model("tenant1", "session1").is_none());

        // Can now set a different model
        assert!(registry
            .set_session_model("tenant1", "session1", "model-b".to_string())
            .is_ok());
    }

    #[test]
    fn test_tenant_isolation() {
        let registry = EmbeddingRegistry::new();

        registry
            .set_session_model("tenant1", "session1", "model-a".to_string())
            .unwrap();
        registry
            .set_session_model("tenant2", "session1", "model-b".to_string())
            .unwrap();

        // Same session ID but different tenants should be isolated
        assert_eq!(
            registry.get_session_model("tenant1", "session1").unwrap(),
            "model-a"
        );
        assert_eq!(
            registry.get_session_model("tenant2", "session1").unwrap(),
            "model-b"
        );
    }
}
