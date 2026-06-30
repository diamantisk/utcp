use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

#[cfg(feature = "fastembed-provider")]
pub mod fastembed;

pub mod hash;
pub mod openai; // Fallback hash-based provider

#[derive(Debug, Error)]
pub enum EmbeddingError {
    #[error("provider error: {0}")]
    Provider(String),

    #[error("API error: {0}")]
    Api(String),

    #[error("rate limit exceeded")]
    RateLimit,

    #[error("model not supported: {0}")]
    UnsupportedModel(String),

    #[error("dimension mismatch: expected {expected}, got {got}")]
    DimensionMismatch { expected: usize, got: usize },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingModelInfo {
    pub model_id: String,        // "fastembed:all-MiniLM-L6-v2"
    pub display_name: String,    // "FastEmbed All-MiniLM-L6-v2"
    pub provider: String,        // "fastembed" | "openai" | "cohere" | "voyage"
    pub dimensions: usize,       // 384, 1536, etc.
    pub max_tokens: usize,       // Maximum input tokens
    pub cost_per_1m_tokens: f64, // $0.00 for local, $0.02 for OpenAI small
    pub quality_score: f32,      // 0.0-1.0, higher = better quality
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingRequest {
    pub texts: Vec<String>,
    pub model_preference: Option<String>,
    pub normalize: bool,
    pub truncate: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingResult {
    pub embeddings: Vec<Vec<f32>>,
    pub model_used: String, // Actual model that generated embeddings
    pub dimensions: usize,
    pub tokens_used: u32, // Total tokens processed
    pub cost_usd: f64,    // Cost for this operation
    pub latency_ms: u64,  // Time taken
}

impl fmt::Display for EmbeddingModelInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} ({}d, ${:.4}/1M tokens, quality: {:.2})",
            self.display_name, self.dimensions, self.cost_per_1m_tokens, self.quality_score
        )
    }
}

#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    /// Generate embeddings for given texts
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResult, EmbeddingError>;

    /// Get model information
    fn model_info(&self) -> EmbeddingModelInfo;

    /// Check if provider is available (e.g., API key configured)
    async fn health_check(&self) -> Result<(), EmbeddingError> {
        Ok(())
    }
}

/// Registry of available embedding providers
pub struct ProviderRegistry {
    providers: Vec<Box<dyn EmbeddingProvider>>,
}

impl ProviderRegistry {
    pub fn new() -> Self {
        Self {
            providers: Vec::new(),
        }
    }

    pub fn register(&mut self, provider: Box<dyn EmbeddingProvider>) {
        self.providers.push(provider);
    }

    pub fn get_by_model(&self, model_id: &str) -> Option<&dyn EmbeddingProvider> {
        self.providers
            .iter()
            .find(|p| p.model_info().model_id == model_id)
            .map(|b| b.as_ref())
    }

    pub fn list_models(&self) -> Vec<EmbeddingModelInfo> {
        self.providers.iter().map(|p| p.model_info()).collect()
    }

    pub fn select_best(&self, criteria: &SelectionCriteria) -> Option<&dyn EmbeddingProvider> {
        let mut scored: Vec<_> = self
            .providers
            .iter()
            .map(|p| {
                let info = p.model_info();
                let score = self.score_provider(&info, criteria);
                (p.as_ref(), score)
            })
            .collect();

        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        scored.first().map(|(p, _)| *p)
    }

    fn score_provider(&self, info: &EmbeddingModelInfo, criteria: &SelectionCriteria) -> f32 {
        let mut score = 0.0;

        // Quality weight
        score += info.quality_score * criteria.quality_weight;

        // Cost weight (lower cost = higher score)
        let cost_score = 1.0 - (info.cost_per_1m_tokens / 100.0).min(1.0);
        score += cost_score * criteria.cost_weight;

        // Latency weight (local models = lower latency)
        let latency_score = if info.provider == "fastembed" {
            1.0
        } else {
            0.5
        };
        score += latency_score * criteria.latency_weight;

        // Dimension preference
        if let Some(target_dim) = criteria.target_dimensions {
            if info.dimensions == target_dim {
                score += 2.0; // Strong preference for exact match
            }
        }

        score
    }
}

impl Default for ProviderRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Debug)]
pub struct SelectionCriteria {
    pub quality_weight: f32, // 0.0-1.0
    pub cost_weight: f32,    // 0.0-1.0
    pub latency_weight: f32, // 0.0-1.0
    pub target_dimensions: Option<usize>,
    pub max_cost_per_1m: Option<f64>,
}

impl Default for SelectionCriteria {
    fn default() -> Self {
        Self {
            quality_weight: 0.5,
            cost_weight: 0.3,
            latency_weight: 0.2,
            target_dimensions: None,
            max_cost_per_1m: None,
        }
    }
}
