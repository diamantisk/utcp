use super::*;
use std::time::Instant;

/// Fallback hash-based embedding provider (not semantic, but fast and free)
/// Useful for exact keyword matching, duplicate detection, but NOT semantic similarity
pub struct HashEmbeddingProvider {
    dimensions: usize,
    model_info: EmbeddingModelInfo,
}

impl HashEmbeddingProvider {
    pub fn new(dimensions: Option<usize>) -> Self {
        let dim = dimensions.unwrap_or(384);

        Self {
            dimensions: dim,
            model_info: EmbeddingModelInfo {
                model_id: format!("hash:fxhash-{}d", dim),
                display_name: format!("Hash-based ({}d)", dim),
                provider: "hash".to_string(),
                dimensions: dim,
                max_tokens: usize::MAX,
                cost_per_1m_tokens: 0.0,
                quality_score: 0.3, // Low quality - not semantic!
            },
        }
    }

    fn embed_text(&self, text: &str) -> Vec<f32> {
        let dim = self.dimensions;
        let mut vec = vec![0f32; dim];

        if text.is_empty() {
            return vec;
        }

        // Hash each word and accumulate in the vector
        for (idx, token) in text.split_whitespace().enumerate() {
            let mut hash = fxhash::hash64(token.as_bytes());
            // Mix in position to preserve some ordering information
            hash ^= (idx as u64).wrapping_mul(0x9e3779b97f4a7c15);

            let slot = (hash as usize) % dim;
            let sign = if hash & 1 == 0 { 1f32 } else { -1f32 };
            vec[slot] += sign * 1.0;
        }

        // Normalize
        let norm = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
        if norm > 0.0 {
            for v in vec.iter_mut() {
                *v /= norm;
            }
        }

        vec
    }
}

#[async_trait]
impl EmbeddingProvider for HashEmbeddingProvider {
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResult, EmbeddingError> {
        let start = Instant::now();

        let embeddings: Vec<Vec<f32>> = request
            .texts
            .iter()
            .map(|text| self.embed_text(text))
            .collect();

        let latency = start.elapsed().as_millis() as u64;

        // Estimate tokens (rough approximation)
        let tokens_used = request
            .texts
            .iter()
            .map(|t| (t.split_whitespace().count() as f32 * 1.3) as u32)
            .sum();

        Ok(EmbeddingResult {
            embeddings,
            model_used: self.model_info.model_id.clone(),
            dimensions: self.model_info.dimensions,
            tokens_used,
            cost_usd: 0.0,
            latency_ms: latency,
        })
    }

    fn model_info(&self) -> EmbeddingModelInfo {
        self.model_info.clone()
    }

    async fn health_check(&self) -> Result<(), EmbeddingError> {
        Ok(())
    }
}
