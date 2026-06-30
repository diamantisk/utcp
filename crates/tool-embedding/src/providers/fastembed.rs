#[cfg(feature = "fastembed-provider")]
use super::*;
use fastembed::{EmbeddingModel, InitOptions, TextEmbedding};
use std::sync::Arc;
use std::time::Instant;

pub struct FastEmbedProvider {
    model: Arc<TextEmbedding>,
    model_info: EmbeddingModelInfo,
}

impl FastEmbedProvider {
    pub async fn new(model_name: Option<&str>) -> Result<Self, EmbeddingError> {
        let model_variant = match model_name {
            Some("all-MiniLM-L6-v2") | None => EmbeddingModel::AllMiniLML6V2,
            Some("bge-small-en-v1.5") => EmbeddingModel::BGESmallENV15,
            Some("bge-base-en-v1.5") => EmbeddingModel::BGEBaseENV15,
            Some(unknown) => {
                return Err(EmbeddingError::UnsupportedModel(unknown.to_string()));
            }
        };

        let dimensions = match model_variant {
            EmbeddingModel::AllMiniLML6V2 => 384,
            EmbeddingModel::BGESmallENV15 => 384,
            EmbeddingModel::BGEBaseENV15 => 768,
            _ => 384,
        };

        tracing::info!("Initializing FastEmbed model: {:?}", model_variant);

        let embedder = tokio::task::spawn_blocking(move || {
            TextEmbedding::try_new(InitOptions {
                model_name: model_variant,
                show_download_progress: true,
                ..Default::default()
            })
        })
        .await
        .map_err(|e| EmbeddingError::Provider(format!("Spawn error: {}", e)))?
        .map_err(|e| EmbeddingError::Provider(format!("Init error: {}", e)))?;

        let model_id = format!("fastembed:{}", model_name.unwrap_or("all-MiniLM-L6-v2"));

        Ok(Self {
            model: Arc::new(embedder),
            model_info: EmbeddingModelInfo {
                model_id: model_id.clone(),
                display_name: format!("FastEmbed {}", model_name.unwrap_or("All-MiniLM-L6-v2")),
                provider: "fastembed".to_string(),
                dimensions,
                max_tokens: 512,
                cost_per_1m_tokens: 0.0, // Free!
                quality_score: 0.75,     // Good quality for local model
            },
        })
    }
}

#[async_trait]
impl EmbeddingProvider for FastEmbedProvider {
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResult, EmbeddingError> {
        let start = Instant::now();
        let model = self.model.clone();
        let texts = request.texts.clone();

        tracing::debug!("Embedding {} texts with FastEmbed", texts.len());

        let embeddings = tokio::task::spawn_blocking(move || model.embed(texts, None))
            .await
            .map_err(|e| EmbeddingError::Provider(format!("Spawn error: {}", e)))?
            .map_err(|e| EmbeddingError::Provider(format!("Embed error: {}", e)))?;

        // Normalize if requested
        let embeddings = if request.normalize {
            embeddings
                .into_iter()
                .map(|vec| {
                    let norm = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
                    if norm > 0.0 {
                        vec.into_iter().map(|v| v / norm).collect()
                    } else {
                        vec
                    }
                })
                .collect()
        } else {
            embeddings
        };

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
        // Try to embed a simple text
        let test_result = self
            .embed(EmbeddingRequest {
                texts: vec!["test".to_string()],
                model_preference: None,
                normalize: true,
                truncate: false,
            })
            .await?;

        if test_result.embeddings.is_empty() {
            return Err(EmbeddingError::Provider(
                "Health check failed: no embeddings returned".into(),
            ));
        }

        Ok(())
    }
}
