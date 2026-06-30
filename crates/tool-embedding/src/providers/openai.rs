use super::*;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::time::Instant;

#[derive(Serialize)]
struct OpenAIEmbeddingRequest {
    input: Vec<String>,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    dimensions: Option<usize>,
}

#[derive(Deserialize)]
struct OpenAIEmbeddingResponse {
    data: Vec<EmbeddingData>,
    model: String,
    usage: Usage,
}

#[derive(Deserialize)]
struct EmbeddingData {
    embedding: Vec<f32>,
    index: usize,
}

#[derive(Deserialize)]
struct Usage {
    prompt_tokens: u32,
    total_tokens: u32,
}

pub struct OpenAIProvider {
    client: Client,
    api_key: String,
    model_info: EmbeddingModelInfo,
    model_name: String,
}

impl OpenAIProvider {
    pub fn new(api_key: String, model_name: Option<&str>) -> Result<Self, EmbeddingError> {
        let model = model_name.unwrap_or("text-embedding-3-small");

        let (dimensions, cost_per_1m, quality_score) = match model {
            "text-embedding-3-small" => (1536, 0.02, 0.85),
            "text-embedding-3-large" => (3072, 0.13, 0.95),
            "text-embedding-ada-002" => (1536, 0.10, 0.80),
            _ => return Err(EmbeddingError::UnsupportedModel(model.to_string())),
        };

        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| {
                EmbeddingError::Provider(format!("Failed to create HTTP client: {}", e))
            })?;

        Ok(Self {
            client,
            api_key,
            model_name: model.to_string(),
            model_info: EmbeddingModelInfo {
                model_id: format!("openai:{}", model),
                display_name: format!("OpenAI {}", model),
                provider: "openai".to_string(),
                dimensions,
                max_tokens: 8191,
                cost_per_1m_tokens: cost_per_1m,
                quality_score,
            },
        })
    }

    pub fn from_env(model_name: Option<&str>) -> Result<Self, EmbeddingError> {
        let api_key = std::env::var("OPENAI_API_KEY")
            .map_err(|_| EmbeddingError::Provider("OPENAI_API_KEY not set".into()))?;
        Self::new(api_key, model_name)
    }
}

#[async_trait]
impl EmbeddingProvider for OpenAIProvider {
    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResult, EmbeddingError> {
        let start = Instant::now();

        tracing::debug!(
            "Embedding {} texts with OpenAI {}",
            request.texts.len(),
            self.model_name
        );

        let api_request = OpenAIEmbeddingRequest {
            input: request.texts.clone(),
            model: self.model_name.clone(),
            dimensions: None, // Let OpenAI use default dimensions
        };

        let response = self
            .client
            .post("https://api.openai.com/v1/embeddings")
            .header("Authorization", format!("Bearer {}", self.api_key))
            .header("Content-Type", "application/json")
            .json(&api_request)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    EmbeddingError::Provider("Request timeout".into())
                } else if e.is_connect() {
                    EmbeddingError::Provider("Connection error".into())
                } else {
                    EmbeddingError::Provider(format!("HTTP error: {}", e))
                }
            })?;

        let status = response.status();
        if !status.is_success() {
            let error_text = response.text().await.unwrap_or_default();

            if status == 429 {
                return Err(EmbeddingError::RateLimit);
            }

            return Err(EmbeddingError::Api(format!(
                "OpenAI API error {}: {}",
                status, error_text
            )));
        }

        let api_response: OpenAIEmbeddingResponse = response
            .json()
            .await
            .map_err(|e| EmbeddingError::Provider(format!("Failed to parse response: {}", e)))?;

        // Sort by index to maintain order
        let mut embeddings_with_index: Vec<_> = api_response
            .data
            .into_iter()
            .map(|d| (d.index, d.embedding))
            .collect();
        embeddings_with_index.sort_by_key(|(idx, _)| *idx);
        let embeddings: Vec<Vec<f32>> = embeddings_with_index
            .into_iter()
            .map(|(_, emb)| emb)
            .collect();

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
        let tokens = api_response.usage.total_tokens;
        let cost = (tokens as f64 / 1_000_000.0) * self.model_info.cost_per_1m_tokens;

        Ok(EmbeddingResult {
            embeddings,
            model_used: self.model_info.model_id.clone(),
            dimensions: self.model_info.dimensions,
            tokens_used: tokens,
            cost_usd: cost,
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
                texts: vec!["health check".to_string()],
                model_preference: None,
                normalize: false,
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
