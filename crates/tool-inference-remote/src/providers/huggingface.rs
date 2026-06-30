use crate::provider::InferenceProvider;
use crate::types::{
    AuthConfig, EndpointConfig, InferenceError, InferenceRequest, InferenceResponse,
    ResponseMetadata, StreamChunk, TokenUsage,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Instant;
use tracing::{debug, error, warn};

const HF_INFERENCE_API_URL: &str = "https://api-inference.huggingface.co/models";

/// Hugging Face Inference Endpoints provider
pub struct HuggingFaceProvider {
    config: EndpointConfig,
    client: Client,
    endpoint_url: String,
}

impl HuggingFaceProvider {
    pub fn new(config: EndpointConfig) -> Result<Self, InferenceError> {
        // Build endpoint URL
        let endpoint_url = if let Some(custom_url) = &config.endpoint_url {
            custom_url.clone()
        } else {
            format!("{}/{}", HF_INFERENCE_API_URL, config.model)
        };

        // Build HTTP client with timeout
        let client = Client::builder()
            .timeout(std::time::Duration::from_millis(config.timeout_ms))
            .build()
            .map_err(|e| {
                InferenceError::ProviderError(format!("Failed to build HTTP client: {}", e))
            })?;

        Ok(Self {
            config,
            client,
            endpoint_url,
        })
    }

    /// Build authorization header
    fn auth_header(&self) -> Result<String, InferenceError> {
        match &self.config.auth {
            AuthConfig::ApiKey { key, .. } => Ok(format!("Bearer {}", key)),
            AuthConfig::Bearer { token } => Ok(format!("Bearer {}", token)),
            _ => Err(InferenceError::AuthFailed(
                "Hugging Face requires API key or bearer token".into(),
            )),
        }
    }

    /// Parse HF error response
    async fn parse_error(&self, response: Response) -> InferenceError {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();

        if status.as_u16() == 429 {
            InferenceError::RateLimitExceeded(body)
        } else if status.as_u16() == 401 || status.as_u16() == 403 {
            InferenceError::AuthFailed(body)
        } else if status.as_u16() == 404 {
            InferenceError::ModelNotFound(body)
        } else {
            InferenceError::ProviderError(format!("HTTP {}: {}", status.as_u16(), body))
        }
    }

    /// Merge default parameters with request parameters
    fn merge_parameters(
        &self,
        request_params: Option<HashMap<String, serde_json::Value>>,
    ) -> serde_json::Value {
        let mut params = self.config.default_params.clone().unwrap_or_default();
        if let Some(req_params) = request_params {
            params.extend(req_params);
        }
        serde_json::to_value(params).unwrap_or(serde_json::Value::Null)
    }
}

#[async_trait]
impl InferenceProvider for HuggingFaceProvider {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    async fn health_check(&self) -> Result<(), InferenceError> {
        debug!("Health check for {}", self.endpoint_url);

        let auth_header = self.auth_header()?;

        let response = self
            .client
            .get(&self.endpoint_url)
            .header("Authorization", auth_header)
            .send()
            .await
            .map_err(|e| InferenceError::RequestFailed(format!("Health check failed: {}", e)))?;

        if response.status().is_success() || response.status().as_u16() == 405 {
            // 405 = Method Not Allowed is OK (GET not supported, but endpoint exists)
            Ok(())
        } else {
            Err(self.parse_error(response).await)
        }
    }

    async fn infer(&self, request: InferenceRequest) -> Result<InferenceResponse, InferenceError> {
        let start = Instant::now();
        debug!(
            "Inference request to {}: {:?}",
            self.endpoint_url, request.inputs
        );

        let auth_header = self.auth_header()?;

        // Build request payload
        let mut payload = serde_json::Map::new();
        payload.insert("inputs".to_string(), request.inputs);

        let parameters = self.merge_parameters(request.parameters);
        if !parameters.is_null() {
            payload.insert("parameters".to_string(), parameters);
        }

        // Send request
        let response = self
            .client
            .post(&self.endpoint_url)
            .header("Authorization", auth_header)
            .json(&payload)
            .send()
            .await
            .map_err(|e| InferenceError::RequestFailed(format!("Request failed: {}", e)))?;

        // Handle response
        if !response.status().is_success() {
            return Err(self.parse_error(response).await);
        }

        let response_body: serde_json::Value = response.json().await.map_err(|e| {
            InferenceError::SerializationError(format!("Failed to parse response: {}", e))
        })?;

        let latency_ms = start.elapsed().as_millis() as u64;

        debug!("Inference response received in {}ms", latency_ms);

        Ok(InferenceResponse {
            output: response_body,
            metadata: ResponseMetadata {
                provider: "huggingface".to_string(),
                model: self.config.model.clone(),
                latency_ms,
                tokens: None, // HF doesn't always return token counts
                cost: None,   // Would need pricing table
            },
        })
    }

    async fn infer_stream(
        &self,
        request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError> {
        debug!("Streaming inference request to {}", self.endpoint_url);

        let auth_header = self.auth_header()?;

        // Build request payload with stream: true
        let mut payload = serde_json::Map::new();
        payload.insert("inputs".to_string(), request.inputs);

        let mut parameters = self.merge_parameters(request.parameters);
        if let Some(params_obj) = parameters.as_object_mut() {
            params_obj.insert("stream".to_string(), serde_json::Value::Bool(true));
        }
        payload.insert("parameters".to_string(), parameters);

        // Send request
        let response = self
            .client
            .post(&self.endpoint_url)
            .header("Authorization", auth_header)
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                InferenceError::RequestFailed(format!("Streaming request failed: {}", e))
            })?;

        if !response.status().is_success() {
            return Err(self.parse_error(response).await);
        }

        // Convert byte stream to chunk stream
        let byte_stream = response.bytes_stream();

        let chunk_stream = byte_stream.map(|result| {
            match result {
                Ok(bytes) => {
                    // HF streaming format: Server-Sent Events (SSE)
                    // data: {"token": {"text": "hello"}, "generated_text": null}
                    let text = String::from_utf8_lossy(&bytes);

                    for line in text.lines() {
                        if line.starts_with("data:") {
                            let json_str = line.trim_start_matches("data:").trim();
                            if let Ok(data) = serde_json::from_str::<serde_json::Value>(json_str) {
                                let done = data
                                    .get("generated_text")
                                    .map(|v| !v.is_null())
                                    .unwrap_or(false);
                                return Ok(StreamChunk { data, done });
                            }
                        }
                    }

                    // Fallback: treat as single chunk
                    let data: serde_json::Value = serde_json::from_slice(&bytes)
                        .unwrap_or_else(|_| serde_json::json!({"text": text}));
                    Ok(StreamChunk { data, done: false })
                }
                Err(e) => Err(InferenceError::RequestFailed(format!(
                    "Stream error: {}",
                    e
                ))),
            }
        });

        Ok(Box::pin(chunk_stream))
    }

    async fn estimate_cost(&self, request: &InferenceRequest) -> Option<f64> {
        // HF Inference Endpoints pricing varies by model/endpoint
        // Could implement token-based pricing estimation here
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_auth_header() {
        let config = EndpointConfig {
            tool_name: "test".into(),
            description: "test".into(),
            provider: crate::types::ProviderType::HuggingFace,
            model: "gpt2".into(),
            endpoint_url: None,
            auth: AuthConfig::ApiKey {
                key: "hf_test123".into(),
                header_name: None,
            },
            task_type: "text-generation".into(),
            timeout_ms: 30000,
            max_retries: 3,
            circuit_breaker: Default::default(),
            utcp: crate::types::UtcpMetadata {
                tags: vec![],
                categories: vec![],
                use_cases: vec![],
                avg_latency_ms: 100,
                cost_per_call: 0.0,
                queue_capacity: None,
                max_concurrency: None,
            },
            default_params: None,
        };

        let provider = HuggingFaceProvider::new(config).unwrap();
        assert_eq!(provider.auth_header().unwrap(), "Bearer hf_test123");
    }
}
