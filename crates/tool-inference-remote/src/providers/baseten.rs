use crate::provider::InferenceProvider;
use crate::types::{
    AuthConfig, EndpointConfig, InferenceError, InferenceRequest, InferenceResponse,
    ResponseMetadata, StreamChunk,
};
use async_trait::async_trait;
use futures::stream::BoxStream;
use reqwest::{Client, Response};
use std::time::Instant;
use tracing::debug;

/// Baseten provider for ML model deployment
pub struct BasetenProvider {
    config: EndpointConfig,
    client: Client,
}

impl BasetenProvider {
    pub fn new(config: EndpointConfig) -> Result<Self, InferenceError> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_millis(config.timeout_ms))
            .build()
            .map_err(|e| {
                InferenceError::ProviderError(format!("Failed to build HTTP client: {}", e))
            })?;

        Ok(Self { config, client })
    }

    fn auth_header(&self) -> Result<String, InferenceError> {
        match &self.config.auth {
            AuthConfig::ApiKey { key, .. } => Ok(format!("Api-Key {}", key)),
            AuthConfig::Bearer { token } => Ok(format!("Bearer {}", token)),
            _ => Err(InferenceError::AuthFailed(
                "Baseten requires API key or bearer token".into(),
            )),
        }
    }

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
}

#[async_trait]
impl InferenceProvider for BasetenProvider {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    async fn health_check(&self) -> Result<(), InferenceError> {
        debug!("Health check for Baseten endpoint");

        // Baseten endpoints: https://model-<model-id>.api.baseten.co/production/predict
        let endpoint_url = self.config.endpoint_url.as_ref().ok_or_else(|| {
            InferenceError::ProviderError("endpoint_url required for Baseten".into())
        })?;

        let auth_header = self.auth_header()?;

        // Simple HEAD request to check endpoint
        let response = self
            .client
            .head(endpoint_url)
            .header("Authorization", auth_header)
            .send()
            .await
            .map_err(|e| InferenceError::RequestFailed(format!("Health check failed: {}", e)))?;

        if response.status().is_success() || response.status().as_u16() == 405 {
            Ok(())
        } else {
            Err(self.parse_error(response).await)
        }
    }

    async fn infer(&self, request: InferenceRequest) -> Result<InferenceResponse, InferenceError> {
        let start = Instant::now();
        debug!("Baseten inference request");

        let endpoint_url = self.config.endpoint_url.as_ref().ok_or_else(|| {
            InferenceError::ProviderError("endpoint_url required for Baseten".into())
        })?;

        let auth_header = self.auth_header()?;

        // Baseten expects a simple JSON payload
        let mut payload = serde_json::Map::new();
        payload.insert("inputs".to_string(), request.inputs);

        if let Some(params) = request.parameters {
            for (k, v) in params {
                payload.insert(k, v);
            }
        }

        // Merge default params
        if let Some(default_params) = &self.config.default_params {
            for (k, v) in default_params {
                payload.entry(k.clone()).or_insert(v.clone());
            }
        }

        let response = self
            .client
            .post(endpoint_url)
            .header("Authorization", auth_header)
            .json(&payload)
            .send()
            .await
            .map_err(|e| InferenceError::RequestFailed(format!("Request failed: {}", e)))?;

        if !response.status().is_success() {
            return Err(self.parse_error(response).await);
        }

        let response_body: serde_json::Value = response.json().await.map_err(|e| {
            InferenceError::SerializationError(format!("Failed to parse response: {}", e))
        })?;

        let latency_ms = start.elapsed().as_millis() as u64;

        Ok(InferenceResponse {
            output: response_body,
            metadata: ResponseMetadata {
                provider: "baseten".to_string(),
                model: self.config.model.clone(),
                latency_ms,
                tokens: None,
                cost: None,
            },
        })
    }

    async fn infer_stream(
        &self,
        _request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError> {
        // Baseten doesn't have standard streaming support
        // Would need model-specific implementation
        Err(InferenceError::ProviderError(
            "Streaming not yet implemented for Baseten".into(),
        ))
    }

    async fn estimate_cost(&self, _request: &InferenceRequest) -> Option<f64> {
        // Baseten pricing varies by model and compute tier
        None
    }
}
