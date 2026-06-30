use crate::provider::InferenceProvider;
use crate::types::{
    AuthConfig, EndpointConfig, InferenceError, InferenceRequest, InferenceResponse,
    ResponseMetadata, StreamChunk,
};
use async_trait::async_trait;
use futures::stream::BoxStream;
use reqwest::{Client, Response};
use std::time::Instant;
use tracing::{debug, warn};

/// Google Vertex AI Prediction API provider
///
/// Note: This is a simplified implementation using HTTP requests.
/// For production use with service account authentication, consider using the Google Cloud SDK.
pub struct GoogleVertexAiProvider {
    config: EndpointConfig,
    client: Client,
}

impl GoogleVertexAiProvider {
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
            AuthConfig::GoogleServiceAccount { credentials_file } => {
                warn!(
                    "Google service account OAuth2 not fully implemented. Using credentials file path: {}",
                    credentials_file
                );
                // In production, would need to:
                // 1. Read service account JSON
                // 2. Create JWT
                // 3. Exchange for OAuth2 access token
                // 4. Use token in Authorization header
                Err(InferenceError::AuthFailed(
                    "Google service account auth requires OAuth2 implementation".into(),
                ))
            }
            AuthConfig::ApiKey { key, .. } => Ok(format!("Bearer {}", key)),
            AuthConfig::Bearer { token } => Ok(format!("Bearer {}", token)),
            _ => Err(InferenceError::AuthFailed(
                "Google Vertex AI requires service account or API key".into(),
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
impl InferenceProvider for GoogleVertexAiProvider {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    async fn health_check(&self) -> Result<(), InferenceError> {
        debug!("Health check for Google Vertex AI endpoint");

        // Vertex AI endpoint format:
        // https://<region>-aiplatform.googleapis.com/v1/projects/<project>/locations/<region>/endpoints/<endpoint-id>:predict
        let endpoint_url = self.config.endpoint_url.as_ref().ok_or_else(|| {
            InferenceError::ProviderError("endpoint_url required for Google Vertex AI".into())
        })?;

        let auth_header = self.auth_header()?;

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
        debug!("Google Vertex AI inference request");

        let endpoint_url = self.config.endpoint_url.as_ref().ok_or_else(|| {
            InferenceError::ProviderError("endpoint_url required for Google Vertex AI".into())
        })?;

        let auth_header = self.auth_header()?;

        // Vertex AI expects "instances" array
        let mut payload = serde_json::Map::new();

        // Convert inputs to instances array
        let instances = if request.inputs.is_array() {
            request.inputs.clone()
        } else {
            serde_json::json!([request.inputs])
        };

        payload.insert("instances".to_string(), instances);

        // Add parameters if present
        if let Some(params) = request.parameters {
            let params_value = serde_json::to_value(params).unwrap_or(serde_json::Value::Null);
            payload.insert("parameters".to_string(), params_value);
        }

        // Merge default params
        if let Some(default_params) = &self.config.default_params {
            if let Some(params_obj) = payload.get_mut("parameters") {
                if let Some(params_map) = params_obj.as_object_mut() {
                    for (k, v) in default_params {
                        params_map.entry(k.clone()).or_insert(v.clone());
                    }
                }
            } else {
                payload.insert(
                    "parameters".to_string(),
                    serde_json::to_value(default_params).unwrap_or(serde_json::Value::Null),
                );
            }
        }

        let response = self
            .client
            .post(endpoint_url)
            .header("Authorization", auth_header)
            .header("Content-Type", "application/json")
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

        // Vertex AI returns "predictions" array
        let output = response_body
            .get("predictions")
            .cloned()
            .unwrap_or(response_body);

        Ok(InferenceResponse {
            output,
            metadata: ResponseMetadata {
                provider: "google_vertex_ai".to_string(),
                model: self.config.model.clone(),
                latency_ms,
                tokens: None,
                cost: None, // Vertex AI charged per prediction + compute time
            },
        })
    }

    async fn infer_stream(
        &self,
        _request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError> {
        // Vertex AI streaming requires StreamingPredict API
        // Not implemented in this simplified HTTP version
        Err(InferenceError::ProviderError(
            "Streaming not yet implemented for Google Vertex AI (requires gRPC)".into(),
        ))
    }

    async fn estimate_cost(&self, _request: &InferenceRequest) -> Option<f64> {
        // Vertex AI: charged per prediction + node-hour for deployed models
        // Varies by machine type (e.g., n1-standard-4: $0.19/hour)
        None
    }
}
