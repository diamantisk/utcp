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

/// AWS SageMaker Real-time Inference provider
///
/// Note: This is a simplified implementation using HTTP requests.
/// For production use with AWS IAM authentication, consider using the AWS SDK for Rust.
pub struct AwsSageMakerProvider {
    config: EndpointConfig,
    client: Client,
}

impl AwsSageMakerProvider {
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
            AuthConfig::AwsIam { access_key_id, .. } => {
                warn!("AWS IAM signature not fully implemented. Using access key as bearer token for custom endpoints.");
                Ok(format!("Bearer {}", access_key_id))
            }
            AuthConfig::ApiKey { key, .. } => Ok(format!("Bearer {}", key)),
            AuthConfig::Bearer { token } => Ok(format!("Bearer {}", token)),
            _ => Err(InferenceError::AuthFailed(
                "AWS SageMaker requires IAM credentials or API key for custom endpoints".into(),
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
impl InferenceProvider for AwsSageMakerProvider {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    async fn health_check(&self) -> Result<(), InferenceError> {
        debug!("Health check for AWS SageMaker endpoint");

        // SageMaker endpoint format: https://runtime.sagemaker.<region>.amazonaws.com/endpoints/<endpoint-name>/invocations
        let endpoint_url = self.config.endpoint_url.as_ref().ok_or_else(|| {
            InferenceError::ProviderError("endpoint_url required for AWS SageMaker".into())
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
        debug!("AWS SageMaker inference request");

        let endpoint_url = self.config.endpoint_url.as_ref().ok_or_else(|| {
            InferenceError::ProviderError("endpoint_url required for AWS SageMaker".into())
        })?;

        let auth_header = self.auth_header()?;

        // SageMaker expects JSON payload (format depends on deployed model)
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

        Ok(InferenceResponse {
            output: response_body,
            metadata: ResponseMetadata {
                provider: "aws_sagemaker".to_string(),
                model: self.config.model.clone(),
                latency_ms,
                tokens: None,
                cost: None, // SageMaker charged per instance-hour
            },
        })
    }

    async fn infer_stream(
        &self,
        _request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError> {
        // SageMaker streaming requires InvokeEndpointWithResponseStream API
        // Not implemented in this simplified HTTP version
        Err(InferenceError::ProviderError(
            "Streaming not yet implemented for AWS SageMaker (requires AWS SDK)".into(),
        ))
    }

    async fn estimate_cost(&self, _request: &InferenceRequest) -> Option<f64> {
        // SageMaker: charged per instance-hour (e.g., ml.g4dn.xlarge: $0.736/hour)
        // Would need instance type and expected runtime
        None
    }
}
