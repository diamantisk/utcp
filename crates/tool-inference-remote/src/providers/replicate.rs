use crate::provider::InferenceProvider;
use crate::types::{
    AuthConfig, EndpointConfig, InferenceError, InferenceRequest, InferenceResponse,
    ResponseMetadata, StreamChunk,
};
use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Instant;
use tokio::time::{sleep, Duration};
use tracing::{debug, warn};

const REPLICATE_API_URL: &str = "https://api.replicate.com/v1";
const POLL_INTERVAL_MS: u64 = 500;
const MAX_POLL_ATTEMPTS: u32 = 120; // 60 seconds max

/// Replicate provider
pub struct ReplicateProvider {
    config: EndpointConfig,
    client: Client,
}

#[derive(Debug, Serialize)]
struct CreatePredictionRequest {
    version: Option<String>,
    input: serde_json::Value,
    stream: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct Prediction {
    id: String,
    status: String,
    output: Option<serde_json::Value>,
    error: Option<String>,
    logs: Option<String>,
    metrics: Option<PredictionMetrics>,
}

#[derive(Debug, Deserialize)]
struct PredictionMetrics {
    predict_time: Option<f64>,
}

impl ReplicateProvider {
    pub fn new(config: EndpointConfig) -> Result<Self, InferenceError> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_millis(config.timeout_ms))
            .build()
            .map_err(|e| {
                InferenceError::ProviderError(format!("Failed to build HTTP client: {}", e))
            })?;

        Ok(Self { config, client })
    }

    /// Build authorization header
    fn auth_header(&self) -> Result<String, InferenceError> {
        match &self.config.auth {
            AuthConfig::ApiKey { key, .. } => Ok(format!("Token {}", key)),
            AuthConfig::Bearer { token } => Ok(format!("Bearer {}", token)),
            _ => Err(InferenceError::AuthFailed(
                "Replicate requires API key or bearer token".into(),
            )),
        }
    }

    /// Parse Replicate error response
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

    /// Create a prediction
    async fn create_prediction(
        &self,
        request: InferenceRequest,
    ) -> Result<Prediction, InferenceError> {
        let auth_header = self.auth_header()?;

        // Merge parameters with inputs
        let mut input = request.inputs.clone();
        if let Some(params) = request.parameters {
            if let Some(input_obj) = input.as_object_mut() {
                for (k, v) in params {
                    input_obj.insert(k, v);
                }
            }
        }

        // Merge default parameters
        if let Some(default_params) = &self.config.default_params {
            if let Some(input_obj) = input.as_object_mut() {
                for (k, v) in default_params {
                    input_obj.entry(k.clone()).or_insert(v.clone());
                }
            }
        }

        let payload = CreatePredictionRequest {
            version: None, // Use model identifier directly
            input,
            stream: Some(request.stream),
        };

        // POST /v1/models/{owner}/{name}/predictions
        let url = format!(
            "{}/models/{}/predictions",
            REPLICATE_API_URL, self.config.model
        );

        debug!("Creating Replicate prediction: {}", url);

        let response = self
            .client
            .post(&url)
            .header("Authorization", auth_header)
            .json(&payload)
            .send()
            .await
            .map_err(|e| {
                InferenceError::RequestFailed(format!("Failed to create prediction: {}", e))
            })?;

        if !response.status().is_success() {
            return Err(self.parse_error(response).await);
        }

        let prediction: Prediction = response.json().await.map_err(|e| {
            InferenceError::SerializationError(format!("Failed to parse prediction: {}", e))
        })?;

        Ok(prediction)
    }

    /// Poll for prediction result
    async fn poll_prediction(&self, prediction_id: &str) -> Result<Prediction, InferenceError> {
        let auth_header = self.auth_header()?;
        let url = format!("{}/predictions/{}", REPLICATE_API_URL, prediction_id);

        for attempt in 0..MAX_POLL_ATTEMPTS {
            debug!(
                "Polling prediction {} (attempt {})",
                prediction_id,
                attempt + 1
            );

            let response = self
                .client
                .get(&url)
                .header("Authorization", auth_header.clone())
                .send()
                .await
                .map_err(|e| {
                    InferenceError::RequestFailed(format!("Failed to poll prediction: {}", e))
                })?;

            if !response.status().is_success() {
                return Err(self.parse_error(response).await);
            }

            let prediction: Prediction = response.json().await.map_err(|e| {
                InferenceError::SerializationError(format!("Failed to parse prediction: {}", e))
            })?;

            match prediction.status.as_str() {
                "succeeded" => return Ok(prediction),
                "failed" | "canceled" => {
                    let error_msg = prediction
                        .error
                        .unwrap_or_else(|| "Unknown error".to_string());
                    return Err(InferenceError::ProviderError(format!(
                        "Prediction failed: {}",
                        error_msg
                    )));
                }
                "starting" | "processing" => {
                    // Continue polling
                    sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
                }
                status => {
                    warn!("Unexpected prediction status: {}", status);
                    sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
                }
            }
        }

        Err(InferenceError::Timeout(format!(
            "Prediction {} did not complete within {}s",
            prediction_id,
            (MAX_POLL_ATTEMPTS as u64 * POLL_INTERVAL_MS) / 1000
        )))
    }
}

#[async_trait]
impl InferenceProvider for ReplicateProvider {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    async fn health_check(&self) -> Result<(), InferenceError> {
        debug!("Health check for Replicate model: {}", self.config.model);

        let auth_header = self.auth_header()?;

        // Check if model exists
        let url = format!("{}/models/{}", REPLICATE_API_URL, self.config.model);

        let response = self
            .client
            .get(&url)
            .header("Authorization", auth_header)
            .send()
            .await
            .map_err(|e| InferenceError::RequestFailed(format!("Health check failed: {}", e)))?;

        if response.status().is_success() {
            Ok(())
        } else {
            Err(self.parse_error(response).await)
        }
    }

    async fn infer(&self, request: InferenceRequest) -> Result<InferenceResponse, InferenceError> {
        let start = Instant::now();

        // Create prediction
        let prediction = self.create_prediction(request).await?;

        // Poll for result
        let final_prediction = self.poll_prediction(&prediction.id).await?;

        let latency_ms = start.elapsed().as_millis() as u64;

        let output = final_prediction.output.unwrap_or(serde_json::Value::Null);

        Ok(InferenceResponse {
            output,
            metadata: ResponseMetadata {
                provider: "replicate".to_string(),
                model: self.config.model.clone(),
                latency_ms,
                tokens: None,
                cost: None, // Replicate charges per second of compute time
            },
        })
    }

    async fn infer_stream(
        &self,
        request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError> {
        // Replicate streaming uses Server-Sent Events
        // For simplicity, we'll create prediction and poll incrementally
        // Full SSE support would require more complex stream handling

        let start = Instant::now();
        let prediction = self.create_prediction(request).await?;

        // Create polling stream
        let auth_header = self.auth_header()?;
        let client = self.client.clone();
        let prediction_id = prediction.id.clone();

        let stream = futures::stream::unfold(
            (client, auth_header, prediction_id, 0u32, false),
            move |(client, auth_header, prediction_id, attempt, mut done)| async move {
                if done || attempt >= MAX_POLL_ATTEMPTS {
                    return None;
                }

                sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;

                let url = format!("{}/predictions/{}", REPLICATE_API_URL, prediction_id);

                let response = match client
                    .get(&url)
                    .header("Authorization", &auth_header)
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        return Some((
                            Err(InferenceError::RequestFailed(format!("Poll failed: {}", e))),
                            (client, auth_header, prediction_id, attempt + 1, true),
                        ));
                    }
                };

                let prediction: Prediction = match response.json().await {
                    Ok(p) => p,
                    Err(e) => {
                        return Some((
                            Err(InferenceError::SerializationError(format!(
                                "Parse failed: {}",
                                e
                            ))),
                            (client, auth_header, prediction_id, attempt + 1, true),
                        ));
                    }
                };

                match prediction.status.as_str() {
                    "succeeded" => {
                        done = true;
                        let output = prediction.output.unwrap_or(serde_json::Value::Null);
                        Some((
                            Ok(StreamChunk {
                                data: output,
                                done: true,
                            }),
                            (client, auth_header, prediction_id, attempt + 1, done),
                        ))
                    }
                    "failed" | "canceled" => {
                        done = true;
                        let error_msg = prediction
                            .error
                            .unwrap_or_else(|| "Unknown error".to_string());
                        Some((
                            Err(InferenceError::ProviderError(format!(
                                "Prediction failed: {}",
                                error_msg
                            ))),
                            (client, auth_header, prediction_id, attempt + 1, done),
                        ))
                    }
                    _ => {
                        // Return partial result if available
                        if let Some(output) = prediction.output {
                            Some((
                                Ok(StreamChunk {
                                    data: output,
                                    done: false,
                                }),
                                (client, auth_header, prediction_id, attempt + 1, done),
                            ))
                        } else {
                            // Continue polling without emitting chunk
                            Some((
                                Ok(StreamChunk {
                                    data: serde_json::json!({"status": prediction.status}),
                                    done: false,
                                }),
                                (client, auth_header, prediction_id, attempt + 1, done),
                            ))
                        }
                    }
                }
            },
        );

        Ok(Box::pin(stream))
    }
}
