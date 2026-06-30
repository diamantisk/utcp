use crate::provider::InferenceProvider;
use crate::types::{
    AuthConfig, EndpointConfig, InferenceError, InferenceRequest, InferenceResponse,
    ResponseMetadata, StreamChunk, TokenUsage,
};
use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Instant;
use tracing::{debug, error};

const TOGETHER_API_URL: &str = "https://api.together.xyz/v1";

/// Together AI provider (OpenAI-compatible API)
pub struct TogetherAiProvider {
    config: EndpointConfig,
    client: Client,
    endpoint_url: String,
}

#[derive(Debug, Serialize)]
struct ChatCompletionRequest {
    model: String,
    messages: Vec<ChatMessage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ChatMessage {
    role: String,
    content: String,
}

#[derive(Debug, Deserialize)]
struct ChatCompletionResponse {
    id: String,
    choices: Vec<Choice>,
    usage: Option<Usage>,
}

#[derive(Debug, Deserialize)]
struct Choice {
    message: Option<ChatMessage>,
    delta: Option<Delta>,
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Delta {
    content: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Usage {
    prompt_tokens: u32,
    completion_tokens: u32,
    total_tokens: u32,
}

impl TogetherAiProvider {
    pub fn new(config: EndpointConfig) -> Result<Self, InferenceError> {
        let endpoint_url = config
            .endpoint_url
            .clone()
            .unwrap_or_else(|| TOGETHER_API_URL.to_string());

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

    fn auth_header(&self) -> Result<String, InferenceError> {
        match &self.config.auth {
            AuthConfig::ApiKey { key, .. } => Ok(format!("Bearer {}", key)),
            AuthConfig::Bearer { token } => Ok(format!("Bearer {}", token)),
            _ => Err(InferenceError::AuthFailed(
                "Together AI requires API key or bearer token".into(),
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

    fn parse_messages(
        &self,
        inputs: &serde_json::Value,
    ) -> Result<Vec<ChatMessage>, InferenceError> {
        // Support multiple input formats:
        // 1. String: convert to single user message
        // 2. Array of messages: [{"role": "user", "content": "..."}]
        // 3. Object with "messages" key: {"messages": [...]}

        if let Some(text) = inputs.as_str() {
            Ok(vec![ChatMessage {
                role: "user".to_string(),
                content: text.to_string(),
            }])
        } else if let Some(arr) = inputs.as_array() {
            arr.iter()
                .map(|msg| {
                    serde_json::from_value(msg.clone()).map_err(|e| {
                        InferenceError::InvalidInput(format!("Invalid message format: {}", e))
                    })
                })
                .collect()
        } else if let Some(obj) = inputs.as_object() {
            if let Some(messages) = obj.get("messages") {
                return self.parse_messages(messages);
            }
            Err(InferenceError::InvalidInput(
                "Object input must have 'messages' key".into(),
            ))
        } else {
            Err(InferenceError::InvalidInput(
                "Input must be string or array of messages".into(),
            ))
        }
    }

    fn merge_params(
        &self,
        request_params: Option<HashMap<String, serde_json::Value>>,
    ) -> HashMap<String, serde_json::Value> {
        let mut params = self.config.default_params.clone().unwrap_or_default();
        if let Some(req_params) = request_params {
            params.extend(req_params);
        }
        params
    }
}

#[async_trait]
impl InferenceProvider for TogetherAiProvider {
    fn name(&self) -> &str {
        &self.config.tool_name
    }

    async fn health_check(&self) -> Result<(), InferenceError> {
        debug!("Health check for Together AI");

        let auth_header = self.auth_header()?;

        // Check /models endpoint
        let url = format!("{}/models", self.endpoint_url);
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
        debug!("Together AI inference request");

        let auth_header = self.auth_header()?;

        // Parse messages
        let messages = self.parse_messages(&request.inputs)?;

        // Merge parameters
        let params = self.merge_params(request.parameters);

        // Build request
        let payload = ChatCompletionRequest {
            model: self.config.model.clone(),
            messages,
            max_tokens: params
                .get("max_tokens")
                .and_then(|v| v.as_u64())
                .map(|v| v as u32),
            temperature: params
                .get("temperature")
                .and_then(|v| v.as_f64())
                .map(|v| v as f32),
            top_p: params
                .get("top_p")
                .and_then(|v| v.as_f64())
                .map(|v| v as f32),
            stream: Some(false),
        };

        // Send request
        let url = format!("{}/chat/completions", self.endpoint_url);
        let response = self
            .client
            .post(&url)
            .header("Authorization", auth_header)
            .json(&payload)
            .send()
            .await
            .map_err(|e| InferenceError::RequestFailed(format!("Request failed: {}", e)))?;

        if !response.status().is_success() {
            return Err(self.parse_error(response).await);
        }

        let chat_response: ChatCompletionResponse = response.json().await.map_err(|e| {
            InferenceError::SerializationError(format!("Failed to parse response: {}", e))
        })?;

        let latency_ms = start.elapsed().as_millis() as u64;

        // Extract content
        let content = chat_response
            .choices
            .first()
            .and_then(|c| c.message.as_ref())
            .map(|m| m.content.clone())
            .unwrap_or_default();

        let tokens = chat_response.usage.map(|u| TokenUsage {
            prompt_tokens: Some(u.prompt_tokens),
            completion_tokens: Some(u.completion_tokens),
            total_tokens: u.total_tokens,
        });

        Ok(InferenceResponse {
            output: serde_json::json!({
                "text": content,
                "id": chat_response.id,
            }),
            metadata: ResponseMetadata {
                provider: "together_ai".to_string(),
                model: self.config.model.clone(),
                latency_ms,
                tokens,
                cost: None, // Could calculate based on token usage
            },
        })
    }

    async fn infer_stream(
        &self,
        request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError> {
        debug!("Together AI streaming inference request");

        let auth_header = self.auth_header()?;
        let messages = self.parse_messages(&request.inputs)?;
        let params = self.merge_params(request.parameters);

        let payload = ChatCompletionRequest {
            model: self.config.model.clone(),
            messages,
            max_tokens: params
                .get("max_tokens")
                .and_then(|v| v.as_u64())
                .map(|v| v as u32),
            temperature: params
                .get("temperature")
                .and_then(|v| v.as_f64())
                .map(|v| v as f32),
            top_p: params
                .get("top_p")
                .and_then(|v| v.as_f64())
                .map(|v| v as f32),
            stream: Some(true),
        };

        let url = format!("{}/chat/completions", self.endpoint_url);
        let response = self
            .client
            .post(&url)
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

        // Process SSE stream
        let byte_stream = response.bytes_stream();
        let mut buffer = String::new();

        let chunk_stream = byte_stream.map(move |result| match result {
            Ok(bytes) => {
                buffer.push_str(&String::from_utf8_lossy(&bytes));

                // Process complete lines
                let mut chunks = Vec::new();
                while let Some(line_end) = buffer.find('\n') {
                    let line = buffer[..line_end].trim().to_string();
                    buffer = buffer[line_end + 1..].to_string();

                    if line.starts_with("data: ") {
                        let data_str = line.trim_start_matches("data: ").trim();
                        if data_str == "[DONE]" {
                            chunks.push(Ok(StreamChunk {
                                data: serde_json::json!({"done": true}),
                                done: true,
                            }));
                        } else if let Ok(chunk_data) =
                            serde_json::from_str::<ChatCompletionResponse>(data_str)
                        {
                            if let Some(choice) = chunk_data.choices.first() {
                                if let Some(delta) = &choice.delta {
                                    if let Some(content) = &delta.content {
                                        chunks.push(Ok(StreamChunk {
                                            data: serde_json::json!({"text": content}),
                                            done: choice.finish_reason.is_some(),
                                        }));
                                    }
                                }
                            }
                        }
                    }
                }

                // Return first chunk if available
                if let Some(chunk) = chunks.into_iter().next() {
                    chunk
                } else {
                    Ok(StreamChunk {
                        data: serde_json::json!({}),
                        done: false,
                    })
                }
            }
            Err(e) => Err(InferenceError::RequestFailed(format!(
                "Stream error: {}",
                e
            ))),
        });

        Ok(Box::pin(chunk_stream))
    }

    async fn estimate_cost(&self, request: &InferenceRequest) -> Option<f64> {
        // Together AI pricing (approximate):
        // - Llama 3 8B: $0.20 per million tokens
        // - Llama 3 70B: $0.90 per million tokens
        // Would need token counting for accurate estimate
        None
    }
}
