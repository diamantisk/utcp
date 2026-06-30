use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum InferenceError {
    #[error("HTTP request failed: {0}")]
    RequestFailed(String),

    #[error("Authentication failed: {0}")]
    AuthFailed(String),

    #[error("Rate limit exceeded: {0}")]
    RateLimitExceeded(String),

    #[error("Model not found: {0}")]
    ModelNotFound(String),

    #[error("Invalid input: {0}")]
    InvalidInput(String),

    #[error("Provider error: {0}")]
    ProviderError(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Circuit breaker open")]
    CircuitBreakerOpen,

    #[error("Serialization error: {0}")]
    SerializationError(String),
}

/// Provider type enumeration
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderType {
    HuggingFace,
    Replicate,
    AwsSageMaker,
    GoogleVertexAi,
    AzureMl,
    NvidiaNim,
    TogetherAi,
    Baseten,
    OctoAi,
    Databricks,
}

/// Authentication configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthConfig {
    ApiKey {
        key: String,
        header_name: Option<String>, // Default: "Authorization"
    },
    Bearer {
        token: String,
    },
    AwsIam {
        access_key_id: String,
        secret_access_key: String,
        region: String,
    },
    GoogleServiceAccount {
        credentials_file: String,
    },
    AzureKey {
        api_key: String,
        endpoint: String,
    },
}

/// Endpoint configuration loaded from YAML
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointConfig {
    /// UTCP tool name (e.g., "hf.inference.llama3-70b.v1")
    pub tool_name: String,

    /// Human-readable description
    pub description: String,

    /// Provider type
    pub provider: ProviderType,

    /// Model identifier (provider-specific)
    pub model: String,

    /// Endpoint URL (for custom endpoints)
    pub endpoint_url: Option<String>,

    /// Authentication configuration
    pub auth: AuthConfig,

    /// Task type (e.g., "text-generation", "text-classification", "image-classification")
    pub task_type: String,

    /// Request timeout in milliseconds
    pub timeout_ms: u64,

    /// Max retries on transient failures
    pub max_retries: u32,

    /// Circuit breaker configuration
    pub circuit_breaker: CircuitBreakerConfig,

    /// UTCP metadata
    pub utcp: UtcpMetadata,

    /// Provider-specific parameters (merged with request parameters)
    pub default_params: Option<HashMap<String, serde_json::Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitBreakerConfig {
    /// Failure threshold (number of consecutive failures)
    pub failure_threshold: u32,

    /// Success threshold to close circuit
    pub success_threshold: u32,

    /// Timeout before attempting to close circuit (seconds)
    pub timeout_secs: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            success_threshold: 2,
            timeout_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtcpMetadata {
    pub tags: Vec<String>,
    pub categories: Vec<String>,
    pub use_cases: Vec<String>,
    pub avg_latency_ms: u64,
    pub cost_per_call: f64,
    pub queue_capacity: Option<u32>,
    pub max_concurrency: Option<u32>,
}

/// Inference request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferenceRequest {
    /// Input data (provider-specific format)
    pub inputs: serde_json::Value,

    /// Optional parameters (merged with default_params)
    pub parameters: Option<HashMap<String, serde_json::Value>>,

    /// Whether to stream results
    pub stream: bool,
}

/// Inference response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InferenceResponse {
    /// Output data (provider-specific format)
    pub output: serde_json::Value,

    /// Metadata (latency, model version, etc.)
    pub metadata: ResponseMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResponseMetadata {
    /// Provider name
    pub provider: String,

    /// Model used
    pub model: String,

    /// Latency in milliseconds
    pub latency_ms: u64,

    /// Token usage (if applicable)
    pub tokens: Option<TokenUsage>,

    /// Cost (if tracked)
    pub cost: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenUsage {
    pub prompt_tokens: Option<u32>,
    pub completion_tokens: Option<u32>,
    pub total_tokens: u32,
}

/// Streaming chunk
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamChunk {
    /// Partial output
    pub data: serde_json::Value,

    /// Whether this is the final chunk
    pub done: bool,
}
