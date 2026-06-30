use ort::{Session, SessionBuilder};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;
use tokenizers::Tokenizer;
use tracing::{debug, info};

#[derive(Error, Debug)]
pub enum ModelError {
    #[error("Failed to load model: {0}")]
    LoadError(String),

    #[error("Inference failed: {0}")]
    InferenceError(String),

    #[error("Tokenization failed: {0}")]
    TokenizationError(String),

    #[error("Invalid configuration: {0}")]
    ConfigError(String),

    #[error("Unsupported model format: {0}")]
    UnsupportedFormat(String),

    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("ONNX error: {0}")]
    OnnxError(#[from] ort::Error),

    #[error("YAML error: {0}")]
    YamlError(#[from] serde_yaml::Error),
}

pub type Result<T> = std::result::Result<T, ModelError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelConfig {
    /// Tool name (e.g., "sentiment.analyze.v1")
    pub tool_name: String,

    /// Tool description
    pub description: String,

    /// Model configuration
    pub model: ModelFileConfig,

    /// Model type
    #[serde(rename = "type")]
    pub model_type: ModelType,

    /// Output labels (for classification)
    #[serde(default)]
    pub labels: Vec<String>,

    /// Emotion labels (for sentiment/emotion models)
    #[serde(default)]
    pub emotion_labels: Vec<String>,

    /// Safety thresholds (for toxicity models)
    #[serde(default)]
    pub safety_thresholds: std::collections::HashMap<String, f32>,

    /// Performance settings
    pub performance: PerformanceConfig,

    /// UTCP settings
    pub utcp: UtcpConfig,

    /// Example inputs/outputs
    #[serde(default)]
    pub examples: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelFileConfig {
    /// Model format
    pub format: ModelFormat,

    /// Path to model file
    pub path: PathBuf,

    /// Path to tokenizer (optional)
    pub tokenizer: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ModelFormat {
    Onnx,
    TorchScript,
    SafeTensors,
    Gguf,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ModelType {
    Classification,
    #[serde(rename = "token-classification")]
    TokenClassification,
    Sentiment,
    Emotion,
    Toxicity,
    Intent,
    Ner,
    Custom,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceConfig {
    pub max_tokens: usize,
    pub max_concurrency: usize,
    #[serde(default)]
    pub gpu: bool,
    #[serde(default = "default_num_threads")]
    pub num_threads: usize,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
}

fn default_num_threads() -> usize {
    4
}

fn default_batch_size() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtcpConfig {
    pub tags: Vec<String>,
    pub categories: Vec<String>,
    pub use_cases: Vec<String>,
    pub avg_latency_ms: u64,
    pub cost_per_call: f64,
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
}

fn default_queue_capacity() -> usize {
    100
}

pub struct LoadedModel {
    pub config: ModelConfig,
    pub session: Arc<Session>,
    pub tokenizer: Option<Arc<Tokenizer>>,
}

impl LoadedModel {
    pub fn load_from_config<P: AsRef<Path>>(config_path: P) -> Result<Self> {
        info!(
            "Loading model configuration from {:?}",
            config_path.as_ref()
        );

        // Read and parse config
        let config_str = std::fs::read_to_string(config_path.as_ref())?;
        let config: ModelConfig = serde_yaml::from_str(&config_str)?;

        info!("Loading model: {}", config.tool_name);
        debug!("  Type: {:?}", config.model_type);
        debug!("  Format: {:?}", config.model.format);
        debug!("  Path: {:?}", config.model.path);

        // Load model based on format
        let session = match config.model.format {
            ModelFormat::Onnx => Self::load_onnx(&config)?,
            ModelFormat::TorchScript => {
                return Err(ModelError::UnsupportedFormat(
                    "TorchScript support coming soon".into(),
                ))
            }
            ModelFormat::SafeTensors => {
                return Err(ModelError::UnsupportedFormat(
                    "SafeTensors support coming soon".into(),
                ))
            }
            ModelFormat::Gguf => {
                return Err(ModelError::UnsupportedFormat(
                    "GGUF support coming soon".into(),
                ))
            }
        };

        // Load tokenizer if specified
        let tokenizer = if let Some(tokenizer_path) = &config.model.tokenizer {
            debug!("  Loading tokenizer from {:?}", tokenizer_path);
            let tok = Tokenizer::from_file(tokenizer_path)
                .map_err(|e| ModelError::TokenizationError(e.to_string()))?;
            Some(Arc::new(tok))
        } else {
            None
        };

        info!("✓ Model loaded successfully: {}", config.tool_name);

        Ok(Self {
            config,
            session: Arc::new(session),
            tokenizer,
        })
    }

    fn load_onnx(config: &ModelConfig) -> Result<Session> {
        let mut builder =
            SessionBuilder::new().map_err(|e| ModelError::LoadError(e.to_string()))?;

        // Set thread count
        builder = builder
            .with_intra_threads(config.performance.num_threads)
            .map_err(|e| ModelError::LoadError(e.to_string()))?;

        // GPU support (requires CUDA feature)
        #[cfg(feature = "cuda")]
        if config.performance.gpu {
            builder = builder
                .with_execution_providers([ort::CUDAExecutionProvider::default().build()])
                .map_err(|e| ModelError::LoadError(e.to_string()))?;
        }

        // Load model
        let session = builder.commit_from_file(&config.model.path).map_err(|e| {
            ModelError::LoadError(format!(
                "Failed to load ONNX model from {:?}: {}",
                config.model.path, e
            ))
        })?;

        Ok(session)
    }

    pub fn tool_name(&self) -> &str {
        &self.config.tool_name
    }

    pub fn model_type(&self) -> &ModelType {
        &self.config.model_type
    }

    pub fn labels(&self) -> &[String] {
        &self.config.labels
    }

    pub fn max_tokens(&self) -> usize {
        self.config.performance.max_tokens
    }
}
