use thiserror::Error;

pub type FlowResult<T> = Result<T, FlowError>;

#[derive(Error, Debug)]
pub enum FlowError {
    #[error("Flow not found: {0}")]
    FlowNotFound(String),

    #[error("Invalid flow definition: {0}")]
    InvalidFlowDefinition(String),

    #[error("Flow execution failed: {0}")]
    ExecutionFailed(String),

    #[error("Invalid input: {0}")]
    InvalidInput(String),

    #[error("Invalid parameter: {0}")]
    InvalidParameter(String),

    #[error("Missing required parameter: {0}")]
    MissingParameter(String),

    #[error("Validation failed: {0}")]
    ValidationFailed(String),

    #[error("Rhai script error: {0}")]
    RhaiError(String),

    #[error("UTCP invocation error: {0}")]
    UtcpError(String),

    #[error("Resume token invalid or expired")]
    InvalidResumeToken,

    #[error("Storage error: {0}")]
    StorageError(String),

    #[error("Prompt not found: {0}")]
    PromptNotFound(String),

    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("YAML parsing error: {0}")]
    YamlError(#[from] serde_yaml::Error),

    #[error("JSON error: {0}")]
    JsonError(#[from] serde_json::Error),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl From<rhai::EvalAltResult> for FlowError {
    fn from(err: rhai::EvalAltResult) -> Self {
        FlowError::RhaiError(err.to_string())
    }
}

impl From<Box<rhai::EvalAltResult>> for FlowError {
    fn from(err: Box<rhai::EvalAltResult>) -> Self {
        FlowError::RhaiError(err.to_string())
    }
}

impl From<tonic::Status> for FlowError {
    fn from(status: tonic::Status) -> Self {
        FlowError::UtcpError(status.message().to_string())
    }
}
