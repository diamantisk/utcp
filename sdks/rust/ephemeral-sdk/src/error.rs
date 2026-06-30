use thiserror::Error;

/// Result type alias for SDK operations
pub type Result<T> = std::result::Result<T, Error>;

/// SDK error types
#[derive(Error, Debug)]
pub enum Error {
    /// Connection errors (network, transport)
    #[error("Connection error: {0}")]
    Connection(String),

    /// Authentication errors (invalid credentials)
    #[error("Authentication error: {0}")]
    Authentication(String),

    /// Tool registration errors
    #[error("Tool registration error: {0}")]
    ToolRegistration(String),

    /// Tool invocation errors (execution failures)
    #[error("Tool invocation error: {0}")]
    Invocation(String),

    /// Timeout errors
    #[error("Timeout error: {0}")]
    Timeout(String),

    /// Configuration errors
    #[error("Configuration error: {0}")]
    Config(String),

    /// Serialization/deserialization errors
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// Protocol errors (invalid messages)
    #[error("Protocol error: {0}")]
    Protocol(String),

    /// Internal errors (should not happen)
    #[error("Internal error: {0}")]
    Internal(String),

    /// Other errors
    #[error("{0}")]
    Other(String),
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        match status.code() {
            tonic::Code::Unauthenticated => Error::Authentication(status.message().to_string()),
            tonic::Code::DeadlineExceeded => Error::Timeout(status.message().to_string()),
            tonic::Code::InvalidArgument => Error::Protocol(status.message().to_string()),
            _ => Error::Connection(status.message().to_string()),
        }
    }
}

impl From<tonic::transport::Error> for Error {
    fn from(err: tonic::transport::Error) -> Self {
        Error::Connection(err.to_string())
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Error::Serialization(err.to_string())
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for Error {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        Error::Connection(err.to_string())
    }
}
