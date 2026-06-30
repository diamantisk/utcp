use crate::error::{Error, Result};
use crate::types::ToolParams;
use async_trait::async_trait;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Tool handler trait
#[async_trait]
pub trait ToolHandler: Send + Sync {
    /// Execute the tool with given parameters
    async fn execute(&self, params: ToolParams, ctx: StreamingContext) -> Result<Value>;
}

/// Function-based tool handler
pub struct ToolHandlerFn<F>
where
    F: Fn(ToolParams, StreamingContext) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>>
        + Send
        + Sync,
{
    func: F,
}

impl<F> ToolHandlerFn<F>
where
    F: Fn(ToolParams, StreamingContext) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>>
        + Send
        + Sync,
{
    pub fn new(func: F) -> Self {
        Self { func }
    }
}

#[async_trait]
impl<F> ToolHandler for ToolHandlerFn<F>
where
    F: Fn(ToolParams, StreamingContext) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>>
        + Send
        + Sync,
{
    async fn execute(&self, params: ToolParams, ctx: StreamingContext) -> Result<Value> {
        (self.func)(params, ctx).await
    }
}

/// Streaming context for tool execution
#[derive(Clone)]
pub struct StreamingContext {
    tx: mpsc::UnboundedSender<StreamMessage>,
}

impl StreamingContext {
    /// Create a new streaming context
    pub fn new(tx: mpsc::UnboundedSender<StreamMessage>) -> Self {
        Self { tx }
    }

    /// Send a partial result
    pub fn send_partial(&self, data: Value) -> Result<()> {
        self.tx
            .send(StreamMessage::Partial(data))
            .map_err(|e| Error::Internal(format!("Failed to send partial result: {}", e)))
    }

    /// Send a log message
    pub fn send_log(&self, level: LogLevel, message: impl Into<String>) -> Result<()> {
        self.tx
            .send(StreamMessage::Log {
                level,
                message: message.into(),
            })
            .map_err(|e| Error::Internal(format!("Failed to send log message: {}", e)))
    }

    /// Send metrics
    pub fn send_metrics(&self, metrics: Metrics) -> Result<()> {
        self.tx
            .send(StreamMessage::Metrics(metrics))
            .map_err(|e| Error::Internal(format!("Failed to send metrics: {}", e)))
    }

    /// Send progress update
    pub fn send_progress(&self, current: u64, total: u64, message: Option<String>) -> Result<()> {
        self.tx
            .send(StreamMessage::Progress {
                current,
                total,
                message,
            })
            .map_err(|e| Error::Internal(format!("Failed to send progress: {}", e)))
    }
}

/// Stream message types
#[derive(Debug, Clone)]
pub enum StreamMessage {
    /// Partial result
    Partial(Value),

    /// Log message
    Log { level: LogLevel, message: String },

    /// Performance metrics
    Metrics(Metrics),

    /// Progress update
    Progress {
        current: u64,
        total: u64,
        message: Option<String>,
    },
}

/// Log levels
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

/// Performance metrics
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Metrics {
    /// Execution duration (milliseconds)
    pub duration_ms: Option<u64>,

    /// Memory usage (bytes)
    pub memory_bytes: Option<u64>,

    /// Custom metrics
    pub custom: Vec<(String, f64)>,
}

impl Metrics {
    /// Create empty metrics
    pub fn new() -> Self {
        Self {
            duration_ms: None,
            memory_bytes: None,
            custom: Vec::new(),
        }
    }

    /// Set duration
    pub fn duration_ms(mut self, duration_ms: u64) -> Self {
        self.duration_ms = Some(duration_ms);
        self
    }

    /// Set memory usage
    pub fn memory_bytes(mut self, memory_bytes: u64) -> Self {
        self.memory_bytes = Some(memory_bytes);
        self
    }

    /// Add custom metric
    pub fn custom(mut self, name: impl Into<String>, value: f64) -> Self {
        self.custom.push((name.into(), value));
        self
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Helper macro for creating tool handlers
#[macro_export]
macro_rules! tool_handler {
    ($func:expr) => {
        Box::new($crate::handler::ToolHandlerFn::new(|params, ctx| {
            Box::pin(async move { $func(params, ctx).await })
        }))
    };
}

/// Convenience trait for converting closures to handlers
pub trait IntoToolHandler {
    fn into_handler(self) -> Arc<dyn ToolHandler>;
}

impl<F, Fut> IntoToolHandler for F
where
    F: Fn(ToolParams, StreamingContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value>> + Send + 'static,
{
    fn into_handler(self) -> Arc<dyn ToolHandler> {
        Arc::new(ToolHandlerFn::new(move |params, ctx| {
            Box::pin(self(params, ctx))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_tool_handler() {
        let handler = |params: ToolParams, _ctx: StreamingContext| async move {
            let name = params.get_str("name").unwrap_or("World");
            Ok(json!({ "greeting": format!("Hello, {}!", name) }))
        };

        let handler: Arc<dyn ToolHandler> = handler.into_handler();

        let mut params_map = HashMap::new();
        params_map.insert("name".to_string(), json!("Alice"));
        let params = ToolParams::new(params_map);

        let (tx, _rx) = mpsc::unbounded_channel();
        let ctx = StreamingContext::new(tx);

        let result = handler.execute(params, ctx).await.unwrap();
        assert_eq!(result["greeting"], "Hello, Alice!");
    }

    #[tokio::test]
    async fn test_streaming_context() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let ctx = StreamingContext::new(tx);

        ctx.send_partial(json!({"progress": 50})).unwrap();
        ctx.send_log(LogLevel::Info, "Processing...").unwrap();
        ctx.send_metrics(Metrics::new().duration_ms(100)).unwrap();
        ctx.send_progress(50, 100, Some("Half done".to_string()))
            .unwrap();

        // Verify messages received
        let msg1 = rx.recv().await.unwrap();
        assert!(matches!(msg1, StreamMessage::Partial(_)));

        let msg2 = rx.recv().await.unwrap();
        assert!(matches!(msg2, StreamMessage::Log { .. }));

        let msg3 = rx.recv().await.unwrap();
        assert!(matches!(msg3, StreamMessage::Metrics(_)));

        let msg4 = rx.recv().await.unwrap();
        assert!(matches!(msg4, StreamMessage::Progress { .. }));
    }
}
