use crate::types::{InferenceError, InferenceRequest, InferenceResponse, StreamChunk};
use async_trait::async_trait;
use futures::stream::BoxStream;

/// Provider trait - all remote inference providers implement this
#[async_trait]
pub trait InferenceProvider: Send + Sync {
    /// Provider name (for logging/metrics)
    fn name(&self) -> &str;

    /// Health check - verifies endpoint is accessible
    async fn health_check(&self) -> Result<(), InferenceError>;

    /// Synchronous inference (non-streaming)
    async fn infer(&self, request: InferenceRequest) -> Result<InferenceResponse, InferenceError>;

    /// Streaming inference (if supported)
    async fn infer_stream(
        &self,
        request: InferenceRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk, InferenceError>>, InferenceError>;

    /// Estimate cost for request (if applicable)
    async fn estimate_cost(&self, request: &InferenceRequest) -> Option<f64> {
        let _ = request;
        None
    }
}
