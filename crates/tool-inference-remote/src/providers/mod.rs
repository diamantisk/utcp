pub mod aws_sagemaker;
pub mod azure_ml;
pub mod baseten;
pub mod databricks;
pub mod google_vertex_ai;
pub mod huggingface;
pub mod nvidia_nim;
pub mod octoai;
pub mod replicate;
pub mod together_ai;

pub use aws_sagemaker::AwsSageMakerProvider;
pub use azure_ml::AzureMlProvider;
pub use baseten::BasetenProvider;
pub use databricks::DatabricksProvider;
pub use google_vertex_ai::GoogleVertexAiProvider;
pub use huggingface::HuggingFaceProvider;
pub use nvidia_nim::NvidiaNimProvider;
pub use octoai::OctoAiProvider;
pub use replicate::ReplicateProvider;
pub use together_ai::TogetherAiProvider;

use crate::provider::InferenceProvider;
use crate::types::{EndpointConfig, InferenceError, ProviderType};
use std::sync::Arc;

/// Factory function to create provider from config
pub fn create_provider(
    config: EndpointConfig,
) -> Result<Arc<dyn InferenceProvider>, InferenceError> {
    let provider: Arc<dyn InferenceProvider> = match config.provider {
        ProviderType::HuggingFace => Arc::new(HuggingFaceProvider::new(config)?),
        ProviderType::Replicate => Arc::new(ReplicateProvider::new(config)?),
        ProviderType::TogetherAi => Arc::new(TogetherAiProvider::new(config)?),
        ProviderType::NvidiaNim => Arc::new(NvidiaNimProvider::new(config)?),
        ProviderType::OctoAi => Arc::new(OctoAiProvider::new(config)?),
        ProviderType::Baseten => Arc::new(BasetenProvider::new(config)?),
        ProviderType::Databricks => Arc::new(DatabricksProvider::new(config)?),
        ProviderType::AwsSageMaker => Arc::new(AwsSageMakerProvider::new(config)?),
        ProviderType::AzureMl => Arc::new(AzureMlProvider::new(config)?),
        ProviderType::GoogleVertexAi => Arc::new(GoogleVertexAiProvider::new(config)?),
    };

    Ok(provider)
}
