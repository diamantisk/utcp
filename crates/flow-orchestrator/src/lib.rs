// Flow Orchestrator Library
//
// Provides orchestration layer above UTCP for AI workflow composition.
// Features:
// - YAML flow definitions with Rhai DSL
// - Bidirectional streaming
// - Prompt repository
// - Defer/resume for human-in-loop
// - Type-safe gRPC API

pub mod orchestrator {
    pub mod v1 {
        tonic::include_proto!("orchestrator.v1");
    }
}

pub mod context_manager;
pub mod engine_pool;
pub mod error;
pub mod executor;
pub mod flow_composition;
pub mod function_calling;
pub mod health;
pub mod orchestrator_metadata;
pub mod prompt_repo;
pub mod registry;
pub mod resumable;
pub mod rhai_context;
pub mod rhai_json_helpers;
pub mod rhai_parallel;
pub mod rhai_retry;
pub mod rhai_tapping; // Session tapping API
pub mod service;
pub mod task_executor;
pub mod tool_validator;

pub use error::{FlowError, FlowResult};
pub use executor::FlowExecutor;
pub use prompt_repo::PromptRepository;
pub use registry::{FlowDefinition, FlowRegistry};
pub use resumable::ResumableBackend;
pub use service::FlowOrchestratorService;
