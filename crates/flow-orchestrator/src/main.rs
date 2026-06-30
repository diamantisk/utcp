use flow_orchestrator::orchestrator::v1::flow_orchestrator_v1_server::FlowOrchestratorV1Server;
use flow_orchestrator::resumable::{
    InMemoryResumableBackend, PostgresResumableBackend, RedisResumableBackend, StateStore,
};
use flow_orchestrator::{FlowOrchestratorService, FlowRegistry, PromptRepository};
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tonic::transport::Server;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    info!("🚀 Starting Flow Orchestrator");

    // Configuration from environment variables
    let listen_addr = env::var("ORCHESTRATOR_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50052".to_string())
        .parse::<SocketAddr>()?;

    let flows_dir = PathBuf::from(env::var("FLOWS_DIR").unwrap_or_else(|_| "./flows".to_string()));

    let prompt_repo_dir =
        PathBuf::from(env::var("PROMPT_REPO_DIR").unwrap_or_else(|_| "./prompt_repo".to_string()));

    let utcp_gateway_url =
        env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());

    // Log configuration
    info!("Configuration:");
    info!("  Listen address: {}", listen_addr);
    info!("  Flows directory: {:?}", flows_dir);
    info!("  Prompt repository: {:?}", prompt_repo_dir);
    info!("  UTCP gateway: {}", utcp_gateway_url);

    // Create flows directory if it doesn't exist
    if !flows_dir.exists() {
        warn!("Flows directory doesn't exist, creating: {:?}", flows_dir);
        std::fs::create_dir_all(&flows_dir)?;
    }

    // Create prompt repo directory if it doesn't exist
    if !prompt_repo_dir.exists() {
        warn!(
            "Prompt repository doesn't exist, creating: {:?}",
            prompt_repo_dir
        );
        std::fs::create_dir_all(&prompt_repo_dir)?;
    }

    // Initialize components
    info!("Loading flow registry...");
    let registry = Arc::new(FlowRegistry::new(&flows_dir)?);
    info!("Loaded {} flows", registry.list_flows().len());

    info!("Loading prompt repository...");
    let prompt_repo = Arc::new(PromptRepository::new(&prompt_repo_dir)?);
    info!("Loaded {} prompts", prompt_repo.list_prompts().len());

    // Initialize session tapping event bus
    info!("Initializing session tapping event bus...");
    let event_bus_capacity = env::var("EVENT_BUS_CAPACITY")
        .unwrap_or_else(|_| "1000".to_string())
        .parse::<usize>()
        .unwrap_or(1000);
    flow_orchestrator::rhai_tapping::initialize_event_bus(event_bus_capacity);
    info!(
        "Session tapping event bus initialized (capacity: {})",
        event_bus_capacity
    );

    info!("Initializing resumable backend...");
    let backend_type = env::var("RESUMABLE_BACKEND").unwrap_or_else(|_| "memory".to_string());

    let resumable_backend: Arc<dyn flow_orchestrator::ResumableBackend> =
        match backend_type.as_str() {
            "memory" => {
                info!("Using in-memory resumable backend");
                Arc::new(InMemoryResumableBackend::new())
            }
            "redis" => {
                let redis_url =
                    env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
                info!("Using Redis resumable backend: {}", redis_url);

                match RedisResumableBackend::new(&redis_url).await {
                    Ok(backend) => Arc::new(backend),
                    Err(e) => {
                        error!("Failed to connect to Redis: {}", e);
                        error!("Falling back to in-memory backend");
                        Arc::new(InMemoryResumableBackend::new())
                    }
                }
            }
            "postgres" => {
                let postgres_url = env::var("POSTGRES_URL")
                    .unwrap_or_else(|_| "postgres://utcp:utcp@localhost:5432/utcp".to_string());
                info!("Using PostgreSQL resumable backend: {}", postgres_url);

                match PostgresResumableBackend::new(&postgres_url).await {
                    Ok(backend) => Arc::new(backend),
                    Err(e) => {
                        error!("Failed to connect to PostgreSQL: {}", e);
                        error!("Falling back to in-memory backend");
                        Arc::new(InMemoryResumableBackend::new())
                    }
                }
            }
            "statestore" => {
                let redis_url =
                    env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
                let postgres_url = env::var("POSTGRES_URL")
                    .unwrap_or_else(|_| "postgres://utcp:utcp@localhost:5432/utcp".to_string());
                info!("Using StateStore (Redis + PostgreSQL) backend");
                info!("  Redis: {}", redis_url);
                info!("  PostgreSQL: {}", postgres_url);

                match StateStore::new(&redis_url, &postgres_url).await {
                    Ok(store) => {
                        let store_arc = Arc::new(store);
                        // Start background migration task
                        Arc::clone(&store_arc).start_migration_task();
                        store_arc
                    }
                    Err(e) => {
                        error!("Failed to initialize StateStore: {}", e);
                        error!("Falling back to in-memory backend");
                        Arc::new(InMemoryResumableBackend::new())
                    }
                }
            }
            _ => {
                warn!(
                    "Unknown RESUMABLE_BACKEND value: {}, using in-memory",
                    backend_type
                );
                Arc::new(InMemoryResumableBackend::new())
            }
        };

    // Create service
    let service =
        FlowOrchestratorService::new(registry, prompt_repo, resumable_backend, utcp_gateway_url);

    // Start server
    info!("🎯 Flow Orchestrator listening on {}", listen_addr);

    Server::builder()
        .add_service(FlowOrchestratorV1Server::new(service))
        .serve(listen_addr)
        .await?;

    Ok(())
}
