mod auth;
mod client_registry;
mod grpc_service;
mod metrics;
mod types;
mod virtual_tool_proxy;
mod websocket_service;

use std::sync::Arc;
use std::time::Duration;
use tokio::signal;
use tonic::transport::Server;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use utcp_core::utcp::ephemeral::v1::ephemeral_tools_v1_server::EphemeralToolsV1Server;

use auth::AuthValidator;
use client_registry::ClientRegistry;
use grpc_service::EphemeralGatewayService;
use types::Config;
use virtual_tool_proxy::VirtualToolProxy;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "ephemeral_gateway=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    tracing::info!("Starting Ephemeral Gateway...");

    // Load configuration
    let config = Arc::new(Config::default());
    tracing::info!(
        "Configuration loaded: gRPC={}, WebSocket={}, UTCP={}",
        config.grpc_addr,
        config.websocket_addr,
        config.utcp_addr
    );

    // Initialize components
    let registry = Arc::new(ClientRegistry::new());
    let auth = Arc::new(AuthValidator::new(
        config.jwt_secret.clone(),
        config.jwt_issuer.clone(),
    ));

    // Load API keys if configured
    if let Some(api_keys_file) = &config.api_keys_file {
        match auth.load_api_keys(api_keys_file) {
            Ok(_) => tracing::info!("Loaded API keys from {}", api_keys_file),
            Err(e) => tracing::warn!("Failed to load API keys: {}", e),
        }
    }

    // Initialize metrics
    metrics::init_metrics();

    // Start registry sweeper (removes stale clients)
    start_registry_sweeper(registry.clone(), config.clone());

    // Start metrics updater
    start_metrics_updater(registry.clone());

    // Start virtual tool proxy (connects to UTCP gateway)
    let mut proxy = VirtualToolProxy::new(config.clone(), registry.clone());
    let proxy_handle = tokio::spawn(async move {
        loop {
            tracing::info!("Starting VirtualToolProxy...");
            if let Err(e) = proxy.run().await {
                tracing::error!("VirtualToolProxy error: {}", e);
                tracing::info!("Reconnecting in 5 seconds...");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    });

    // Start gRPC server
    let grpc_service = EphemeralGatewayService::new(config.clone(), registry.clone(), auth.clone());
    let grpc_addr = config.grpc_addr.parse()?;

    let grpc_handle = tokio::spawn(async move {
        tracing::info!("Starting gRPC server on {}", grpc_addr);
        Server::builder()
            .add_service(EphemeralToolsV1Server::new(grpc_service))
            .serve_with_shutdown(grpc_addr, shutdown_signal())
            .await
            .expect("gRPC server failed");
    });

    // Start WebSocket server
    let ws_config = config.clone();
    let ws_registry = registry.clone();
    let ws_auth = auth.clone();
    let ws_handle = tokio::spawn(async move {
        tracing::info!("Starting WebSocket server on {}", ws_config.websocket_addr);
        if let Err(e) =
            websocket_service::run_websocket_server(ws_config, ws_registry, ws_auth).await
        {
            tracing::error!("WebSocket server error: {}", e);
        }
    });

    tracing::info!("Ephemeral Gateway started successfully!");
    tracing::info!("  - gRPC endpoint: {}", config.grpc_addr);
    tracing::info!("  - WebSocket endpoint: {}", config.websocket_addr);
    tracing::info!("  - UTCP gateway: {}", config.utcp_addr);

    // Wait for shutdown signal
    shutdown_signal().await;

    tracing::info!("Shutdown signal received, cleaning up...");

    // Cancel tasks
    grpc_handle.abort();
    ws_handle.abort();
    proxy_handle.abort();

    tracing::info!("Ephemeral Gateway stopped");

    Ok(())
}

/// Start background task to sweep stale clients
fn start_registry_sweeper(registry: Arc<ClientRegistry>, config: Arc<Config>) {
    tokio::spawn(async move {
        let interval = Duration::from_secs(config.registry_sweep_interval_secs);
        let timeout_secs = config.heartbeat_timeout_secs;

        loop {
            tokio::time::sleep(interval).await;

            let stale_clients = registry.remove_stale_clients(timeout_secs);
            if !stale_clients.is_empty() {
                tracing::info!("Removed {} stale clients", stale_clients.len());
            }
        }
    });
}

/// Start background task to update metrics
fn start_metrics_updater(registry: Arc<ClientRegistry>) {
    tokio::spawn(async move {
        let interval = Duration::from_secs(10);

        loop {
            tokio::time::sleep(interval).await;

            let stats = registry.stats();
            metrics::update_metrics(&stats);
        }
    });
}

/// Shutdown signal handler
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            tracing::info!("Received Ctrl+C");
        }
        _ = terminate => {
            tracing::info!("Received SIGTERM");
        }
    }
}
