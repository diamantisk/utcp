mod audit;
mod cache;
mod config;
mod database;
mod handlers;
mod models;
mod storage_client;

use crate::audit::AuditLogger;
use crate::cache::CacheManager;
use crate::config::Config;
use crate::database::Database;
use crate::handlers::{
    cleanup_files_handler, create_session_handler, get_presigned_url_handler, get_session_handler,
    health_handler, list_files_handler, verify_upload_handler, AppState,
};
use crate::storage_client::StorageClient;
use anyhow::{Context, Result};
use axum::{
    routing::{get, post},
    Router,
};
use std::sync::Arc;
use tower::ServiceBuilder;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

#[tokio::main]
async fn main() -> Result<()> {
    // Load environment variables
    dotenvy::dotenv().ok();

    // Initialize tracing
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .context("Failed to set tracing subscriber")?;

    info!("Starting Storage Metadata Service");

    // Load configuration
    let config = Config::from_env().context("Failed to load configuration")?;
    config.validate().context("Invalid configuration")?;

    info!("Configuration loaded successfully");
    info!("Listen address: {}", config.listen_addr);
    info!("Public URL: {}", config.public_url);
    info!("UTCP Gateway: {}", config.utcp_gateway_url);

    // Initialize database
    info!(
        "Connecting to PostgreSQL at {}",
        mask_connection_string(&config.postgres_url)
    );
    let db = Database::new(&config.postgres_url)
        .await
        .context("Failed to connect to PostgreSQL")?;

    // Run database migrations
    info!("Running database migrations");
    db.migrate()
        .await
        .context("Failed to run database migrations")?;

    let db = Arc::new(db);

    // Initialize cache
    info!(
        "Connecting to Redis at {}",
        mask_connection_string(&config.redis_url)
    );
    let cache = CacheManager::new(&config.redis_url)
        .await
        .context("Failed to connect to Redis")?;

    let cache = Arc::new(cache);

    // Initialize storage client
    info!("Initializing UTCP storage client");
    let storage_client = Arc::new(StorageClient::new(config.utcp_gateway_url.clone()));

    // Initialize audit logger
    let audit = Arc::new(AuditLogger::new(db.clone()));

    // Create application state
    let state = Arc::new(AppState {
        config: config.clone(),
        db,
        cache,
        storage_client,
        audit,
    });

    // Build CORS layer
    let cors = CorsLayer::permissive(); // TODO: Configure based on allowed_origins

    // Build router
    let app = Router::new()
        // Public routes
        .route("/health", get(health_handler))
        // Upload session routes
        .route("/api/upload-sessions", post(create_session_handler))
        .route("/api/upload-sessions/:session_id", get(get_session_handler))
        .route(
            "/api/upload-sessions/:session_id/presigned-url",
            get(get_presigned_url_handler),
        )
        .route(
            "/api/upload-sessions/:session_id/verify",
            post(verify_upload_handler),
        )
        // File management routes
        .route("/api/files", get(list_files_handler))
        .route("/api/cleanup", post(cleanup_files_handler))
        // Apply middleware
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(cors),
        )
        .with_state(state.clone());

    info!("Server starting on {}", config.listen_addr);

    // Start server
    let listener = tokio::net::TcpListener::bind(&config.listen_addr)
        .await
        .context("Failed to bind to address")?;

    info!("✅ Storage Metadata Service ready!");
    info!("📍 Listening on: {}", config.listen_addr);
    info!("🌐 Public URL: {}", config.public_url);

    // TODO: Start background cleanup task
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(
            config.cleanup_sweep_interval_secs,
        ));

        loop {
            interval.tick().await;
            info!("Running expired session cleanup...");
            // TODO: Implement cleanup
        }
    });

    axum::serve(listener, app).await.context("Server error")?;

    Ok(())
}

/// Mask sensitive connection strings for logging
fn mask_connection_string(conn_str: &str) -> String {
    // Simple masking: replace password if present
    if let Some(at_pos) = conn_str.find('@') {
        if let Some(colon_pos) = conn_str[..at_pos].rfind(':') {
            let mut masked = conn_str.to_string();
            masked.replace_range(colon_pos + 1..at_pos, "****");
            return masked;
        }
    }
    conn_str.to_string()
}
