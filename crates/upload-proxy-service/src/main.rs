use axum::{
    routing::{get, post},
    Json, Router,
};
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

mod config;
mod handlers;
mod storage;

use config::Config;

pub struct AppState {
    pub config: Config,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing/logging
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "upload_proxy_service=info,tower_http=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    // Load configuration
    let config = Config::from_env();

    info!("Starting Upload Proxy Service");
    info!("Listen address: {}", config.upload_proxy_listen_addr);
    info!(
        "Storage base path: {}",
        config.upload_proxy_storage_base_path
    );
    info!(
        "Max upload size: {} bytes ({} MB)",
        config.upload_proxy_max_upload_size_bytes,
        config.upload_proxy_max_upload_size_bytes / 1_048_576
    );

    // Ensure storage directory exists
    tokio::fs::create_dir_all(&config.upload_proxy_storage_base_path).await?;

    // Create shared application state
    let state = Arc::new(AppState {
        config: config.clone(),
    });

    // Build router
    let app = Router::new()
        .route("/upload/:key", post(handlers::handle_upload))
        .route("/health", get(health_check))
        .route("/", get(info_handler))
        .layer(
            CorsLayer::new()
                .allow_origin(tower_http::cors::Any)
                .allow_methods(tower_http::cors::Any)
                .allow_headers(tower_http::cors::Any),
        )
        .layer(tower_http::trace::TraceLayer::new_for_http())
        .with_state(state);

    // Start server
    let listener = tokio::net::TcpListener::bind(&config.upload_proxy_listen_addr).await?;
    info!(
        "Upload Proxy Service listening on {}",
        config.upload_proxy_listen_addr
    );

    axum::serve(listener, app).await?;

    Ok(())
}

/// Health check endpoint
/// GET /health
async fn health_check() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "healthy",
        "service": "upload-proxy-service",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

/// Info endpoint
/// GET /
async fn info_handler() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "service": "upload-proxy-service",
        "version": env!("CARGO_PKG_VERSION"),
        "description": "HTTP upload proxy for storage backends without presigned URL support",
        "endpoints": {
            "upload": "POST /upload/:key",
            "health": "GET /health",
            "info": "GET /",
        },
        "headers": {
            "X-Backend-ID": "Optional backend identifier (default: 'local')",
            "X-Tenant-ID": "Optional tenant identifier for multi-tenancy",
        }
    }))
}
