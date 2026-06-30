mod config;
mod handlers;
mod jwt;
mod middleware;
mod models;
mod storage;

use crate::config::Config;
use crate::handlers::login::AppState;
use crate::handlers::{health_handler, login_handler, refresh_handler, revoke_handler, validate_handler};
use crate::jwt::JwtManager;
use crate::middleware::{cors_layer, RateLimiterMiddleware};
use crate::storage::postgres::PostgresStorage;
use crate::storage::redis::RedisCache;
use anyhow::{Context, Result};
use axum::{
    routing::{get, post},
    Router,
};
use std::sync::Arc;
use tower::ServiceBuilder;
use tower_http::trace::TraceLayer;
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

    info!("Starting UTCP Authentication Server");

    // Load configuration
    let config = Config::from_env().context("Failed to load configuration")?;
    config.validate().context("Invalid configuration")?;

    info!("Configuration loaded successfully");
    info!("Listen address: {}", config.listen_addr);
    info!("Public URL: {}", config.public_url);

    // Initialize JWT manager
    let jwt_manager = JwtManager::new(&config);

    // Initialize storage backend (PostgreSQL)
    info!("Connecting to PostgreSQL at {}", mask_connection_string(&config.postgres_url));
    let storage = PostgresStorage::new(&config.postgres_url)
        .await
        .context("Failed to connect to PostgreSQL")?;

    // Run database migrations
    info!("Running database migrations");
    storage
        .migrate()
        .await
        .context("Failed to run database migrations")?;

    let storage: Arc<dyn storage::StorageBackend> = Arc::new(storage);

    // Initialize cache backend (Redis)
    info!("Connecting to Redis at {}", mask_connection_string(&config.redis_url));
    let cache = RedisCache::new(&config.redis_url)
        .await
        .context("Failed to connect to Redis")?;

    let cache: Arc<dyn storage::CacheBackend> = Arc::new(cache);

    // Create application state
    let state = Arc::new(AppState {
        config: config.clone(),
        jwt_manager,
        storage,
        cache,
    });

    // Create rate limiter middleware
    let rate_limiter = RateLimiterMiddleware::new(
        config.rate_limit_requests_per_minute,
        config.rate_limit_burst,
    );

    // Build router
    let app = Router::new()
        // Public routes
        .route("/health", get(health_handler))
        .route("/auth/login", post(login_handler))
        .route("/auth/refresh", post(refresh_handler))
        .route("/auth/revoke", post(revoke_handler))
        // Internal routes (for orchestrator/gateway validation)
        .route("/internal/validate", post(validate_handler))
        // Apply middleware
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(cors_layer())
        )
        .with_state(state.clone());

    // Note: Rate limiting middleware needs to be applied differently in axum 0.7
    // For now, we'll implement it within handlers or use a different approach

    info!("Server starting on {}", config.listen_addr);

    // Start server
    let listener = tokio::net::TcpListener::bind(&config.listen_addr)
        .await
        .context("Failed to bind to address")?;

    info!("✅ Authentication server ready!");
    info!("📍 Listening on: {}", config.listen_addr);
    info!("🌐 Public URL: {}", config.public_url);

    axum::serve(listener, app)
        .await
        .context("Server error")?;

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
