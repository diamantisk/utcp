/// Health check endpoint for load balancers and monitoring
///
/// Provides HTTP health endpoint for:
/// - Load balancer health checks (nginx, traefik, AWS ALB, etc.)
/// - Kubernetes liveness/readiness probes
/// - Monitoring systems (Prometheus, Datadog, etc.)
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Json},
    routing::get,
    Router,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{error, info};

use crate::orchestrator_metadata::OrchestratorMetadata;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub version: String,
    pub instance_id: String,
    pub instance_name: String,
    pub specialization: String,
    pub tenant_id: Option<String>,
    pub purpose: Vec<String>,
    pub uptime_seconds: u64,
}

#[derive(Clone)]
struct AppState {
    metadata: Arc<OrchestratorMetadata>,
    start_time: std::time::Instant,
}

pub async fn start_health_server(
    listen_addr: String,
    metadata: Arc<OrchestratorMetadata>,
) -> Result<(), Box<dyn std::error::Error>> {
    let state = AppState {
        metadata,
        start_time: std::time::Instant::now(),
    };

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/live", get(live_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(state);

    let listener = TcpListener::bind(&listen_addr).await?;
    info!("🏥 Health check server listening on {}", listen_addr);

    axum::serve(listener, app).await?;

    Ok(())
}

/// Combined health check (Kubernetes readiness + liveness)
async fn health_handler(State(state): State<AppState>) -> impl IntoResponse {
    let uptime = state.start_time.elapsed().as_secs();

    let response = HealthResponse {
        status: "healthy".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        instance_id: state.metadata.instance_id.clone(),
        instance_name: state.metadata.instance_name.clone(),
        specialization: format!("{:?}", state.metadata.specialization),
        tenant_id: state.metadata.tenant_id.clone(),
        purpose: state.metadata.purpose.clone(),
        uptime_seconds: uptime,
    };

    (StatusCode::OK, Json(response))
}

/// Readiness check (can accept traffic)
async fn ready_handler(State(state): State<AppState>) -> impl IntoResponse {
    // Check if orchestrator is ready to accept flows
    // For now, always ready after startup
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ready": true,
            "instance_id": state.metadata.instance_id
        })),
    )
}

/// Liveness check (process is running)
async fn live_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "alive": true
        })),
    )
}

/// Metrics endpoint (Prometheus-compatible)
async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    let uptime = state.start_time.elapsed().as_secs();

    let metrics = format!(
        "# HELP orchestrator_uptime_seconds Orchestrator uptime in seconds\n\
         # TYPE orchestrator_uptime_seconds gauge\n\
         orchestrator_uptime_seconds{{instance=\"{}\"}} {}\n\
         # HELP orchestrator_info Orchestrator instance information\n\
         # TYPE orchestrator_info gauge\n\
         orchestrator_info{{instance=\"{}\",specialization=\"{:?}\",tenant=\"{}\"}} 1\n",
        state.metadata.instance_id,
        uptime,
        state.metadata.instance_id,
        state.metadata.specialization,
        state.metadata.tenant_id.as_deref().unwrap_or("none")
    );

    (StatusCode::OK, metrics)
}
