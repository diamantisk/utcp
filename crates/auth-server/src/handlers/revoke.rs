use crate::handlers::login::{AppError, AppState};
use crate::models::{AuditEventType, AuditLog, RevokeRequest};
use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use std::sync::Arc;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Revoke session handler (logout)
pub async fn revoke_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RevokeRequest>,
) -> Result<StatusCode, AppError> {
    info!("Session revocation request");

    // Determine what to revoke
    if let Some(session_id) = req.session_id {
        // Revoke specific session
        revoke_session(&state, &session_id).await?;
        info!("Session revoked: {}", session_id);
    } else if let Some(refresh_token) = req.refresh_token {
        // Validate refresh token and revoke its session
        let claims = state
            .jwt_manager
            .validate_refresh_token(&refresh_token)
            .map_err(|e| {
                warn!("Invalid refresh token for revocation: {}", e);
                AppError::BadRequest("Invalid refresh token".to_string())
            })?;

        revoke_session(&state, &claims.session_id).await?;
        info!("Session revoked via refresh token: {}", claims.session_id);
    } else {
        return Err(AppError::BadRequest(
            "Either session_id or refresh_token must be provided".to_string(),
        ));
    }

    Ok(StatusCode::NO_CONTENT)
}

/// Revoke a session
async fn revoke_session(state: &AppState, session_id: &str) -> Result<(), AppError> {
    // Get session from database
    let session = state
        .storage
        .get_session(session_id)
        .await
        .map_err(|e| {
            error!("Failed to fetch session: {}", e);
            AppError::InternalError("Database error".to_string())
        })?
        .ok_or_else(|| {
            warn!("Session not found for revocation: {}", session_id);
            AppError::BadRequest("Session not found".to_string())
        })?;

    // Revoke session in database
    state.storage.revoke_session(session_id).await.map_err(|e| {
        error!("Failed to revoke session: {}", e);
        AppError::InternalError("Session revocation failed".to_string())
    })?;

    // Invalidate cached session
    let _ = state.cache.invalidate_session(session_id).await;

    // Add refresh token to blacklist
    let _ = state
        .cache
        .revoke_token(&session.refresh_token_hash, state.config.refresh_token_ttl_secs)
        .await;

    // Log revocation
    let log = AuditLog {
        id: Uuid::new_v4(),
        timestamp: Utc::now(),
        event_type: AuditEventType::SessionRevoked,
        user_id: Some(session.user_id.clone()),
        session_id: Some(session_id.to_string()),
        tenant_id: Some(session.tenant_id.clone()),
        ip_address: None,
        user_agent: None,
        success: true,
        error_message: None,
        metadata: serde_json::json!({}),
    };

    if let Err(e) = state.storage.log_audit(&log).await {
        error!("Failed to log audit event: {}", e);
    }

    Ok(())
}
