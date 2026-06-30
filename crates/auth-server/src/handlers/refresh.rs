use crate::handlers::login::{AppError, AppState};
use crate::jwt::JwtManager;
use crate::models::{AuditEventType, AuditLog, RefreshRequest, RefreshResponse, Session};
use axum::{extract::State, Json};
use chrono::{Duration, Utc};
use std::sync::Arc;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Refresh token handler
pub async fn refresh_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RefreshRequest>,
) -> Result<Json<RefreshResponse>, AppError> {
    info!("Token refresh request");

    // Validate refresh token
    let claims = state
        .jwt_manager
        .validate_refresh_token(&req.refresh_token)
        .map_err(|e| {
            warn!("Invalid refresh token: {}", e);
            AppError::Unauthorized("Invalid refresh token".to_string())
        })?;

    // Check if token is expired
    if JwtManager::is_expired(&claims) {
        warn!("Expired refresh token for session: {}", claims.session_id);
        log_audit_event(
            &state,
            AuditEventType::TokenExpired,
            Some(claims.sub.clone()),
            Some(claims.session_id.clone()),
            Some(claims.tenant_id.clone()),
            false,
        )
        .await;
        return Err(AppError::Unauthorized("Token expired".to_string()));
    }

    // Get session from cache or database
    let session = match state.cache.get_cached_session(&claims.session_id).await {
        Ok(Some(s)) => s,
        _ => {
            // Fallback to database
            state
                .storage
                .get_session(&claims.session_id)
                .await
                .map_err(|e| {
                    error!("Failed to fetch session: {}", e);
                    AppError::InternalError("Database error".to_string())
                })?
                .ok_or_else(|| {
                    warn!("Session not found: {}", claims.session_id);
                    AppError::Unauthorized("Session not found".to_string())
                })?
        }
    };

    // Check if session is revoked
    if session.revoked {
        warn!("Attempted to use revoked session: {}", session.session_id);
        log_audit_event(
            &state,
            AuditEventType::SessionRevoked,
            Some(claims.sub.clone()),
            Some(claims.session_id.clone()),
            Some(claims.tenant_id.clone()),
            false,
        )
        .await;
        return Err(AppError::Unauthorized("Session revoked".to_string()));
    }

    // Check if session is expired
    if session.expires_at < Utc::now() {
        warn!("Session expired: {}", session.session_id);
        log_audit_event(
            &state,
            AuditEventType::TokenExpired,
            Some(claims.sub.clone()),
            Some(claims.session_id.clone()),
            Some(claims.tenant_id.clone()),
            false,
        )
        .await;
        return Err(AppError::Unauthorized("Session expired".to_string()));
    }

    // Verify refresh token hash matches stored hash
    let token_hash = hash_token(&req.refresh_token);
    if token_hash != session.refresh_token_hash {
        error!("Refresh token hash mismatch for session: {}", session.session_id);
        log_audit_event(
            &state,
            AuditEventType::LoginFailed,
            Some(claims.sub.clone()),
            Some(claims.session_id.clone()),
            Some(claims.tenant_id.clone()),
            false,
        )
        .await;
        return Err(AppError::Unauthorized("Invalid refresh token".to_string()));
    }

    // Get user to fetch current permissions
    let user = state
        .storage
        .get_user(&session.user_id, &session.tenant_id)
        .await
        .map_err(|e| {
            error!("Failed to fetch user: {}", e);
            AppError::InternalError("Database error".to_string())
        })?
        .ok_or_else(|| {
            error!("User not found: {}", session.user_id);
            AppError::InternalError("User not found".to_string())
        })?;

    if !user.enabled {
        warn!("User disabled: {}", user.user_id);
        return Err(AppError::Unauthorized("User disabled".to_string()));
    }

    // Generate new access token
    let access_token = state
        .jwt_manager
        .generate_access_token(
            &user.user_id,
            &session.session_id,
            &session.tenant_id,
            user.permissions.clone(),
        )
        .map_err(|e| {
            error!("Failed to generate access token: {}", e);
            AppError::InternalError("Token generation failed".to_string())
        })?;

    // Generate new refresh token (token rotation)
    let new_refresh_token = state
        .jwt_manager
        .generate_refresh_token(&user.user_id, &session.session_id, &session.tenant_id)
        .map_err(|e| {
            error!("Failed to generate refresh token: {}", e);
            AppError::InternalError("Token generation failed".to_string())
        })?;

    // Update session with new refresh token hash
    let new_token_hash = hash_token(&new_refresh_token);
    let mut updated_session = session.clone();
    updated_session.refresh_token_hash = new_token_hash;
    updated_session.last_accessed = Utc::now();

    state.storage.update_session(&updated_session).await.map_err(|e| {
        error!("Failed to update session: {}", e);
        AppError::InternalError("Session update failed".to_string())
    })?;

    // Update cache
    let _ = state
        .cache
        .cache_session(
            &session.session_id,
            &updated_session,
            state.config.refresh_token_ttl_secs,
        )
        .await;

    // Revoke old refresh token (add to blacklist)
    let old_token_hash = session.refresh_token_hash.clone();
    let _ = state
        .cache
        .revoke_token(&old_token_hash, state.config.refresh_token_ttl_secs)
        .await;

    // Log token refresh
    log_audit_event(
        &state,
        AuditEventType::TokenRefresh,
        Some(user.user_id.clone()),
        Some(session.session_id.clone()),
        Some(session.tenant_id.clone()),
        true,
    )
    .await;

    info!("Token refreshed for user: {}", user.user_id);

    Ok(Json(RefreshResponse {
        access_token,
        refresh_token: new_refresh_token,
        expires_in: state.config.access_token_ttl_secs,
    }))
}

/// Hash a token using SHA256
fn hash_token(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Log audit event
async fn log_audit_event(
    state: &AppState,
    event_type: AuditEventType,
    user_id: Option<String>,
    session_id: Option<String>,
    tenant_id: Option<String>,
    success: bool,
) {
    let log = AuditLog {
        id: Uuid::new_v4(),
        timestamp: Utc::now(),
        event_type,
        user_id,
        session_id,
        tenant_id,
        ip_address: None,
        user_agent: None,
        success,
        error_message: None,
        metadata: serde_json::json!({}),
    };

    if let Err(e) = state.storage.log_audit(&log).await {
        error!("Failed to log audit event: {}", e);
    }
}
