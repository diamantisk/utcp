use crate::handlers::login::{AppError, AppState};
use crate::jwt::JwtManager;
use crate::models::{ValidateRequest, ValidateResponse};
use axum::{extract::State, Json};
use std::sync::Arc;
use tracing::{debug, warn};

/// Validate token handler (internal use by orchestrator/gateway)
pub async fn validate_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ValidateRequest>,
) -> Result<Json<ValidateResponse>, AppError> {
    debug!("Token validation request");

    // Validate access token
    let claims = match state.jwt_manager.validate_access_token(&req.token) {
        Ok(c) => c,
        Err(e) => {
            warn!("Invalid access token: {}", e);
            return Ok(Json(ValidateResponse {
                valid: false,
                session_id: None,
                tenant_id: None,
                user_id: None,
                permissions: vec![],
            }));
        }
    };

    // Check if token is expired
    if JwtManager::is_expired(&claims) {
        warn!("Expired access token for session: {}", claims.session_id);
        return Ok(Json(ValidateResponse {
            valid: false,
            session_id: None,
            tenant_id: None,
            user_id: None,
            permissions: vec![],
        }));
    }

    // Check if session is revoked (from cache)
    match state.cache.get_cached_session(&claims.session_id).await {
        Ok(Some(session)) if session.revoked => {
            warn!("Token for revoked session: {}", claims.session_id);
            return Ok(Json(ValidateResponse {
                valid: false,
                session_id: None,
                tenant_id: None,
                user_id: None,
                permissions: vec![],
            }));
        }
        Ok(None) => {
            // Check database as fallback
            match state.storage.get_session(&claims.session_id).await {
                Ok(Some(session)) if session.revoked => {
                    warn!("Token for revoked session (from DB): {}", claims.session_id);
                    return Ok(Json(ValidateResponse {
                        valid: false,
                        session_id: None,
                        tenant_id: None,
                        user_id: None,
                        permissions: vec![],
                    }));
                }
                Ok(None) => {
                    warn!("Session not found: {}", claims.session_id);
                    return Ok(Json(ValidateResponse {
                        valid: false,
                        session_id: None,
                        tenant_id: None,
                        user_id: None,
                        permissions: vec![],
                    }));
                }
                Err(e) => {
                    warn!("Failed to check session: {}", e);
                    // Return valid=false on database errors for security
                    return Ok(Json(ValidateResponse {
                        valid: false,
                        session_id: None,
                        tenant_id: None,
                        user_id: None,
                        permissions: vec![],
                    }));
                }
                _ => {}
            }
        }
        Err(e) => {
            warn!("Failed to check session cache: {}", e);
            // Continue - fallback to database check above
        }
        _ => {}
    }

    debug!("Token valid for user: {}", claims.sub);

    Ok(Json(ValidateResponse {
        valid: true,
        session_id: Some(claims.session_id),
        tenant_id: Some(claims.tenant_id),
        user_id: Some(claims.sub),
        permissions: claims.permissions,
    }))
}
