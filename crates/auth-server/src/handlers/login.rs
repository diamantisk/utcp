use crate::config::Config;
use crate::jwt::JwtManager;
use crate::models::{AuditEventType, AuditLog, ErrorResponse, LoginRequest, LoginResponse, Session};
use crate::storage::{CacheBackend, StorageBackend};
use argon2::{Argon2, PasswordHash, PasswordVerifier};
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{Duration, Utc};
use std::sync::Arc;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Shared application state
pub struct AppState {
    pub config: Config,
    pub jwt_manager: JwtManager,
    pub storage: Arc<dyn StorageBackend>,
    pub cache: Arc<dyn CacheBackend>,
}

/// Login handler
pub async fn login_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<LoginRequest>,
) -> Result<Json<LoginResponse>, AppError> {
    info!("Login attempt for user: {}", req.username);

    let tenant_id = req.tenant_id.unwrap_or_else(|| "default".to_string());

    // Get user from database
    let user = state
        .storage
        .get_user(&req.username, &tenant_id)
        .await
        .map_err(|e| {
            error!("Failed to fetch user: {}", e);
            AppError::InternalError("Database error".to_string())
        })?;

    let user = match user {
        Some(u) if u.enabled => u,
        Some(_) => {
            warn!("Login attempt for disabled user: {}", req.username);
            log_audit_event(
                &state,
                AuditEventType::LoginFailed,
                None,
                None,
                Some(tenant_id.clone()),
                false,
                Some("User disabled".to_string()),
            )
            .await;
            return Err(AppError::Unauthorized("Invalid credentials".to_string()));
        }
        None => {
            warn!("Login attempt for non-existent user: {}", req.username);
            log_audit_event(
                &state,
                AuditEventType::LoginFailed,
                None,
                None,
                Some(tenant_id.clone()),
                false,
                Some("User not found".to_string()),
            )
            .await;
            return Err(AppError::Unauthorized("Invalid credentials".to_string()));
        }
    };

    // Verify password
    let parsed_hash = PasswordHash::new(&user.password_hash).map_err(|e| {
        error!("Invalid password hash for user {}: {}", req.username, e);
        AppError::InternalError("Invalid password hash".to_string())
    })?;

    if Argon2::default()
        .verify_password(req.password.as_bytes(), &parsed_hash)
        .is_err()
    {
        warn!("Invalid password for user: {}", req.username);
        log_audit_event(
            &state,
            AuditEventType::LoginFailed,
            Some(user.user_id.clone()),
            None,
            Some(tenant_id.clone()),
            false,
            Some("Invalid password".to_string()),
        )
        .await;
        return Err(AppError::Unauthorized("Invalid credentials".to_string()));
    }

    // Check max sessions per user
    let existing_sessions = state
        .storage
        .get_user_sessions(&user.user_id)
        .await
        .map_err(|e| {
            error!("Failed to fetch user sessions: {}", e);
            AppError::InternalError("Database error".to_string())
        })?;

    if existing_sessions.len() >= state.config.max_sessions_per_user {
        warn!(
            "User {} exceeded max sessions ({})",
            user.user_id, state.config.max_sessions_per_user
        );
        // Revoke oldest session
        if let Some(oldest) = existing_sessions.last() {
            let _ = state.storage.revoke_session(&oldest.session_id).await;
            let _ = state.cache.invalidate_session(&oldest.session_id).await;
        }
    }

    // Generate session
    let session_id = JwtManager::generate_session_id();
    let access_token = state
        .jwt_manager
        .generate_access_token(&user.user_id, &session_id, &tenant_id, user.permissions.clone())
        .map_err(|e| {
            error!("Failed to generate access token: {}", e);
            AppError::InternalError("Token generation failed".to_string())
        })?;

    let refresh_token = state
        .jwt_manager
        .generate_refresh_token(&user.user_id, &session_id, &tenant_id)
        .map_err(|e| {
            error!("Failed to generate refresh token: {}", e);
            AppError::InternalError("Token generation failed".to_string())
        })?;

    // Hash refresh token for storage
    let refresh_token_hash = hash_token(&refresh_token);

    // Create session
    let session = Session {
        session_id: session_id.clone(),
        user_id: user.user_id.clone(),
        tenant_id: tenant_id.clone(),
        refresh_token_hash,
        created_at: Utc::now(),
        expires_at: Utc::now() + Duration::seconds(state.config.refresh_token_ttl_secs),
        last_accessed: Utc::now(),
        revoked: false,
        user_agent: None, // TODO: Extract from request headers
        ip_address: None, // TODO: Extract from request
    };

    // Store session in database
    state.storage.create_session(&session).await.map_err(|e| {
        error!("Failed to store session: {}", e);
        AppError::InternalError("Session creation failed".to_string())
    })?;

    // Cache session in Redis
    let _ = state
        .cache
        .cache_session(&session_id, &session, state.config.refresh_token_ttl_secs)
        .await;

    // Log successful login
    log_audit_event(
        &state,
        AuditEventType::Login,
        Some(user.user_id.clone()),
        Some(session_id.clone()),
        Some(tenant_id.clone()),
        true,
        None,
    )
    .await;

    info!("Successful login for user: {}", req.username);

    Ok(Json(LoginResponse {
        access_token,
        refresh_token,
        session_id,
        tenant_id,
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
    error_message: Option<String>,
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
        error_message,
        metadata: serde_json::json!({}),
    };

    if let Err(e) = state.storage.log_audit(&log).await {
        error!("Failed to log audit event: {}", e);
    }
}

/// Application errors
#[derive(Debug)]
pub enum AppError {
    Unauthorized(String),
    BadRequest(String),
    InternalError(String),
    RateLimited(String),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, error, message) = match self {
            AppError::Unauthorized(msg) => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                msg,
            ),
            AppError::BadRequest(msg) => (
                StatusCode::BAD_REQUEST,
                "bad_request",
                msg,
            ),
            AppError::InternalError(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                msg,
            ),
            AppError::RateLimited(msg) => (
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                msg,
            ),
        };

        let body = Json(ErrorResponse::new(error, &message));
        (status, body).into_response()
    }
}
