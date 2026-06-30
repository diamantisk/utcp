use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::RwLock;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct UploadSession {
    pub session_id: String,
    pub key: String,
    pub backend_id: String,
    pub bucket: String,
    pub user_id: String,
    pub filename: String,
    pub size_bytes: Option<u64>,
    pub content_type: String,
    pub created_at: SystemTime,
    pub expires_at: SystemTime,
    pub status: UploadStatus,
    pub progress: f32, // 0.0 to 1.0
    pub callback_webhook_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum UploadStatus {
    Initialized,
    UrlGenerated,
    Uploading,
    Completed,
    Failed { error: String },
    Expired,
}

pub struct UploadSessionManager {
    sessions: Arc<RwLock<HashMap<String, UploadSession>>>,
    ttl_seconds: u64,
}

impl UploadSessionManager {
    pub fn new(ttl_seconds: u64) -> Self {
        let manager = Self {
            sessions: Arc::new(RwLock::new(HashMap::new())),
            ttl_seconds,
        };

        // Start cleanup task
        manager.start_cleanup_task();

        manager
    }

    pub async fn create_session(
        &self,
        key: String,
        backend_id: String,
        bucket: String,
        user_id: String,
        filename: String,
        size_bytes: Option<u64>,
        content_type: String,
        callback_webhook_url: Option<String>,
    ) -> UploadSession {
        let session_id = Uuid::new_v4().to_string();
        let now = SystemTime::now();
        let expires_at = now + Duration::from_secs(self.ttl_seconds);

        let session = UploadSession {
            session_id: session_id.clone(),
            key,
            backend_id,
            bucket,
            user_id: user_id.clone(),
            filename,
            size_bytes,
            content_type,
            created_at: now,
            expires_at,
            status: UploadStatus::Initialized,
            progress: 0.0,
            callback_webhook_url,
        };

        {
            let mut sessions = self.sessions.write().await;
            sessions.insert(session_id.clone(), session.clone());
        }

        info!(
            "Created upload session {} for user {} key {}",
            session_id, user_id, session.key
        );
        session
    }

    pub async fn update_session_status(&self, session_id: &str, status: UploadStatus) {
        let mut sessions = self.sessions.write().await;
        if let Some(session) = sessions.get_mut(session_id) {
            session.status = status.clone();
            info!("Updated session {} status to {:?}", session_id, status);
        }
    }

    pub async fn update_session_progress(&self, session_id: &str, progress: f32) {
        let mut sessions = self.sessions.write().await;
        if let Some(session) = sessions.get_mut(session_id) {
            session.progress = progress.clamp(0.0, 1.0);
            info!(
                "Updated session {} progress to {:.2}%",
                session_id,
                progress * 100.0
            );
        }
    }

    pub async fn get_session(&self, session_id: &str) -> Option<UploadSession> {
        let sessions = self.sessions.read().await;
        sessions.get(session_id).cloned()
    }

    pub async fn complete_session(&self, session_id: &str) -> Option<UploadSession> {
        let mut sessions = self.sessions.write().await;
        if let Some(mut session) = sessions.remove(session_id) {
            session.status = UploadStatus::Completed;
            info!("Completed upload session {}", session_id);
            Some(session)
        } else {
            None
        }
    }

    pub async fn fail_session(&self, session_id: &str, error: String) {
        let mut sessions = self.sessions.write().await;
        if let Some(session) = sessions.get_mut(session_id) {
            session.status = UploadStatus::Failed { error };
            warn!("Failed upload session {}: {:?}", session_id, session.status);
        }
    }

    fn start_cleanup_task(&self) {
        let sessions = self.sessions.clone();
        let _ttl_seconds = self.ttl_seconds;

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60)); // Check every minute

            loop {
                interval.tick().await;

                let now = SystemTime::now();
                let mut sessions_guard = sessions.write().await;
                let expired_keys: Vec<String> = sessions_guard
                    .iter()
                    .filter(|(_, session)| session.expires_at < now)
                    .map(|(key, _)| key.clone())
                    .collect();

                let expired_count = expired_keys.len();
                for key in expired_keys {
                    if let Some(mut session) = sessions_guard.remove(&key) {
                        session.status = UploadStatus::Expired;
                        info!("Cleaned up expired session {}: {:?}", key, session.status);
                    }
                }

                if expired_count > 0 {
                    info!("Cleaned up {} expired upload sessions", expired_count);
                }
            }
        });
    }
}

// Global instance for the application
lazy_static::lazy_static! {
    pub static ref SESSION_MANAGER: UploadSessionManager = UploadSessionManager::new(3600); // 1 hour default TTL
}
