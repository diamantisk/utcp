use crate::backend::StorageBackend;
use std::collections::HashMap;
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub enum HealthStatus {
    Healthy,
    Unhealthy {
        error: String,
        last_checked: std::time::SystemTime,
    },
}

pub struct BackendHealthMonitor {
    health_status: std::sync::Arc<tokio::sync::RwLock<HashMap<String, HealthStatus>>>,
}

impl BackendHealthMonitor {
    pub fn new() -> Self {
        Self {
            health_status: std::sync::Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        }
    }

    pub async fn check_backend_health(&self, backend: &dyn StorageBackend) -> Result<(), String> {
        // Use backend's native health check
        match backend.health_check().await {
            Ok(status) if status.healthy => {
                let mut status_map = self.health_status.write().await;
                status_map.insert(backend.backend_id().to_string(), HealthStatus::Healthy);
                Ok(())
            }
            Ok(status) => {
                let mut status_map = self.health_status.write().await;
                status_map.insert(
                    backend.backend_id().to_string(),
                    HealthStatus::Unhealthy {
                        error: status
                            .error_message
                            .unwrap_or_else(|| "Unknown error".to_string()),
                        last_checked: std::time::SystemTime::now(),
                    },
                );
                Err(status
                    .error_message
                    .unwrap_or_else(|| "Unknown error".to_string()))
            }
            Err(e) => {
                let mut status_map = self.health_status.write().await;
                status_map.insert(
                    backend.backend_id().to_string(),
                    HealthStatus::Unhealthy {
                        error: e.to_string(),
                        last_checked: std::time::SystemTime::now(),
                    },
                );
                Err(e.to_string())
            }
        }
    }

    pub async fn is_backend_healthy(&self, backend_id: &str) -> bool {
        let status_map = self.health_status.read().await;
        match status_map.get(backend_id) {
            Some(HealthStatus::Healthy) => true,
            Some(HealthStatus::Unhealthy { .. }) => false,
            None => {
                // If not tracked, assume healthy until proven otherwise
                true
            }
        }
    }

    pub async fn get_healthy_backends(&self, all_backends: Vec<String>) -> Vec<String> {
        let mut healthy = Vec::new();
        for backend_id in all_backends {
            if self.is_backend_healthy(&backend_id).await {
                healthy.push(backend_id);
            }
        }
        healthy
    }

    pub async fn start_monitoring_with_configs(
        &self,
        backend_configs: Vec<crate::config::BackendConfig>,
        check_interval_seconds: u64,
    ) {
        let health_status = self.health_status.clone();

        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(check_interval_seconds));

            loop {
                interval.tick().await;

                for config in &backend_configs {
                    let backend_id = config.id.clone();

                    // Create temporary backend instance for health check
                    match crate::backend::create_backend(config.clone()).await {
                        Ok(temp_backend) => match temp_backend.health_check().await {
                            Ok(status) if status.healthy => {
                                let mut status_map = health_status.write().await;
                                status_map.insert(backend_id, HealthStatus::Healthy);
                            }
                            Ok(status) => {
                                let mut status_map = health_status.write().await;
                                status_map.insert(
                                    backend_id,
                                    HealthStatus::Unhealthy {
                                        error: status
                                            .error_message
                                            .unwrap_or_else(|| "Unknown error".to_string()),
                                        last_checked: std::time::SystemTime::now(),
                                    },
                                );
                                warn!(
                                    "Backend {} health check failed: {}",
                                    config.id,
                                    status.error_message.unwrap_or_default()
                                );
                            }
                            Err(e) => {
                                let mut status_map = health_status.write().await;
                                status_map.insert(
                                    backend_id,
                                    HealthStatus::Unhealthy {
                                        error: e.to_string(),
                                        last_checked: std::time::SystemTime::now(),
                                    },
                                );
                                warn!("Backend {} health check failed: {}", config.id, e);
                            }
                        },
                        Err(e) => {
                            let mut status_map = health_status.write().await;
                            status_map.insert(
                                config.id.clone(),
                                HealthStatus::Unhealthy {
                                    error: e.to_string(),
                                    last_checked: std::time::SystemTime::now(),
                                },
                            );
                            warn!(
                                "Backend {} failed to create for health check: {}",
                                config.id, e
                            );
                        }
                    }
                }

                info!(
                    "Completed health check for {} backends",
                    backend_configs.len()
                );
            }
        });
    }
}
