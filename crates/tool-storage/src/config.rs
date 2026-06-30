use anyhow::Result;
use serde::{Deserialize, Serialize};

/// Main configuration structure
#[derive(Debug, Clone, Deserialize)]
pub struct StorageWorkerConfig {
    pub backends: Vec<BackendConfig>,
    pub routing: RoutingConfig,
}

/// Backend configuration (S3-compatible)
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BackendConfig {
    pub id: String,
    #[serde(rename = "type")]
    pub backend_type: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub bucket: String,
    pub credentials: BackendCredentials,
    pub max_file_size_bytes: u64,
    pub allowed_content_types: Vec<String>,
    pub presigned_url_expiry_seconds: u64,
    pub cost_per_gb: f64,
    pub performance_tier: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BackendCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RoutingConfig {
    pub default_backend: String,
    pub script_path: String,
    pub enable_hot_reload: bool,
    #[serde(default = "default_hot_reload_interval")]
    pub hot_reload_interval_seconds: u64,
}

fn default_hot_reload_interval() -> u64 {
    60
}

impl BackendCredentials {
    /// Expand ${ENV_VAR} syntax in credentials
    pub fn expand_env_vars(&mut self) -> Result<()> {
        self.access_key_id = Self::expand(&self.access_key_id)?;
        self.secret_access_key = Self::expand(&self.secret_access_key)?;
        Ok(())
    }

    fn expand(value: &str) -> Result<String> {
        if value.starts_with("${") && value.ends_with("}") {
            let var_name = &value[2..value.len() - 1];
            std::env::var(var_name)
                .map_err(|_| anyhow::anyhow!("Environment variable {} not found", var_name))
        } else {
            Ok(value.to_string())
        }
    }
}

impl StorageWorkerConfig {
    pub async fn load(path: &str) -> Result<Self> {
        let content = tokio::fs::read_to_string(path).await?;
        let mut config: Self = serde_yaml::from_str(&content)?;

        // Expand env vars in all backends
        for backend in &mut config.backends {
            backend.credentials.expand_env_vars()?;
        }

        Ok(config)
    }
}
