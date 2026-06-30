use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_listen_addr")]
    pub upload_proxy_listen_addr: String,

    #[serde(default = "default_max_upload_size")]
    pub upload_proxy_max_upload_size_bytes: u64,

    #[serde(default = "default_base_path")]
    pub upload_proxy_storage_base_path: String,

    #[serde(default = "default_enable_progress")]
    pub upload_proxy_enable_progress_tracking: bool,
}

impl Config {
    pub fn from_env() -> Self {
        dotenvy::dotenv().ok();
        envy::from_env().unwrap_or_else(|e| {
            eprintln!("Failed to parse config from env: {}", e);
            Self::default()
        })
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            upload_proxy_listen_addr: default_listen_addr(),
            upload_proxy_max_upload_size_bytes: default_max_upload_size(),
            upload_proxy_storage_base_path: default_base_path(),
            upload_proxy_enable_progress_tracking: default_enable_progress(),
        }
    }
}

fn default_listen_addr() -> String {
    "0.0.0.0:8090".into()
}

fn default_max_upload_size() -> u64 {
    10_737_418_240 // 10GB
}

fn default_base_path() -> String {
    "/var/uploads".into()
}

fn default_enable_progress() -> bool {
    true
}
