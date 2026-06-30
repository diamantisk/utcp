use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct DeepSeekConfig {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub tools: BTreeMap<String, ToolEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToolEntry {
    #[serde(default)]
    pub enabled: bool,
    pub model: String,
    pub alias: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub default_params: serde_json::Value,
}

pub fn load_config<P: AsRef<Path>>(path: P) -> anyhow::Result<DeepSeekConfig> {
    let data = fs::read_to_string(path)?;
    let config: DeepSeekConfig = serde_yaml::from_str(&data)?;
    Ok(config)
}
