use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GeminiConfig {
    pub api_key: Option<String>,
    pub tools: HashMap<String, ToolEntry>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ToolEntry {
    pub enabled: bool,
    pub model: String,
    pub alias: String,
    pub description: String,
    pub tags: Vec<String>,
    #[serde(default)]
    pub default_params: serde_json::Value,
}

pub fn load_config(path: &str) -> Result<GeminiConfig> {
    let content = std::fs::read_to_string(path)?;
    let config: GeminiConfig = serde_yaml::from_str(&content)?;
    Ok(config)
}
