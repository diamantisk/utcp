use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OpenAIConfig {
    pub api_key: Option<String>,
    pub api_base: Option<String>,
    pub tools: HashMap<String, ToolEntry>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ToolType {
    Chat {
        model: String,
    },
    Whisper {
        #[serde(default = "default_whisper_model")]
        model: String,
    },
    #[allow(dead_code)]
    Dalle {
        #[serde(default = "default_dalle_model")]
        model: String,
    },
    #[allow(dead_code)]
    Tts {
        #[serde(default = "default_tts_model")]
        model: String,
    },
    #[allow(dead_code)]
    Embeddings {
        #[serde(default = "default_embeddings_model")]
        model: String,
    },
}

fn default_whisper_model() -> String {
    "whisper-1".to_string()
}

fn default_dalle_model() -> String {
    "dall-e-3".to_string()
}

fn default_tts_model() -> String {
    "tts-1".to_string()
}

fn default_embeddings_model() -> String {
    "text-embedding-3-small".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ToolEntry {
    pub enabled: bool,
    #[serde(flatten)]
    pub tool_type: ToolType,
    pub alias: String,
    pub description: String,
    pub tags: Vec<String>,
    #[serde(default)]
    pub default_params: serde_json::Value,
    #[serde(default)]
    pub scope: Option<String>, // Optional tenant scope for multi-tenancy
}

// Legacy support: fallback to old config format if new format fails
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LegacyToolEntry {
    pub enabled: bool,
    pub model: String,
    pub alias: String,
    pub description: String,
    pub tags: Vec<String>,
    #[serde(default)]
    pub default_params: serde_json::Value,
}

impl From<LegacyToolEntry> for ToolEntry {
    fn from(legacy: LegacyToolEntry) -> Self {
        ToolEntry {
            enabled: legacy.enabled,
            tool_type: ToolType::Chat {
                model: legacy.model,
            },
            alias: legacy.alias,
            description: legacy.description,
            tags: legacy.tags,
            default_params: legacy.default_params,
            scope: None,
        }
    }
}

impl ToolEntry {
    pub fn model(&self) -> &str {
        match &self.tool_type {
            ToolType::Chat { model } => model,
            ToolType::Whisper { model } => model,
            ToolType::Dalle { model } => model,
            ToolType::Tts { model } => model,
            ToolType::Embeddings { model } => model,
        }
    }

    pub fn is_chat(&self) -> bool {
        matches!(self.tool_type, ToolType::Chat { .. })
    }

    pub fn is_whisper(&self) -> bool {
        matches!(self.tool_type, ToolType::Whisper { .. })
    }

    pub fn is_embeddings(&self) -> bool {
        matches!(self.tool_type, ToolType::Embeddings { .. })
    }
}

pub fn load_config(path: &str) -> Result<OpenAIConfig> {
    let content = std::fs::read_to_string(path)?;
    let config: OpenAIConfig = serde_yaml::from_str(&content)?;
    Ok(config)
}
