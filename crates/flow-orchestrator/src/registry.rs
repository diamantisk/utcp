use crate::error::{FlowError, FlowResult};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Flow Registry - loads and manages flow definitions from YAML files
pub struct FlowRegistry {
    flows: Arc<DashMap<String, FlowDefinition>>,
    flows_dir: PathBuf,
}

/// Complete flow definition parsed from YAML
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowDefinition {
    pub flow: FlowMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowMetadata {
    pub name: String,
    pub description: String,
    #[serde(default = "default_version")]
    pub version: String,

    #[serde(default)]
    pub inputs: Vec<FlowParameter>,

    #[serde(default)]
    pub outputs: Vec<FlowParameter>,

    pub script: String,

    #[serde(default)]
    pub helpers: String,

    #[serde(default)]
    pub prompts: HashMap<String, String>,

    #[serde(default)]
    pub config: FlowConfig,

    #[serde(default)]
    pub tags: Vec<String>,

    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowParameter {
    pub name: String,

    #[serde(rename = "type")]
    pub param_type: String,

    #[serde(default)]
    pub required: bool,

    #[serde(default)]
    pub description: String,

    #[serde(default)]
    pub default_value: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FlowConfig {
    #[serde(default = "default_timeout")]
    pub timeout_seconds: u64,

    #[serde(default = "default_max_retries")]
    pub max_retries: u32,

    #[serde(default)]
    pub require_scope: Option<String>,

    #[serde(default)]
    pub allowed_scopes: Vec<String>,

    /// Default LLM tool to use for this flow (e.g., "ollama.chat.llama3.1-8b.v1")
    #[serde(default)]
    pub default_llm: Option<String>,

    /// Tenant-specific LLM mappings: {"tenant_a": "ollama.chat.gpt4.v1", ...}
    #[serde(default)]
    pub tenant_llms: HashMap<String, String>,

    /// Fallback LLM if default/tenant-specific not available
    #[serde(default)]
    pub fallback_llm: Option<String>,
}

fn default_version() -> String {
    "1.0.0".to_string()
}

fn default_timeout() -> u64 {
    300 // 5 minutes
}

fn default_max_retries() -> u32 {
    3
}

fn default_true() -> bool {
    true
}

impl FlowRegistry {
    /// Create a new flow registry that loads from the specified directory
    pub fn new<P: AsRef<Path>>(flows_dir: P) -> FlowResult<Self> {
        let flows_dir = flows_dir.as_ref().to_path_buf();
        let registry = Self {
            flows: Arc::new(DashMap::new()),
            flows_dir,
        };
        registry.load_all_flows()?;
        Ok(registry)
    }

    /// Load all flow definitions from YAML files in the flows directory
    pub fn load_all_flows(&self) -> FlowResult<()> {
        if !self.flows_dir.exists() {
            warn!("Flows directory does not exist: {:?}", self.flows_dir);
            return Ok(());
        }

        info!("Loading flows from: {:?}", self.flows_dir);

        let entries = std::fs::read_dir(&self.flows_dir)?;

        for entry in entries {
            let entry = entry?;
            let path = entry.path();

            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("yaml") {
                match self.load_flow_file(&path) {
                    Ok(flow_def) => {
                        let name = flow_def.flow.name.clone();
                        self.flows.insert(name.clone(), flow_def);
                        debug!("Loaded flow: {}", name);
                    }
                    Err(e) => {
                        warn!("Failed to load flow from {:?}: {}", path, e);
                    }
                }
            }
        }

        info!("Loaded {} flows", self.flows.len());
        Ok(())
    }

    /// Load a single flow definition from a YAML file
    fn load_flow_file(&self, path: &Path) -> FlowResult<FlowDefinition> {
        let contents = std::fs::read_to_string(path)?;
        let flow_def: FlowDefinition = serde_yaml::from_str(&contents)?;

        // Validate flow definition
        self.validate_flow(&flow_def)?;

        Ok(flow_def)
    }

    /// Validate a flow definition
    fn validate_flow(&self, flow_def: &FlowDefinition) -> FlowResult<()> {
        let flow = &flow_def.flow;

        // Check required fields
        if flow.name.is_empty() {
            return Err(FlowError::InvalidFlowDefinition(
                "Flow name is required".to_string(),
            ));
        }

        if flow.script.is_empty() {
            return Err(FlowError::InvalidFlowDefinition(
                "Flow script is required".to_string(),
            ));
        }

        // Validate input parameters
        for input in &flow.inputs {
            if input.name.is_empty() {
                return Err(FlowError::InvalidFlowDefinition(
                    "Input parameter name is required".to_string(),
                ));
            }
        }

        // Validate output parameters
        for output in &flow.outputs {
            if output.name.is_empty() {
                return Err(FlowError::InvalidFlowDefinition(
                    "Output parameter name is required".to_string(),
                ));
            }
        }

        // Validate Rhai syntax (basic check)
        let engine = rhai::Engine::new();
        let combined_script = format!("{}\n\n{}", flow.helpers, flow.script);

        if let Err(e) = engine.compile(&combined_script) {
            return Err(FlowError::InvalidFlowDefinition(format!(
                "Rhai syntax error: {}",
                e
            )));
        }

        Ok(())
    }

    /// Get a flow definition by name
    pub fn get_flow(&self, name: &str) -> FlowResult<FlowDefinition> {
        self.flows
            .get(name)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| FlowError::FlowNotFound(name.to_string()))
    }

    /// List all available flows
    pub fn list_flows(&self) -> Vec<FlowDefinition> {
        self.flows
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// List flows matching query and tags
    pub fn list_flows_filtered(&self, query: Option<&str>, tags: &[String]) -> Vec<FlowDefinition> {
        self.flows
            .iter()
            .filter(|entry| {
                let flow = &entry.value().flow;

                // Filter by query (name or description)
                if let Some(q) = query {
                    let q_lower = q.to_lowercase();
                    if !flow.name.to_lowercase().contains(&q_lower)
                        && !flow.description.to_lowercase().contains(&q_lower)
                    {
                        return false;
                    }
                }

                // Filter by tags
                if !tags.is_empty() {
                    if !tags.iter().any(|tag| flow.tags.contains(tag)) {
                        return false;
                    }
                }

                true
            })
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Reload all flows (hot reload support)
    pub fn reload(&self) -> FlowResult<()> {
        self.flows.clear();
        self.load_all_flows()
    }

    /// Add or update a flow definition
    pub fn upsert_flow(&self, flow_def: FlowDefinition) -> FlowResult<()> {
        self.validate_flow(&flow_def)?;
        let name = flow_def.flow.name.clone();
        self.flows.insert(name, flow_def);
        Ok(())
    }

    /// Remove a flow definition
    pub fn remove_flow(&self, name: &str) -> bool {
        self.flows.remove(name).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn test_load_valid_flow() {
        let temp_dir = TempDir::new().unwrap();
        let flow_path = temp_dir.path().join("test_flow.yaml");

        let flow_yaml = r#"
flow:
  name: test_flow.v1
  description: "Test flow"
  version: "1.0.0"

  inputs:
    - name: user_message
      type: string
      required: true

  outputs:
    - name: response
      type: string

  script: |
    let msg = context.inputs.user_message;
    return #{response: msg};

  config:
    timeout_seconds: 60
"#;

        fs::write(&flow_path, flow_yaml).unwrap();

        let registry = FlowRegistry::new(temp_dir.path()).unwrap();
        let flow = registry.get_flow("test_flow.v1").unwrap();

        assert_eq!(flow.flow.name, "test_flow.v1");
        assert_eq!(flow.flow.inputs.len(), 1);
        assert_eq!(flow.flow.outputs.len(), 1);
        assert_eq!(flow.flow.config.timeout_seconds, 60);
    }

    #[test]
    fn test_invalid_flow_missing_name() {
        let temp_dir = TempDir::new().unwrap();
        let flow_path = temp_dir.path().join("invalid_flow.yaml");

        let flow_yaml = r#"
flow:
  description: "Invalid flow"
  script: |
    return #{};
"#;

        fs::write(&flow_path, flow_yaml).unwrap();

        let result = FlowRegistry::new(temp_dir.path());
        // Should load but skip invalid flow
        assert!(result.is_ok());
    }

    #[test]
    fn test_filter_flows_by_tags() {
        let temp_dir = TempDir::new().unwrap();

        let flow1 = r#"
flow:
  name: flow1.v1
  description: "Flow 1"
  tags: ["customer_support", "refund"]
  script: |
    return #{};
"#;

        let flow2 = r#"
flow:
  name: flow2.v1
  description: "Flow 2"
  tags: ["content_generation"]
  script: |
    return #{};
"#;

        fs::write(temp_dir.path().join("flow1.yaml"), flow1).unwrap();
        fs::write(temp_dir.path().join("flow2.yaml"), flow2).unwrap();

        let registry = FlowRegistry::new(temp_dir.path()).unwrap();

        let filtered = registry.list_flows_filtered(None, &["customer_support".to_string()]);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].flow.name, "flow1.v1");
    }
}
