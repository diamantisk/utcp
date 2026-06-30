use crate::error::{FlowError, FlowResult};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Prompt Repository - loads and manages versioned prompts
pub struct PromptRepository {
    prompts: Arc<DashMap<String, String>>,
    prompt_repo_dir: PathBuf,
    index: PromptIndex,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PromptIndex {
    prompts: HashMap<String, PromptMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PromptMetadata {
    version: String,
    description: String,
    file: String,
    #[serde(default)]
    variables: Vec<String>,
}

impl PromptRepository {
    /// Create a new prompt repository from the specified directory
    pub fn new<P: AsRef<Path>>(prompt_repo_dir: P) -> FlowResult<Self> {
        let prompt_repo_dir = prompt_repo_dir.as_ref().to_path_buf();

        let mut repo = Self {
            prompts: Arc::new(DashMap::new()),
            prompt_repo_dir,
            index: PromptIndex::default(),
        };

        repo.load_index()?;
        repo.load_all_prompts()?;

        Ok(repo)
    }

    /// Load the prompts.yaml index file
    fn load_index(&mut self) -> FlowResult<()> {
        let index_path = self.prompt_repo_dir.join("prompts.yaml");

        if !index_path.exists() {
            warn!("Prompt index not found: {:?}", index_path);
            return Ok(());
        }

        let contents = std::fs::read_to_string(&index_path)?;
        self.index = serde_yaml::from_str(&contents)?;

        info!(
            "Loaded prompt index with {} entries",
            self.index.prompts.len()
        );
        Ok(())
    }

    /// Load all prompts referenced in the index
    fn load_all_prompts(&self) -> FlowResult<()> {
        for (key, metadata) in &self.index.prompts {
            let prompt_path = self.prompt_repo_dir.join(&metadata.file);

            if !prompt_path.exists() {
                warn!("Prompt file not found: {:?}", prompt_path);
                continue;
            }

            match std::fs::read_to_string(&prompt_path) {
                Ok(content) => {
                    self.prompts.insert(key.clone(), content);
                    debug!("Loaded prompt: {}", key);
                }
                Err(e) => {
                    warn!("Failed to load prompt from {:?}: {}", prompt_path, e);
                }
            }
        }

        info!("Loaded {} prompts", self.prompts.len());
        Ok(())
    }

    /// Get a prompt by key
    pub fn get_prompt(&self, key: &str) -> FlowResult<String> {
        self.prompts
            .get(key)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| FlowError::PromptNotFound(key.to_string()))
    }

    /// Get a prompt with variable substitution
    pub fn get_prompt_with_vars(
        &self,
        key: &str,
        vars: &HashMap<String, String>,
    ) -> FlowResult<String> {
        let template = self.get_prompt(key)?;
        let rendered = self.substitute_variables(&template, vars);
        Ok(rendered)
    }

    /// Simple variable substitution (supports {var_name} syntax)
    fn substitute_variables(&self, template: &str, vars: &HashMap<String, String>) -> String {
        let mut result = template.to_string();

        for (key, value) in vars {
            let placeholder = format!("{{{}}}", key);
            result = result.replace(&placeholder, value);
        }

        result
    }

    /// Get all loaded prompt keys
    pub fn list_prompts(&self) -> Vec<String> {
        self.prompts
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Reload all prompts (hot reload support)
    pub fn reload(&mut self) -> FlowResult<()> {
        self.prompts.clear();
        self.load_index()?;
        self.load_all_prompts()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn test_load_prompts() {
        let temp_dir = TempDir::new().unwrap();

        // Create prompts.yaml index
        let index_yaml = r#"
prompts:
  test/greeting:
    version: "1.0"
    description: "Greeting prompt"
    file: "test/greeting.txt"
    variables:
      - name
"#;

        fs::create_dir_all(temp_dir.path().join("test")).unwrap();
        fs::write(temp_dir.path().join("prompts.yaml"), index_yaml).unwrap();

        // Create prompt file
        let prompt_content = "Hello, {name}! Welcome to our service.";
        fs::write(temp_dir.path().join("test/greeting.txt"), prompt_content).unwrap();

        let repo = PromptRepository::new(temp_dir.path()).unwrap();

        let prompt = repo.get_prompt("test/greeting").unwrap();
        assert_eq!(prompt, prompt_content);
    }

    #[test]
    fn test_variable_substitution() {
        let temp_dir = TempDir::new().unwrap();

        let index_yaml = r#"
prompts:
  test/template:
    version: "1.0"
    description: "Template prompt"
    file: "test/template.txt"
    variables:
      - customer_name
      - order_id
"#;

        fs::create_dir_all(temp_dir.path().join("test")).unwrap();
        fs::write(temp_dir.path().join("prompts.yaml"), index_yaml).unwrap();

        let prompt_content = "Customer: {customer_name}\nOrder: {order_id}";
        fs::write(temp_dir.path().join("test/template.txt"), prompt_content).unwrap();

        let repo = PromptRepository::new(temp_dir.path()).unwrap();

        let mut vars = HashMap::new();
        vars.insert("customer_name".to_string(), "John Doe".to_string());
        vars.insert("order_id".to_string(), "12345".to_string());

        let rendered = repo.get_prompt_with_vars("test/template", &vars).unwrap();
        assert_eq!(rendered, "Customer: John Doe\nOrder: 12345");
    }

    #[test]
    fn test_prompt_not_found() {
        let temp_dir = TempDir::new().unwrap();
        let repo = PromptRepository::new(temp_dir.path()).unwrap();

        let result = repo.get_prompt("nonexistent");
        assert!(matches!(result, Err(FlowError::PromptNotFound(_))));
    }
}
