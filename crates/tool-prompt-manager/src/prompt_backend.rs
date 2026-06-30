use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

pub type PromptId = Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptTemplate {
    pub id: PromptId,
    pub namespace: String,
    pub name: String,
    pub version: u32,
    pub content: String,
    pub variables: Vec<String>,
    pub tenant_id: Option<String>,
    pub metadata: PromptMetadata,
    pub created_at: i64,
    pub updated_at: i64,
    pub is_deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PromptMetadata {
    pub description: String,
    pub tags: Vec<String>,
    pub model_hints: Vec<String>,
    pub performance_score: Option<f32>,
    pub usage_count: u64,
    pub author: Option<String>,
}

#[derive(Debug, Error)]
pub enum PromptError {
    #[error("Prompt not found: {0}")]
    NotFound(String),

    #[error("Invalid input: {0}")]
    InvalidInput(String),

    #[error("Backend error: {0}")]
    Backend(String),

    #[error("Version conflict: {0}")]
    VersionConflict(String),
}

#[async_trait]
pub trait PromptBackend: Send + Sync {
    async fn store(&self, template: PromptTemplate) -> Result<PromptId, PromptError>;

    async fn retrieve(
        &self,
        namespace: &str,
        name: &str,
        version: Option<u32>,
        tenant_id: Option<&str>,
    ) -> Result<PromptTemplate, PromptError>;

    async fn list(
        &self,
        namespace: Option<&str>,
        tenant_id: Option<&str>,
    ) -> Result<Vec<PromptTemplate>, PromptError>;

    async fn update(
        &self,
        namespace: &str,
        name: &str,
        content: String,
        tenant_id: Option<&str>,
    ) -> Result<PromptTemplate, PromptError>;

    async fn delete(
        &self,
        namespace: &str,
        name: &str,
        tenant_id: Option<&str>,
    ) -> Result<(), PromptError>;

    async fn search(
        &self,
        query: &str,
        namespace: Option<&str>,
        tenant_id: Option<&str>,
    ) -> Result<Vec<PromptTemplate>, PromptError>;

    async fn increment_usage(
        &self,
        namespace: &str,
        name: &str,
        tenant_id: Option<&str>,
    ) -> Result<(), PromptError>;
}

/// In-memory backend for development and testing
pub struct InMemoryPromptBackend {
    prompts: Arc<DashMap<PromptId, PromptTemplate>>,
    /// Index: (namespace, name, tenant_id) -> list of versions
    index: Arc<DashMap<(String, String, Option<String>), Vec<u32>>>,
}

impl InMemoryPromptBackend {
    pub fn new() -> Self {
        Self {
            prompts: Arc::new(DashMap::new()),
            index: Arc::new(DashMap::new()),
        }
    }

    fn key(
        namespace: &str,
        name: &str,
        tenant_id: Option<&str>,
    ) -> (String, String, Option<String>) {
        (
            namespace.to_string(),
            name.to_string(),
            tenant_id.map(|s| s.to_string()),
        )
    }

    fn extract_variables(content: &str) -> Vec<String> {
        let mut vars = Vec::new();
        let mut chars = content.chars().peekable();

        while let Some(c) = chars.next() {
            if c == '{' {
                if let Some(&'{') = chars.peek() {
                    chars.next(); // consume second '{'
                    let mut var_name = String::new();
                    let mut found_close = false;

                    while let Some(ch) = chars.next() {
                        if ch == '}' {
                            if let Some(&'}') = chars.peek() {
                                chars.next(); // consume second '}'
                                found_close = true;
                                break;
                            }
                        }
                        var_name.push(ch);
                    }

                    if found_close {
                        let trimmed = var_name.trim();
                        // Remove any helper syntax (e.g., #if, #each)
                        let clean_var = trimmed
                            .split_whitespace()
                            .next()
                            .unwrap_or(trimmed)
                            .trim_start_matches('#')
                            .trim_start_matches('/')
                            .to_string();

                        if !clean_var.is_empty() && !vars.contains(&clean_var) {
                            vars.push(clean_var);
                        }
                    }
                }
            }
        }

        vars
    }
}

impl Default for InMemoryPromptBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl PromptBackend for InMemoryPromptBackend {
    async fn store(&self, mut template: PromptTemplate) -> Result<PromptId, PromptError> {
        // Validate input
        if template.namespace.is_empty() {
            return Err(PromptError::InvalidInput(
                "namespace cannot be empty".into(),
            ));
        }
        if template.name.is_empty() {
            return Err(PromptError::InvalidInput("name cannot be empty".into()));
        }
        if template.content.is_empty() {
            return Err(PromptError::InvalidInput("content cannot be empty".into()));
        }

        // Extract variables from template
        if template.variables.is_empty() {
            template.variables = Self::extract_variables(&template.content);
        }

        // Check if this is a new prompt or update
        let key = Self::key(
            &template.namespace,
            &template.name,
            template.tenant_id.as_deref(),
        );
        let mut versions = self.index.entry(key.clone()).or_insert_with(Vec::new);

        // Auto-increment version if not specified
        if template.version == 0 {
            template.version = versions.value().iter().max().unwrap_or(&0) + 1;
        }

        // Check for version conflict
        if versions.value().contains(&template.version) {
            return Err(PromptError::VersionConflict(format!(
                "Version {} already exists for {}/{}",
                template.version, template.namespace, template.name
            )));
        }

        template.id = Uuid::now_v7();
        template.created_at = Utc::now().timestamp_millis();
        template.updated_at = template.created_at;
        template.is_deleted = false;

        let id = template.id;

        // Store prompt
        self.prompts.insert(id, template.clone());

        // Update index
        versions.push(template.version);

        Ok(id)
    }

    async fn retrieve(
        &self,
        namespace: &str,
        name: &str,
        version: Option<u32>,
        tenant_id: Option<&str>,
    ) -> Result<PromptTemplate, PromptError> {
        let key = Self::key(namespace, name, tenant_id);

        // Get versions for this prompt
        let versions = self
            .index
            .get(&key)
            .ok_or_else(|| PromptError::NotFound(format!("{}/{}", namespace, name)))?;

        // Determine which version to retrieve
        let target_version = match version {
            Some(v) => v,
            None => *versions
                .value()
                .iter()
                .max()
                .ok_or_else(|| PromptError::NotFound(format!("{}/{}", namespace, name)))?,
        };

        // Find the prompt with matching version
        for entry in self.prompts.iter() {
            let prompt = entry.value();
            if prompt.namespace == namespace
                && prompt.name == name
                && prompt.version == target_version
                && prompt.tenant_id == tenant_id.map(|s| s.to_string())
                && !prompt.is_deleted
            {
                return Ok(prompt.clone());
            }
        }

        Err(PromptError::NotFound(format!(
            "{}/{} version {}",
            namespace, name, target_version
        )))
    }

    async fn list(
        &self,
        namespace: Option<&str>,
        tenant_id: Option<&str>,
    ) -> Result<Vec<PromptTemplate>, PromptError> {
        let mut results = Vec::new();

        for entry in self.prompts.iter() {
            let prompt = entry.value();

            // Filter by namespace
            if let Some(ns) = namespace {
                if prompt.namespace != ns {
                    continue;
                }
            }

            // Filter by tenant_id
            if prompt.tenant_id != tenant_id.map(|s| s.to_string()) {
                continue;
            }

            // Skip deleted
            if prompt.is_deleted {
                continue;
            }

            results.push(prompt.clone());
        }

        // Sort by namespace, name, version descending
        results.sort_by(|a, b| {
            a.namespace
                .cmp(&b.namespace)
                .then_with(|| a.name.cmp(&b.name))
                .then_with(|| b.version.cmp(&a.version)) // descending
        });

        Ok(results)
    }

    async fn update(
        &self,
        namespace: &str,
        name: &str,
        content: String,
        tenant_id: Option<&str>,
    ) -> Result<PromptTemplate, PromptError> {
        // Retrieve latest version
        let latest = self.retrieve(namespace, name, None, tenant_id).await?;

        // Create new version
        let mut new_template = latest.clone();
        new_template.version += 1;
        new_template.content = content;
        new_template.variables = Self::extract_variables(&new_template.content);
        new_template.updated_at = Utc::now().timestamp_millis();
        new_template.id = Uuid::now_v7(); // New ID for new version

        // Store new version
        self.store(new_template.clone()).await?;

        Ok(new_template)
    }

    async fn delete(
        &self,
        namespace: &str,
        name: &str,
        tenant_id: Option<&str>,
    ) -> Result<(), PromptError> {
        // Soft delete all versions
        let mut found = false;

        for mut entry in self.prompts.iter_mut() {
            let prompt = entry.value_mut();

            if prompt.namespace == namespace
                && prompt.name == name
                && prompt.tenant_id == tenant_id.map(|s| s.to_string())
            {
                prompt.is_deleted = true;
                prompt.updated_at = Utc::now().timestamp_millis();
                found = true;
            }
        }

        if !found {
            return Err(PromptError::NotFound(format!("{}/{}", namespace, name)));
        }

        Ok(())
    }

    async fn search(
        &self,
        query: &str,
        namespace: Option<&str>,
        tenant_id: Option<&str>,
    ) -> Result<Vec<PromptTemplate>, PromptError> {
        let query_lower = query.to_lowercase();
        let mut results = Vec::new();

        for entry in self.prompts.iter() {
            let prompt = entry.value();

            // Filter by namespace
            if let Some(ns) = namespace {
                if prompt.namespace != ns {
                    continue;
                }
            }

            // Filter by tenant_id
            if prompt.tenant_id != tenant_id.map(|s| s.to_string()) {
                continue;
            }

            // Skip deleted
            if prompt.is_deleted {
                continue;
            }

            // Search in name, description, tags, content
            let matches = prompt.name.to_lowercase().contains(&query_lower)
                || prompt
                    .metadata
                    .description
                    .to_lowercase()
                    .contains(&query_lower)
                || prompt
                    .metadata
                    .tags
                    .iter()
                    .any(|t| t.to_lowercase().contains(&query_lower))
                || prompt.content.to_lowercase().contains(&query_lower);

            if matches {
                results.push(prompt.clone());
            }
        }

        // Sort by relevance (simple: name match > description match > content match)
        results.sort_by(|a, b| {
            let a_score = if a.name.to_lowercase().contains(&query_lower) {
                3
            } else if a.metadata.description.to_lowercase().contains(&query_lower) {
                2
            } else {
                1
            };

            let b_score = if b.name.to_lowercase().contains(&query_lower) {
                3
            } else if b.metadata.description.to_lowercase().contains(&query_lower) {
                2
            } else {
                1
            };

            b_score.cmp(&a_score)
        });

        Ok(results)
    }

    async fn increment_usage(
        &self,
        namespace: &str,
        name: &str,
        tenant_id: Option<&str>,
    ) -> Result<(), PromptError> {
        for mut entry in self.prompts.iter_mut() {
            let prompt = entry.value_mut();

            if prompt.namespace == namespace
                && prompt.name == name
                && prompt.tenant_id == tenant_id.map(|s| s.to_string())
                && !prompt.is_deleted
            {
                prompt.metadata.usage_count += 1;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_store_and_retrieve() {
        let backend = InMemoryPromptBackend::new();

        let template = PromptTemplate {
            id: Uuid::nil(),
            namespace: "test".into(),
            name: "demo".into(),
            version: 0, // auto-increment
            content: "Hello {{name}}!".into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "Test prompt".into(),
                ..Default::default()
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        };

        let id = backend.store(template).await.unwrap();
        assert_ne!(id, Uuid::nil());

        let retrieved = backend.retrieve("test", "demo", None, None).await.unwrap();
        assert_eq!(retrieved.version, 1);
        assert_eq!(retrieved.variables, vec!["name"]);
    }

    #[tokio::test]
    async fn test_versioning() {
        let backend = InMemoryPromptBackend::new();

        let template = PromptTemplate {
            id: Uuid::nil(),
            namespace: "test".into(),
            name: "versioned".into(),
            version: 0,
            content: "Version 1".into(),
            variables: vec![],
            tenant_id: None,
            metadata: Default::default(),
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        };

        backend.store(template.clone()).await.unwrap();

        let v2 = backend
            .update("test", "versioned", "Version 2".into(), None)
            .await
            .unwrap();

        assert_eq!(v2.version, 2);

        let latest = backend
            .retrieve("test", "versioned", None, None)
            .await
            .unwrap();
        assert_eq!(latest.version, 2);
        assert_eq!(latest.content, "Version 2");

        let v1 = backend
            .retrieve("test", "versioned", Some(1), None)
            .await
            .unwrap();
        assert_eq!(v1.content, "Version 1");
    }

    #[tokio::test]
    async fn test_variable_extraction() {
        let content = "Hello {{name}}, you have {{count}} messages in {{folder}}";
        let vars = InMemoryPromptBackend::extract_variables(content);
        assert_eq!(vars, vec!["name", "count", "folder"]);
    }

    #[tokio::test]
    async fn test_search() {
        let backend = InMemoryPromptBackend::new();

        let t1 = PromptTemplate {
            id: Uuid::nil(),
            namespace: "summarization".into(),
            name: "general".into(),
            version: 0,
            content: "Summarize...".into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "General summarization".into(),
                tags: vec!["summary".into()],
                ..Default::default()
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        };

        let t2 = PromptTemplate {
            id: Uuid::nil(),
            namespace: "translation".into(),
            name: "english_to_greek".into(),
            version: 0,
            content: "Translate...".into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "English to Greek translation".into(),
                tags: vec!["translation".into()],
                ..Default::default()
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        };

        backend.store(t1).await.unwrap();
        backend.store(t2).await.unwrap();

        let results = backend.search("translation", None, None).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].name, "english_to_greek");
    }
}
