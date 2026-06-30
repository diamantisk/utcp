/// Knowledge Update Module
///
/// Updates agent knowledge base using event-based Context Manager.
/// Operations:
/// - set: Create/overwrite knowledge entry
/// - append: Append to existing entry (creates new event)
/// - delete: Mark entry as deleted (creates tombstone event)
///
/// Isolation: tenant_id=agent_id, session_id=category
use anyhow::{anyhow, Result};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::info;
use utcp_core::context_backend::{EventMetadata, Role};
use utcp_core::context_manager::{ContextManagerTrait, DynamicContextManager};
use utcp_core::utcp::v1::worker_client_msg::Msg as ClientMsg;
use utcp_core::utcp::v1::{Output, WorkerClientMsg};

pub struct KnowledgeUpdate;

impl KnowledgeUpdate {
    pub async fn handle(
        params: HashMap<String, serde_json::Value>,
        ctx_manager: Arc<DynamicContextManager>,
        tx: mpsc::Sender<WorkerClientMsg>,
    ) -> Result<()> {
        // Extract parameters
        let agent_id = params
            .get("agent_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Missing required parameter: agent_id"))?;

        let category = params
            .get("category")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Missing required parameter: category"))?;

        let key = params
            .get("key")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Missing required parameter: key"))?;

        let value = params.get("value").and_then(|v| v.as_str()).unwrap_or("");

        let operation = params
            .get("operation")
            .and_then(|v| v.as_str())
            .unwrap_or("set");

        // Validate category
        let valid_categories = vec!["domain_facts", "personality", "instructions", "general"];
        if !valid_categories.contains(&category) {
            return Err(anyhow!(
                "Invalid category '{}'. Must be one of: {}",
                category,
                valid_categories.join(", ")
            ));
        }

        info!(
            agent_id = %agent_id,
            category = %category,
            key = %key,
            operation = %operation,
            "Updating knowledge base as event"
        );

        // Determine content based on operation
        let content = match operation {
            "set" => value.to_string(),
            "append" => {
                // Fetch existing events to find the key
                let existing_events = ctx_manager
                    .fetch_full(agent_id, category)
                    .await
                    .unwrap_or_default();

                // Find the most recent event for this key
                let existing_value = existing_events
                    .iter()
                    .rev()
                    .find(|e| {
                        e.meta
                            .custom
                            .get("key")
                            .and_then(|v| v.as_str())
                            .map(|k| k == key)
                            .unwrap_or(false)
                    })
                    .map(|e| e.content.as_str())
                    .unwrap_or("");

                if existing_value.is_empty() {
                    value.to_string()
                } else {
                    format!("{}\n{}", existing_value, value)
                }
            }
            "delete" => {
                // Tombstone: empty content with deleted tag
                String::new()
            }
            _ => {
                return Err(anyhow!(
                    "Invalid operation '{}'. Must be one of: set, append, delete",
                    operation
                ));
            }
        };

        // Build metadata
        let mut custom = HashMap::new();
        custom.insert("key".to_string(), json!(key));
        custom.insert("operation".to_string(), json!(operation));
        custom.insert(
            "timestamp".to_string(),
            json!(chrono::Utc::now().to_rfc3339()),
        );

        let tags = if operation == "delete" {
            vec![
                "knowledge".to_string(),
                category.to_string(),
                "deleted".to_string(),
            ]
        } else {
            vec!["knowledge".to_string(), category.to_string()]
        };

        let meta = EventMetadata {
            tags,
            trace_id: None,
            tool_name: Some("knowledge.update.v1".to_string()),
            parent_event: None,
            custom,
        };

        // Store as event (tenant_id=agent_id, session_id=category)
        let event_id = ctx_manager
            .store_event(
                agent_id,     // tenant_id = agent_id (agent-level isolation)
                category,     // session_id = category (category-level isolation)
                Role::System, // Knowledge is system-level information
                content,
                meta,
            )
            .await
            .map_err(|e| anyhow!("Failed to store knowledge event: {}", e))?;

        // Count total knowledge entries (deduplicated by key, excluding deleted)
        let all_events = ctx_manager
            .fetch_full(agent_id, category)
            .await
            .unwrap_or_default();

        let mut key_map = HashMap::new();
        for event in all_events.iter().rev() {
            if let Some(k) = event.meta.custom.get("key").and_then(|v| v.as_str()) {
                if !key_map.contains_key(k) {
                    // Check if deleted
                    let is_deleted = event.meta.tags.iter().any(|tag| tag == "deleted");
                    if !is_deleted {
                        key_map.insert(k.to_string(), event);
                    }
                }
            }
        }

        info!(
            agent_id = %agent_id,
            category = %category,
            event_id = %event_id,
            entry_count = key_map.len(),
            "Knowledge base updated successfully"
        );

        // Send output
        let output = json!({
            "status": format!("{} successful", operation),
            "event_id": event_id.to_string(),
            "entry_count": key_map.len(),
            "agent_id": agent_id,
            "category": category,
        });

        tx.send(WorkerClientMsg {
            msg: Some(ClientMsg::Output(Output {
                r#type: "application/json".into(),
                data: serde_json::to_vec(&output)?,
                ..Default::default()
            })),
        })
        .await
        .map_err(|e| anyhow!("Failed to send output: {}", e))?;

        Ok(())
    }
}
