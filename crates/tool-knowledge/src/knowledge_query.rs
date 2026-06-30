/// Knowledge Query Module
///
/// Queries agent knowledge base using event-based Context Manager.
/// Supports:
/// - All knowledge retrieval (no query)
/// - Semantic search (with query)
/// - Category filtering
///
/// Isolation: tenant_id=agent_id, session_id=category
use anyhow::{anyhow, Result};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::info;
use utcp_core::context_manager::{ContextManagerTrait, DynamicContextManager};
use utcp_core::utcp::v1::worker_client_msg::Msg as ClientMsg;
use utcp_core::utcp::v1::{Output, WorkerClientMsg};

pub struct KnowledgeQuery;

impl KnowledgeQuery {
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

        let query = params.get("query").and_then(|v| v.as_str());

        let category_filter = params.get("category").and_then(|v| v.as_str());

        let max_results = params
            .get("max_results")
            .and_then(|v| v.as_i64())
            .unwrap_or(10) as usize;

        let threshold = params
            .get("threshold")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.7) as f32;

        info!(
            agent_id = %agent_id,
            query = ?query,
            category = ?category_filter,
            max_results = max_results,
            "Querying knowledge base from events"
        );

        let categories = vec!["domain_facts", "personality", "instructions", "general"];

        let categories_to_search: Vec<&str> = if let Some(cat) = category_filter {
            if categories.contains(&cat) {
                vec![cat]
            } else {
                vec![]
            }
        } else {
            categories.clone()
        };

        let mut all_results = Vec::new();
        let mut available_categories = Vec::new();

        // Query each category (each category is a separate session)
        for category in categories_to_search {
            // tenant_id=agent_id, session_id=category for isolation
            let events = if let Some(q) = query {
                // Semantic search
                info!("Searching {} with semantic query", category);
                ctx_manager
                    .search(agent_id, category, q, max_results, threshold)
                    .await
                    .map(|results| results.into_iter().map(|sr| sr.event).collect())
                    .unwrap_or_default()
            } else {
                // Fetch all knowledge from this category
                info!("Fetching all knowledge from {}", category);
                ctx_manager
                    .fetch_full(agent_id, category)
                    .await
                    .unwrap_or_default()
            };

            if !events.is_empty() {
                available_categories.push(category.to_string());

                // Deduplicate by key (most recent wins) and exclude deleted entries
                let mut key_map: HashMap<String, &utcp_core::context_backend::ContextEvent> =
                    HashMap::new();
                for event in events.iter().rev() {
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

                // Convert deduplicated events to knowledge entries
                for (key, event) in key_map {
                    all_results.push(json!({
                        "category": category,
                        "key": key,
                        "value": event.content,
                        "event_id": event.id.to_string(),
                        "timestamp": event.timestamp,
                        "tags": event.meta.tags,
                    }));
                }
            }
        }

        // Limit results
        let results: Vec<serde_json::Value> = all_results.into_iter().take(max_results).collect();

        info!(
            agent_id = %agent_id,
            result_count = results.len(),
            categories = ?available_categories,
            "Knowledge query completed"
        );

        // Build output
        let output = json!({
            "results": results,
            "categories": available_categories,
            "agent_id": agent_id,
        });

        // Send output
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
