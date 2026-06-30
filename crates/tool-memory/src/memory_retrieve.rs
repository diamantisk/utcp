/// Memory Retrieve Module
///
/// Retrieves relevant memories for an agent using event-based Context Manager.
/// Supports:
/// - Recent memory retrieval (no query)
/// - Semantic search (with query)
/// - Filtering by memory type via event metadata tags
///
/// Isolation: tenant_id=agent_id, session_id=session_id
use anyhow::{anyhow, Result};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::info;
use utcp_core::context_manager::{ContextManagerTrait, DynamicContextManager};
use utcp_core::utcp::v1::worker_client_msg::Msg as ClientMsg;
use utcp_core::utcp::v1::{Output, WorkerClientMsg};

pub struct MemoryRetrieve;

impl MemoryRetrieve {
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

        let session_id = params
            .get("session_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Missing required parameter: session_id"))?;

        let query = params.get("query").and_then(|v| v.as_str());

        let max_results = params
            .get("max_results")
            .and_then(|v| v.as_i64())
            .unwrap_or(10) as usize;

        let memory_type_filter = params.get("memory_type").and_then(|v| v.as_str());

        let threshold = params
            .get("threshold")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.7) as f32;

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            query = ?query,
            max_results = max_results,
            memory_type_filter = ?memory_type_filter,
            "Retrieving memories from event store"
        );

        // Decide between semantic search (if query) or recent retrieval
        let events = if let Some(q) = query {
            // Semantic search using ContextManager's search()
            info!("Using semantic search with query: {}", q);
            let search_results = ctx_manager
                .search(agent_id, session_id, q, max_results, threshold)
                .await
                .map_err(|e| anyhow!("Failed to search memories: {}", e))?;

            search_results.into_iter().map(|sr| sr.event).collect()
        } else {
            // Recent retrieval
            info!("Retrieving {} most recent memories", max_results);
            ctx_manager
                .fetch_recent(agent_id, session_id, max_results)
                .await
                .map_err(|e| anyhow!("Failed to fetch recent memories: {}", e))?
        };

        // Filter by memory_type if specified (check tags in metadata)
        let filtered_events = if let Some(mt) = memory_type_filter {
            events
                .into_iter()
                .filter(|event| event.meta.tags.iter().any(|tag| tag == mt))
                .collect()
        } else {
            events
        };

        // Convert events to JSON memories
        let memories: Vec<serde_json::Value> = filtered_events
            .into_iter()
            .map(|event| {
                json!({
                    "event_id": event.id.to_string(),
                    "timestamp": event.timestamp,
                    "role": format!("{:?}", event.role),
                    "content": event.content,
                    "tokens": event.tokens,
                    "memory_type": event.meta.custom.get("memory_type"),
                    "tags": event.meta.tags,
                })
            })
            .collect();

        // Try to retrieve summary (if exists)
        let summary = ctx_manager
            .fetch_summary(agent_id, session_id)
            .await
            .map_err(|e| anyhow!("Failed to fetch summary: {}", e))?;

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            retrieved_count = memories.len(),
            has_summary = summary.is_some(),
            "Memories retrieved successfully from events"
        );

        // Build output
        let mut output = json!({
            "memories": memories,
            "agent_id": agent_id,
            "session_id": session_id,
        });

        if let Some(s) = summary {
            output["summary"] = json!({
                "text": s.text,
                "keypoints": s.keypoints,
                "version": s.version,
                "estimated_tokens": s.estimated_tokens,
            });
        }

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
