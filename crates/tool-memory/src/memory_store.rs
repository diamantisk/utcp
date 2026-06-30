/// Memory Store Module
///
/// Stores conversation or action memory for an agent using Context Manager.
/// Each memory entry is stored as a ContextEvent with proper isolation:
/// - tenant_id = agent_id (agent-level isolation)
/// - session_id = session_id (session-level isolation within agent)
///
/// This ensures that agent_A:session_1 cannot access agent_B:session_1 data.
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

pub struct MemoryStore;

impl MemoryStore {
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

        let content = params
            .get("content")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Missing required parameter: content"))?;

        let role_str = params
            .get("role")
            .and_then(|v| v.as_str())
            .unwrap_or("user");

        let memory_type = params
            .get("memory_type")
            .and_then(|v| v.as_str())
            .unwrap_or("conversational");

        // Map role string to Role enum
        let role = match role_str.to_lowercase().as_str() {
            "assistant" => Role::Assistant,
            "system" => Role::System,
            "tool" => Role::Tool,
            _ => Role::User,
        };

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            role = ?role,
            memory_type = %memory_type,
            content_len = content.len(),
            "Storing memory as event"
        );

        // Build metadata with memory type and timestamp
        let mut custom = HashMap::new();
        custom.insert("memory_type".to_string(), json!(memory_type));
        custom.insert(
            "timestamp".to_string(),
            json!(chrono::Utc::now().to_rfc3339()),
        );

        let meta = EventMetadata {
            tags: vec!["memory".to_string(), memory_type.to_string()],
            trace_id: None,
            tool_name: Some("memory.store.v1".to_string()),
            parent_event: None,
            custom,
        };

        // Store as event with agent_id as tenant_id for isolation
        let event_id = ctx_manager
            .store_event(
                agent_id,   // tenant_id = agent_id (agent-level isolation)
                session_id, // session_id = session_id (session-level isolation)
                role,
                content.to_string(),
                meta,
            )
            .await
            .map_err(|e| anyhow!("Failed to store memory event: {}", e))?;

        // Get total count by fetching all events (for metadata)
        let all_events = ctx_manager
            .fetch_full(agent_id, session_id)
            .await
            .map_err(|e| anyhow!("Failed to fetch events count: {}", e))?;

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            event_id = %event_id,
            memory_count = all_events.len(),
            "Memory stored successfully as event"
        );

        // Send output
        let output = json!({
            "status": "stored",
            "event_id": event_id.to_string(),
            "memory_count": all_events.len(),
            "agent_id": agent_id,
            "session_id": session_id,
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
