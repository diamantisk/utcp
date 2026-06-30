/// Memory Summarize Module
///
/// Summarizes agent memory for compaction using ContextManager's compress() method.
/// Leverages built-in hierarchical summarization with automatic keypoint extraction.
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

pub struct MemorySummarize;

impl MemorySummarize {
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

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            "Summarizing memories using ContextManager compress()"
        );

        // Use ContextManager's built-in compress() for hierarchical summarization
        let summary = ctx_manager
            .compress(agent_id, session_id)
            .await
            .map_err(|e| anyhow!("Failed to compress/summarize memories: {}", e))?;

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            version = summary.version,
            estimated_tokens = summary.estimated_tokens,
            keypoints_count = summary.keypoints.len(),
            "Memories summarized successfully"
        );

        // Send output
        let output = json!({
            "summary": summary.text,
            "keypoints": summary.keypoints,
            "version": summary.version,
            "estimated_tokens": summary.estimated_tokens,
            "last_event_seq": summary.last_event_seq,
            "mode": format!("{:?}", summary.mode),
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
