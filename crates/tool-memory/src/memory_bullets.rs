/// Memory Bullets Module
///
/// Extracts key bullet points from agent memory using ContextManager's summary keypoints.
/// Returns keypoints from the most recent summary, or recent events if no summary exists.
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

pub struct MemoryBullets;

impl MemoryBullets {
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

        let max_bullets = params
            .get("max_bullets")
            .and_then(|v| v.as_i64())
            .unwrap_or(10) as usize;

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            max_bullets = max_bullets,
            "Extracting bullet points from summary"
        );

        // Try to get keypoints from existing summary
        let summary = ctx_manager
            .fetch_summary(agent_id, session_id)
            .await
            .map_err(|e| anyhow!("Failed to fetch summary: {}", e))?;

        let bullets: Vec<String> = if let Some(s) = summary {
            info!("Using keypoints from summary version {}", s.version);
            s.keypoints.into_iter().take(max_bullets).collect()
        } else {
            info!("No summary found, extracting bullets from recent events");
            // Fallback: get recent events and extract content as bullets
            let events = ctx_manager
                .fetch_recent(agent_id, session_id, max_bullets)
                .await
                .map_err(|e| anyhow!("Failed to fetch recent events: {}", e))?;

            events
                .into_iter()
                .map(|event| {
                    // Format: [role] content (truncated)
                    let role_str = format!("{:?}", event.role);
                    let content = if event.content.len() > 200 {
                        format!("{}...", &event.content[..197])
                    } else {
                        event.content
                    };
                    format!("[{}] {}", role_str, content)
                })
                .collect()
        };

        info!(
            agent_id = %agent_id,
            session_id = %session_id,
            bullet_count = bullets.len(),
            "Bullets extracted successfully"
        );

        // Send output
        let output = json!({
            "bullets": bullets,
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
