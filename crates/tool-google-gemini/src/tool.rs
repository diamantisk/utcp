use crate::config::{GeminiConfig, ToolEntry};
use anyhow::{anyhow, Result};
use serde_json::json;
use std::collections::HashMap;
use std::env;
use tokio::sync::{mpsc, watch};
use tracing::info;
use utcp_core::cost_tracker::CostTracker;
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg, AccessPolicy, Output, Parameter,
    ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg,
};

#[derive(Debug, Clone)]
pub struct GeminiTool {
    client: reqwest::Client,
    global_api_key: Option<String>,
    cost_tracker: CostTracker,
}

impl GeminiTool {
    pub async fn new(config: &GeminiConfig) -> Result<Self> {
        let global_api_key = config
            .api_key
            .clone()
            .or_else(|| env::var("GOOGLE_GEMINI_API_KEY").ok());
        if global_api_key.is_none() {
            tracing::warn!("No global Gemini API key. BYOAPI or tenant keys required.");
        }
        Ok(Self {
            client: reqwest::Client::new(),
            global_api_key,
            cost_tracker: CostTracker::new(),
        })
    }

    pub fn create_tool_info(entry: &ToolEntry) -> ToolInfo {
        ToolInfo {
            name: format!("google.gemini.{}.v1", entry.alias),
            version: "1.0.0".into(),
            capabilities: Some(ToolCapabilities {
                supports_streaming: false,
                supports_cancellation: false,
                max_concurrency: 10,
                ..Default::default()
            }),
            interface: Some(ToolInterface {
                description: entry.description.clone(),
                input_params: vec![
                    Parameter {
                        name: "prompt".into(),
                        r#type: parameter::Type::String as i32,
                        description: "User prompt".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "temperature".into(),
                        r#type: parameter::Type::Float as i32,
                        ..Default::default()
                    },
                    Parameter {
                        name: "maxOutputTokens".into(),
                        r#type: parameter::Type::Integer as i32,
                        ..Default::default()
                    },
                    Parameter {
                        name: "api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Gemini API key (BYOAPI)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "tenant_api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Tenant-specific key".into(),
                        ..Default::default()
                    },
                ],
                output_params: vec![Parameter {
                    name: "text".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            tags: entry.tags.clone(),
            access: Some(AccessPolicy {
                visibility: access_policy::Visibility::Public as i32,
                ..Default::default()
            }),
            metadata_v2: Some(ToolMetadataV2 {
                categories: vec!["llm".into(), "google".into(), "gemini".into()],
                keywords: vec![
                    "google".into(),
                    "gemini".into(),
                    "llm".into(),
                    entry.model.clone(),
                ],
                use_cases: vec![
                    format!("Chat with Google {}", entry.model),
                    "Multimodal AI tasks".into(),
                ],
                invocation_count: 0,
                avg_success_rate: 0.0,
                last_used: None,
            }),
            ..Default::default()
        }
    }

    fn resolve_api_key(
        &self,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
    ) -> Result<String> {
        if let Some(key) = params.get("api_key").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            info!("Using BYOAPI key");
            return Ok(key);
        }
        if let Some(key) = params.get("tenant_api_key").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            info!(tenant = ?tenant, "Using tenant key");
            return Ok(key);
        }
        if let Some(ref key) = self.global_api_key {
            info!("Using global key");
            return Ok(key.clone());
        }
        Err(anyhow!("No API key. Provide via: 1) api_key (BYOAPI), 2) tenant_api_key, 3) GOOGLE_GEMINI_API_KEY env var"))
    }

    pub async fn handle_assignment(
        &self,
        entry: &ToolEntry,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
        tx: mpsc::Sender<WorkerClientMsg>,
        _cancel_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let api_key = self.resolve_api_key(params, tenant)?;
        let prompt = params
            .get("prompt")
            .and_then(|v| match &v.kind {
                Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow!("Missing prompt"))?;

        let mut body = json!({ "contents": [{ "parts": [{ "text": prompt }] }] });
        if let serde_json::Value::Object(default_map) = entry.default_params.clone() {
            for (k, v) in default_map {
                body[k] = v;
            }
        }

        let url = format!(
            "https://generativelanguage.googleapis.com/v1beta/models/{}:generateContent?key={}",
            entry.model, api_key
        );
        let response = self.client.post(&url).json(&body).send().await?;

        if !response.status().is_success() {
            return Err(anyhow!("Gemini API error: {}", response.text().await?));
        }

        let json: serde_json::Value = response.json().await?;
        let text = json["candidates"][0]["content"]["parts"][0]["text"]
            .as_str()
            .unwrap_or("")
            .to_string();

        // Extract token usage and record cost
        if let Some(usage) = json.get("usageMetadata") {
            let input_tokens = usage["promptTokenCount"].as_u64().unwrap_or(0);
            let output_tokens = usage["candidatesTokenCount"].as_u64().unwrap_or(0);
            let tenant_id = tenant.unwrap_or("default");
            let cost = self.cost_tracker.record_llm_tokens(
                tenant_id,
                &entry.model,
                input_tokens,
                output_tokens,
            );
            info!(
                tenant = %tenant_id,
                model = %entry.model,
                input_tokens = input_tokens,
                output_tokens = output_tokens,
                cost_usd = %cost,
                "Gemini API cost recorded"
            );
        }

        let mut output_data = HashMap::new();
        output_data.insert(
            "text".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(text)),
            },
        );

        tx.send(WorkerClientMsg {
            msg: Some(ClientMsg::Output(Output { data: output_data })),
        })
        .await?;
        Ok(())
    }
}
