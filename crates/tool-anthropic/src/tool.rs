use crate::config::{AnthropicConfig, ToolEntry};
use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::json;
use std::collections::HashMap;
use std::env;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};
use utcp_core::cost_tracker::CostTracker;
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg, AccessPolicy, Output, Parameter,
    Partial, ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg,
};

const ANTHROPIC_API_URL: &str = "https://api.anthropic.com/v1/messages";
const ANTHROPIC_VERSION: &str = "2023-06-01";

#[derive(Debug, Clone)]
pub struct AnthropicTool {
    client: reqwest::Client,
    global_api_key: Option<String>,
    cost_tracker: CostTracker,
}

impl AnthropicTool {
    pub async fn new(config: &AnthropicConfig) -> Result<Self> {
        let global_api_key = config
            .api_key
            .clone()
            .or_else(|| env::var("ANTHROPIC_API_KEY").ok());

        if global_api_key.is_none() {
            warn!("No global Anthropic API key configured. Tool will require per-invocation or tenant-specific keys.");
        }

        let client = reqwest::Client::new();
        let cost_tracker = CostTracker::new();

        Ok(Self {
            client,
            global_api_key,
            cost_tracker,
        })
    }

    pub fn create_tool_info(entry: &ToolEntry) -> ToolInfo {
        let tool_name = format!("anthropic.chat.{}.v1", entry.alias);
        ToolInfo {
            name: tool_name,
            version: "1.0.0".into(),
            capabilities: Some(ToolCapabilities {
                supports_streaming: true,
                supports_cancellation: true,
                max_concurrency: 10,
                ..Default::default()
            }),
            interface: Some(ToolInterface {
                description: entry.description.clone(),
                input_params: vec![
                    Parameter {
                        name: "messages".into(),
                        r#type: parameter::Type::Array as i32,
                        description: "Array of message objects with 'role' and 'content'".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "prompt".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Single prompt (shorthand for user message)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "system".into(),
                        r#type: parameter::Type::String as i32,
                        description: "System prompt (Anthropic uses separate system parameter)"
                            .into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "temperature".into(),
                        r#type: parameter::Type::Float as i32,
                        description: "Sampling temperature (0.0 to 1.0)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "max_tokens".into(),
                        r#type: parameter::Type::Integer as i32,
                        description: "Maximum tokens to generate (required by Anthropic)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "tools".into(),
                        r#type: parameter::Type::Array as i32,
                        description: "Tool use schemas (Anthropic format)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "stream".into(),
                        r#type: parameter::Type::Boolean as i32,
                        description: "Enable streaming responses (default: true)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Anthropic API key (BYOAPI - overrides tenant/global keys)"
                            .into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "tenant_api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Tenant-specific API key (overrides global key)".into(),
                        ..Default::default()
                    },
                ],
                output_params: vec![Parameter {
                    name: "text".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Generated text response".into(),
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
                categories: vec![
                    "llm".to_string(),
                    "chat".to_string(),
                    "anthropic".to_string(),
                    "claude".to_string(),
                ],
                keywords: vec![
                    "anthropic".to_string(),
                    "claude".to_string(),
                    "llm".to_string(),
                    "chat".to_string(),
                    entry.model.clone(),
                ],
                use_cases: vec![
                    format!("Chat with Anthropic {}", entry.model),
                    "Generate text completions and analysis".to_string(),
                    "Answer questions and solve complex problems".to_string(),
                    "Use tool calling for structured outputs".to_string(),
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
        // Priority 1: BYOAPI
        if let Some(key) = params.get("api_key").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            info!("Using BYOAPI key from invocation parameters");
            return Ok(key);
        }

        // Priority 2: Tenant key
        if let Some(key) = params.get("tenant_api_key").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            info!(tenant = ?tenant, "Using tenant-specific API key");
            return Ok(key);
        }

        // Priority 3: Global key
        if let Some(ref key) = self.global_api_key {
            info!("Using global API key");
            return Ok(key.clone());
        }

        Err(anyhow!(
            "No API key available. Provide via:\n\
             1. 'api_key' parameter (BYOAPI)\n\
             2. 'tenant_api_key' parameter (tenant-specific)\n\
             3. ANTHROPIC_API_KEY environment variable (global)"
        ))
    }

    pub async fn handle_assignment(
        &self,
        entry: &ToolEntry,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
        tx: mpsc::Sender<WorkerClientMsg>,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let api_key = self.resolve_api_key(params, tenant)?;
        let messages = self.build_messages(params)?;
        let request_body = self.build_request_body(entry, params, messages)?;

        let stream = params
            .get("stream")
            .and_then(|v| match &v.kind {
                Some(prost_types::value::Kind::BoolValue(b)) => Some(*b),
                _ => None,
            })
            .unwrap_or(true);

        if stream {
            self.handle_streaming(api_key, request_body, tx, cancel_rx, &entry.model, tenant)
                .await
        } else {
            self.handle_non_streaming(api_key, request_body, tx, &entry.model, tenant)
                .await
        }
    }

    async fn handle_streaming(
        &self,
        api_key: String,
        request_body: serde_json::Value,
        tx: mpsc::Sender<WorkerClientMsg>,
        mut cancel_rx: watch::Receiver<bool>,
        model: &str,
        tenant: Option<&str>,
    ) -> Result<()> {
        let mut stream = self
            .client
            .post(ANTHROPIC_API_URL)
            .header("x-api-key", api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&request_body)
            .send()
            .await?
            .bytes_stream();

        let mut full_response = String::new();
        let mut buffer = Bytes::new();
        let mut input_tokens: u64 = 0;
        let mut output_tokens: u64 = 0;

        loop {
            tokio::select! {
                Some(item) = stream.next() => {
                    let chunk = item?;
                    buffer = [buffer, chunk].concat().into();

                    while let Some(pos) = buffer.iter().position(|&b| b == b'\n') {
                        let line_bytes = buffer.split_to(pos + 1);
                        let line = std::str::from_utf8(&line_bytes)?.trim();

                        if line.starts_with("data: ") {
                            let data_str = &line[6..];
                            if data_str == "[DONE]" || data_str.contains("\"type\":\"message_stop\"") {
                                break;
                            }

                            if let Ok(data) = serde_json::from_str::<serde_json::Value>(data_str) {
                                // Extract usage from various event types
                                if let Some(usage) = data.get("usage") {
                                    if let Some(input) = usage["input_tokens"].as_u64() {
                                        input_tokens = input;
                                    }
                                    if let Some(output) = usage["output_tokens"].as_u64() {
                                        output_tokens = output;
                                    }
                                }
                                // Also check message.usage (in message_start events)
                                if let Some(message) = data.get("message") {
                                    if let Some(usage) = message.get("usage") {
                                        if let Some(input) = usage["input_tokens"].as_u64() {
                                            input_tokens = input;
                                        }
                                        if let Some(output) = usage["output_tokens"].as_u64() {
                                            output_tokens = output;
                                        }
                                    }
                                }

                                if data["type"] == "content_block_delta" {
                                    if let Some(text) = data["delta"]["text"].as_str() {
                                        full_response.push_str(text);
                                        let _ = tx.send(WorkerClientMsg {
                                            msg: Some(ClientMsg::Partial(Partial {
                                                payload: Some(utcp_core::utcp::v1::partial::Payload::Tokens(text.to_string())),
                                                progress: 0.0,
                                            })),
                                        }).await;
                                    }
                                }
                            }
                        }
                    }
                }
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() {
                        return Err(anyhow!("Invocation cancelled"));
                    }
                }
                else => break,
            }
        }

        // Record cost if we have usage data
        if input_tokens > 0 || output_tokens > 0 {
            let tenant_id = tenant.unwrap_or("default");
            let cost =
                self.cost_tracker
                    .record_llm_tokens(tenant_id, model, input_tokens, output_tokens);
            info!(
                tenant = %tenant_id,
                model = %model,
                input_tokens = input_tokens,
                output_tokens = output_tokens,
                cost_usd = %cost,
                "Anthropic API cost recorded (streaming)"
            );
        }

        let mut output_data = HashMap::new();
        output_data.insert(
            "text".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(full_response)),
            },
        );

        tx.send(WorkerClientMsg {
            msg: Some(ClientMsg::Output(Output { data: output_data })),
        })
        .await?;

        Ok(())
    }

    async fn handle_non_streaming(
        &self,
        api_key: String,
        request_body: serde_json::Value,
        tx: mpsc::Sender<WorkerClientMsg>,
        model: &str,
        tenant: Option<&str>,
    ) -> Result<()> {
        let response = self
            .client
            .post(ANTHROPIC_API_URL)
            .header("x-api-key", api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&request_body)
            .send()
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await?;
            return Err(anyhow!("Anthropic API error {}: {}", status, error_text));
        }

        let json: serde_json::Value = response.json().await?;
        let text = json["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .to_string();

        // Extract token usage and record cost
        if let Some(usage) = json.get("usage") {
            let input_tokens = usage["input_tokens"].as_u64().unwrap_or(0);
            let output_tokens = usage["output_tokens"].as_u64().unwrap_or(0);
            let tenant_id = tenant.unwrap_or("default");
            let cost =
                self.cost_tracker
                    .record_llm_tokens(tenant_id, model, input_tokens, output_tokens);
            info!(
                tenant = %tenant_id,
                model = %model,
                input_tokens = input_tokens,
                output_tokens = output_tokens,
                cost_usd = %cost,
                "Anthropic API cost recorded"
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

    fn build_request_body(
        &self,
        entry: &ToolEntry,
        params: &HashMap<String, prost_types::Value>,
        messages: Vec<serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let mut body = json!({
            "model": entry.model,
            "messages": messages,
            "max_tokens": 4096,  // Required by Anthropic
            "stream": true,
        });

        // Extract system prompt if provided (Anthropic uses separate system field)
        if let Some(system) = params.get("system").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            body["system"] = json!(system);
        }

        // Merge default params
        if let serde_json::Value::Object(default_map) = entry.default_params.clone() {
            for (key, value) in default_map.into_iter() {
                body[key] = value;
            }
        }

        // Override with user params
        for (key, value) in params {
            if key == "messages"
                || key == "prompt"
                || key == "api_key"
                || key == "tenant_api_key"
                || key == "system"
            {
                continue;
            }
            if let Some(json_val) = self.prost_to_json(value) {
                body[key] = json_val;
            }
        }

        Ok(body)
    }

    fn build_messages(
        &self,
        params: &HashMap<String, prost_types::Value>,
    ) -> Result<Vec<serde_json::Value>> {
        if let Some(messages_val) = params.get("messages") {
            if let Some(prost_types::value::Kind::ListValue(list)) = &messages_val.kind {
                return list
                    .values
                    .iter()
                    .map(|msg| {
                        self.prost_to_json(msg)
                            .ok_or_else(|| anyhow!("Invalid message format"))
                    })
                    .collect();
            }
        } else if let Some(prompt_val) = params.get("prompt") {
            if let Some(prost_types::value::Kind::StringValue(prompt)) = &prompt_val.kind {
                return Ok(vec![json!({ "role": "user", "content": prompt })]);
            }
        }
        Err(anyhow!(
            "Either 'messages' or 'prompt' parameter is required."
        ))
    }

    fn prost_to_json(&self, val: &prost_types::Value) -> Option<serde_json::Value> {
        match &val.kind {
            Some(prost_types::value::Kind::NullValue(_)) => Some(serde_json::Value::Null),
            Some(prost_types::value::Kind::NumberValue(n)) => Some(json!(n)),
            Some(prost_types::value::Kind::StringValue(s)) => Some(json!(s)),
            Some(prost_types::value::Kind::BoolValue(b)) => Some(json!(b)),
            Some(prost_types::value::Kind::StructValue(s)) => {
                let map: serde_json::Map<String, serde_json::Value> = s
                    .fields
                    .iter()
                    .filter_map(|(k, v)| self.prost_to_json(v).map(|json_v| (k.clone(), json_v)))
                    .collect();
                Some(serde_json::Value::Object(map))
            }
            Some(prost_types::value::Kind::ListValue(l)) => {
                let list: Vec<serde_json::Value> = l
                    .values
                    .iter()
                    .filter_map(|v| self.prost_to_json(v))
                    .collect();
                Some(serde_json::Value::Array(list))
            }
            None => None,
        }
    }
}
