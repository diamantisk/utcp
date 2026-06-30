use crate::config::{OpenAIConfig, ToolEntry};
use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::json;
use std::collections::HashMap;
use std::env;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg, AccessPolicy, Output, Parameter,
    Partial, ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg,
};

const DEFAULT_OPENAI_API_URL: &str = "https://api.openai.com/v1/chat/completions";

#[derive(Debug, Clone)]
pub struct OpenAITool {
    client: reqwest::Client,
    global_api_key: Option<String>,
    api_base: String,
}

impl OpenAITool {
    pub async fn new(config: &OpenAIConfig) -> Result<Self> {
        // Global API key resolution: config file or environment variable
        let global_api_key = config
            .api_key
            .clone()
            .or_else(|| env::var("OPENAI_API_KEY").ok());

        if global_api_key.is_none() {
            warn!("No global OpenAI API key configured. Tool will require per-invocation or tenant-specific keys.");
        }

        let api_base = config
            .api_base
            .clone()
            .unwrap_or_else(|| "https://api.openai.com/v1".to_string());

        let client = reqwest::Client::new();
        Ok(Self {
            client,
            global_api_key,
            api_base,
        })
    }

    pub fn create_tool_info(entry: &ToolEntry) -> ToolInfo {
        let tool_name = format!("openai.chat.{}.v1", entry.alias);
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
                        name: "temperature".into(),
                        r#type: parameter::Type::Float as i32,
                        description: "Sampling temperature (0.0 to 2.0)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "max_tokens".into(),
                        r#type: parameter::Type::Integer as i32,
                        description: "Maximum tokens to generate".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "tools".into(),
                        r#type: parameter::Type::Array as i32,
                        description: "Function calling tools (OpenAI format)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "tool_choice".into(),
                        r#type: parameter::Type::String as i32,
                        description: "How to use tools: 'auto', 'none', or specific tool".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "stream".into(),
                        r#type: parameter::Type::Boolean as i32,
                        description: "Enable streaming responses (default: true)".into(),
                        ..Default::default()
                    },
                    // BYOAPI + Multi-tenant key parameters
                    Parameter {
                        name: "api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "OpenAI API key (BYOAPI - overrides tenant/global keys)"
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
                categories: vec!["llm".to_string(), "chat".to_string(), "openai".to_string()],
                keywords: vec![
                    "openai".to_string(),
                    "gpt".to_string(),
                    "llm".to_string(),
                    "chat".to_string(),
                    entry.model.clone(),
                ],
                use_cases: vec![
                    format!("Chat with OpenAI {}", entry.model),
                    "Generate text completions".to_string(),
                    "Answer questions and solve problems".to_string(),
                    "Use function calling for tool selection".to_string(),
                ],
                invocation_count: 0,
                avg_success_rate: 0.0,
                last_used: None,
            }),
            ..Default::default()
        }
    }

    pub async fn handle_assignment(
        &self,
        entry: &ToolEntry,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
        tx: mpsc::Sender<WorkerClientMsg>,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        // KEY RESOLUTION HIERARCHY:
        // 1. Per-invocation 'api_key' parameter (BYOAPI - highest priority)
        // 2. Tenant-specific key from 'tenant_api_key' parameter
        // 3. Global API key from config/env
        let api_key = self.resolve_api_key(params, tenant)?;

        info!(
            model = %entry.model,
            has_tenant = tenant.is_some(),
            key_source = self.identify_key_source(params),
            "Resolving API key"
        );

        // Build messages
        let messages = self.build_messages(params)?;

        // Build request body
        let mut request_body = self.build_request_body(entry, params, messages)?;

        // Determine streaming mode (default: true)
        let stream = params
            .get("stream")
            .and_then(|v| match &v.kind {
                Some(prost_types::value::Kind::BoolValue(b)) => Some(*b),
                _ => None,
            })
            .unwrap_or(true);

        request_body["stream"] = json!(stream);

        // Build API URL
        let api_url = format!("{}/chat/completions", self.api_base);

        if stream {
            self.handle_streaming(api_url, api_key, request_body, tx, cancel_rx)
                .await
        } else {
            self.handle_non_streaming(api_url, api_key, request_body, tx)
                .await
        }
    }

    /// Resolve API key with hierarchy: BYOAPI > tenant key > global key
    fn resolve_api_key(
        &self,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
    ) -> Result<String> {
        // Priority 1: Per-invocation BYOAPI key
        if let Some(key) = params.get("api_key").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            info!("Using BYOAPI key from invocation parameters");
            return Ok(key);
        }

        // Priority 2: Tenant-specific key from parameters
        if let Some(key) = params.get("tenant_api_key").and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        }) {
            info!(tenant = ?tenant, "Using tenant-specific API key");
            return Ok(key);
        }

        // Priority 3: Global API key
        if let Some(ref key) = self.global_api_key {
            info!("Using global API key");
            return Ok(key.clone());
        }

        // No key available
        Err(anyhow!(
            "No API key available. Provide via:\n\
             1. 'api_key' parameter (BYOAPI)\n\
             2. 'tenant_api_key' parameter (tenant-specific)\n\
             3. OPENAI_API_KEY environment variable (global)"
        ))
    }

    fn identify_key_source(&self, params: &HashMap<String, prost_types::Value>) -> &'static str {
        if params.contains_key("api_key") {
            "byoapi"
        } else if params.contains_key("tenant_api_key") {
            "tenant"
        } else {
            "global"
        }
    }

    async fn handle_streaming(
        &self,
        api_url: String,
        api_key: String,
        request_body: serde_json::Value,
        tx: mpsc::Sender<WorkerClientMsg>,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut stream = self
            .client
            .post(&api_url)
            .bearer_auth(&api_key)
            .json(&request_body)
            .send()
            .await?
            .bytes_stream();

        let mut full_response = String::new();
        let mut buffer = Bytes::new();
        let mut done = false;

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
                            if data_str == "[DONE]" {
                                done = true;
                                break;
                            }

                            let data: serde_json::Value = serde_json::from_str(data_str)?;
                            if let Some(token) = data["choices"][0]["delta"]["content"].as_str() {
                                if !token.is_empty() {
                                    full_response.push_str(token);
                                    let partial_msg = WorkerClientMsg {
                                        msg: Some(ClientMsg::Partial(Partial {
                                            payload: Some(utcp_core::utcp::v1::partial::Payload::Tokens(token.to_string())),
                                            progress: 0.0,
                                        })),
                                    };
                                    if tx.send(partial_msg).await.is_err() {
                                        return Err(anyhow!("UTCP client channel closed"));
                                    }
                                }
                            }
                        }
                    }

                    if done {
                        break;
                    }
                }
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() {
                        return Err(anyhow!("Invocation cancelled by client"));
                    }
                }
                else => {
                    break;
                }
            }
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
        api_url: String,
        api_key: String,
        request_body: serde_json::Value,
        tx: mpsc::Sender<WorkerClientMsg>,
    ) -> Result<()> {
        let response = self
            .client
            .post(&api_url)
            .bearer_auth(&api_key)
            .json(&request_body)
            .send()
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await?;
            return Err(anyhow!("OpenAI API error {}: {}", status, error_text));
        }

        let json: serde_json::Value = response.json().await?;
        let text = json["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("")
            .to_string();

        let mut output_data = HashMap::new();
        output_data.insert(
            "text".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(text)),
            },
        );

        // Also include full response for function calling support
        output_data.insert(
            "raw_response".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(json.to_string())),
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
        });

        // Merge default params
        if let serde_json::Value::Object(default_map) = entry.default_params.clone() {
            for (key, value) in default_map.into_iter() {
                body[key] = value;
            }
        }

        // Override with user params (except internal keys)
        for (key, value) in params {
            if key == "messages" || key == "prompt" || key == "api_key" || key == "tenant_api_key" {
                continue; // Skip already processed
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
