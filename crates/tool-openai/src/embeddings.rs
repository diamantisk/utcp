use anyhow::{anyhow, Result};
use serde_json::json;
use std::collections::HashMap;
use std::env;
use tokio::sync::mpsc;
use tracing::{info, warn};
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg, AccessPolicy, Output, Parameter,
    ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg,
};

const EMBEDDINGS_API_URL: &str = "https://api.openai.com/v1/embeddings";

#[derive(Debug, Clone)]
pub struct EmbeddingsTool {
    client: reqwest::Client,
    global_api_key: Option<String>,
    api_base: String,
}

impl EmbeddingsTool {
    pub fn new(global_api_key: Option<String>, api_base: Option<String>) -> Result<Self> {
        let global_api_key = global_api_key.or_else(|| env::var("OPENAI_API_KEY").ok());

        if global_api_key.is_none() {
            warn!("No global OpenAI API key configured. Embeddings tool will require per-invocation or tenant-specific keys.");
        }

        let api_base = api_base.unwrap_or_else(|| "https://api.openai.com/v1".to_string());

        let client = reqwest::Client::new();
        Ok(Self {
            client,
            global_api_key,
            api_base,
        })
    }

    pub fn create_tool_info(model: &str, scope: Option<&str>) -> ToolInfo {
        let mut tags = vec![
            "embeddings".to_string(),
            "semantic".to_string(),
            "openai".to_string(),
            "rag".to_string(),
            "search".to_string(),
        ];

        // Add scope tag for multi-tenancy
        if let Some(tenant_id) = scope {
            tags.push(format!("scope:{}", tenant_id));
        }

        let tool_name = format!(
            "openai.embeddings.{}.v1",
            model.replace("text-embedding-", "").replace("-", "_")
        );
        let description = format!(
            "OpenAI {} - Generate vector embeddings for semantic search and RAG",
            model
        );

        ToolInfo {
            name: tool_name,
            version: "1.0.0".into(),
            capabilities: Some(ToolCapabilities {
                supports_streaming: false,
                supports_cancellation: false,
                max_concurrency: 10,
                ..Default::default()
            }),
            interface: Some(ToolInterface {
                description,
                input_params: vec![
                    Parameter {
                        name: "input".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Text to embed (string or array of strings)".into(),
                        required: true,
                        ..Default::default()
                    },
                    Parameter {
                        name: "model".into(),
                        r#type: parameter::Type::String as i32,
                        description: format!("Embeddings model (default: {})", model),
                        required: false,
                        default_value: Some(model.to_string()),
                        ..Default::default()
                    },
                    Parameter {
                        name: "dimensions".into(),
                        r#type: parameter::Type::Integer as i32,
                        description: "Number of dimensions for embeddings (only for v3 models)"
                            .into(),
                        required: false,
                        ..Default::default()
                    },
                    Parameter {
                        name: "encoding_format".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Format: 'float' or 'base64' (default: float)".into(),
                        required: false,
                        default_value: Some("float".into()),
                        ..Default::default()
                    },
                    // BYOAPI + Multi-tenant key parameters
                    Parameter {
                        name: "api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "OpenAI API key (BYOAPI - overrides tenant/global keys)"
                            .into(),
                        required: false,
                        ..Default::default()
                    },
                    Parameter {
                        name: "tenant_api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Tenant-specific API key (overrides global key)".into(),
                        required: false,
                        ..Default::default()
                    },
                ],
                output_params: vec![
                    Parameter {
                        name: "embeddings".into(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "JSON array of embedding vectors".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "model".into(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Model used for embeddings".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "total_tokens".into(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Total tokens processed".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            tags,
            access: Some(AccessPolicy {
                visibility: access_policy::Visibility::Public as i32,
                ..Default::default()
            }),
            metadata_v2: Some(ToolMetadataV2 {
                categories: vec![
                    "embeddings".to_string(),
                    "ml.embeddings".to_string(),
                    "semantic".to_string(),
                    "openai".to_string(),
                ],
                keywords: vec![
                    "embeddings".to_string(),
                    "vectors".to_string(),
                    "semantic-search".to_string(),
                    "rag".to_string(),
                    "similarity".to_string(),
                    "openai".to_string(),
                ],
                use_cases: vec![
                    "Generate embeddings for semantic search".to_string(),
                    "Power RAG (Retrieval-Augmented Generation) systems".to_string(),
                    "Find similar documents or passages".to_string(),
                    "Build recommendation engines".to_string(),
                    "Cluster and classify text data".to_string(),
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
        model: &str,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
        tx: mpsc::Sender<WorkerClientMsg>,
    ) -> Result<()> {
        // KEY RESOLUTION HIERARCHY (same as other OpenAI APIs)
        let api_key = self.resolve_api_key(params, tenant)?;

        info!(
            model = %model,
            has_tenant = tenant.is_some(),
            key_source = self.identify_key_source(params),
            "Resolving Embeddings API key"
        );

        // Build request body
        let input = self.get_input_param(params)?;
        let encoding_format = self
            .get_string_param(params, "encoding_format")
            .unwrap_or_else(|| "float".to_string());

        let mut request_body = json!({
            "model": model,
            "input": input,
            "encoding_format": encoding_format,
        });

        // Add dimensions if specified (for v3 models)
        if let Some(dimensions) = self.get_int_param(params, "dimensions") {
            request_body["dimensions"] = json!(dimensions);
        }

        // Make API request
        let api_url = format!("{}/embeddings", self.api_base);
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
            return Err(anyhow!(
                "OpenAI Embeddings API error {}: {}",
                status,
                error_text
            ));
        }

        let json: serde_json::Value = response.json().await?;

        // Extract embeddings
        let mut output_data = HashMap::new();

        if let Some(data) = json.get("data") {
            output_data.insert(
                "embeddings".to_string(),
                prost_types::Value {
                    kind: Some(prost_types::value::Kind::StringValue(data.to_string())),
                },
            );
        }

        // Extract model
        if let Some(model_used) = json.get("model").and_then(|m| m.as_str()) {
            output_data.insert(
                "model".to_string(),
                prost_types::Value {
                    kind: Some(prost_types::value::Kind::StringValue(
                        model_used.to_string(),
                    )),
                },
            );
        }

        // Extract usage
        if let Some(usage) = json.get("usage") {
            if let Some(total_tokens) = usage.get("total_tokens").and_then(|t| t.as_u64()) {
                output_data.insert(
                    "total_tokens".to_string(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::NumberValue(total_tokens as f64)),
                    },
                );
            }
        }

        // Send output
        tx.send(WorkerClientMsg {
            msg: Some(ClientMsg::Output(Output { data: output_data })),
        })
        .await?;

        Ok(())
    }

    fn resolve_api_key(
        &self,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
    ) -> Result<String> {
        // Priority 1: BYOAPI
        if let Some(key) = self.get_string_param(params, "api_key") {
            info!("Using BYOAPI key from invocation parameters");
            return Ok(key);
        }

        // Priority 2: Tenant key
        if let Some(key) = self.get_string_param(params, "tenant_api_key") {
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

    fn get_input_param(
        &self,
        params: &HashMap<String, prost_types::Value>,
    ) -> Result<serde_json::Value> {
        if let Some(input) = params.get("input") {
            match &input.kind {
                Some(prost_types::value::Kind::StringValue(s)) => Ok(json!(s)),
                Some(prost_types::value::Kind::ListValue(list)) => {
                    let strings: Vec<String> = list
                        .values
                        .iter()
                        .filter_map(|v| {
                            if let Some(prost_types::value::Kind::StringValue(s)) = &v.kind {
                                Some(s.clone())
                            } else {
                                None
                            }
                        })
                        .collect();
                    Ok(json!(strings))
                }
                _ => Err(anyhow!("Invalid input parameter type")),
            }
        } else {
            Err(anyhow!("'input' parameter is required"))
        }
    }

    fn get_string_param(
        &self,
        params: &HashMap<String, prost_types::Value>,
        key: &str,
    ) -> Option<String> {
        params.get(key).and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
    }

    fn get_int_param(
        &self,
        params: &HashMap<String, prost_types::Value>,
        key: &str,
    ) -> Option<i64> {
        params.get(key).and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::NumberValue(n)) => Some(*n as i64),
            _ => None,
        })
    }
}
