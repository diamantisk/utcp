mod prompt_backend;
mod template_renderer;

use prompt_backend::{InMemoryPromptBackend, PromptBackend, PromptMetadata, PromptTemplate};
use template_renderer::TemplateRenderer;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::signal;
#[cfg(unix)]
use tokio::signal::unix::{signal as unix_signal, SignalKind};
use tokio::sync::mpsc;
use tokio::time::{interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use uuid::Uuid;

use prost_types::{value::Kind as ValueKind, ListValue, Struct, Value};
use utcp_core::utcp::v1::tool_capabilities;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg, worker_server_msg, AccessPolicy, Heartbeat,
    Output, Parameter, RenewLeaseRequest, Started, ToolCapabilities, ToolInfo, ToolInterface,
    ToolMetadataV2, WorkerAssign, WorkerClientMsg, WorkerHello,
};

// Helper functions for parameter extraction
fn get_string_param(params: &HashMap<String, Value>, key: &str) -> Option<String> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::StringValue(s)) => Some(s.clone()),
        _ => None,
    })
}

fn get_number_param(params: &HashMap<String, Value>, key: &str) -> Option<f64> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::NumberValue(n)) => Some(*n),
        _ => None,
    })
}

fn get_map_param(params: &HashMap<String, Value>, key: &str) -> Option<HashMap<String, Value>> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::StructValue(s)) => Some(s.fields.clone()),
        _ => None,
    })
}

fn make_string_value(value: impl Into<String>) -> Value {
    Value {
        kind: Some(ValueKind::StringValue(value.into())),
    }
}

fn make_number_value(value: f64) -> Value {
    Value {
        kind: Some(ValueKind::NumberValue(value)),
    }
}

fn parse_tags(raw: Option<String>) -> Vec<String> {
    raw.map(|s| {
        s.split(',')
            .map(|part| part.trim().to_string())
            .filter(|entry| !entry.is_empty())
            .collect()
    })
    .unwrap_or_default()
}

fn normalize_tenant(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn prompt_template_to_value(template: &PromptTemplate) -> Value {
    let mut fields = BTreeMap::new();

    fields.insert("id".into(), make_string_value(template.id.to_string()));
    fields.insert("namespace".into(), make_string_value(&template.namespace));
    fields.insert("name".into(), make_string_value(&template.name));
    fields.insert("version".into(), make_number_value(template.version as f64));
    fields.insert("content".into(), make_string_value(&template.content));

    // Variables array
    let var_values: Vec<Value> = template
        .variables
        .iter()
        .map(|v| make_string_value(v.clone()))
        .collect();
    fields.insert(
        "variables".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue { values: var_values })),
        },
    );

    if let Some(tenant) = &template.tenant_id {
        fields.insert("tenant_id".into(), make_string_value(tenant));
    }

    // Metadata
    let mut meta_fields = BTreeMap::new();
    meta_fields.insert(
        "description".into(),
        make_string_value(&template.metadata.description),
    );

    let tag_values: Vec<Value> = template
        .metadata
        .tags
        .iter()
        .map(|t| make_string_value(t.clone()))
        .collect();
    meta_fields.insert(
        "tags".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue { values: tag_values })),
        },
    );

    let hint_values: Vec<Value> = template
        .metadata
        .model_hints
        .iter()
        .map(|h| make_string_value(h.clone()))
        .collect();
    meta_fields.insert(
        "model_hints".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue {
                values: hint_values,
            })),
        },
    );

    meta_fields.insert(
        "usage_count".into(),
        make_number_value(template.metadata.usage_count as f64),
    );

    if let Some(score) = template.metadata.performance_score {
        meta_fields.insert("performance_score".into(), make_number_value(score as f64));
    }

    if let Some(author) = &template.metadata.author {
        meta_fields.insert("author".into(), make_string_value(author));
    }

    fields.insert(
        "metadata".into(),
        Value {
            kind: Some(ValueKind::StructValue(Struct {
                fields: meta_fields,
            })),
        },
    );

    fields.insert(
        "created_at".into(),
        make_number_value(template.created_at as f64),
    );
    fields.insert(
        "updated_at".into(),
        make_number_value(template.updated_at as f64),
    );

    Value {
        kind: Some(ValueKind::StructValue(Struct { fields })),
    }
}

async fn shutdown_signal() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ctrl_c = signal::ctrl_c();

    #[cfg(unix)]
    {
        let mut sigint = unix_signal(SignalKind::interrupt())?;
        let mut sigterm = unix_signal(SignalKind::terminate())?;
        tokio::select! {
            _ = ctrl_c => {},
            _ = sigint.recv() => {},
            _ = sigterm.recv() => {},
        }
    }

    #[cfg(not(unix))]
    {
        ctrl_c.await?;
    }

    Ok(())
}

async fn sleep_with_shutdown(dur: Duration) -> bool {
    tokio::select! {
        _ = shutdown_signal() => true,
        _ = sleep(dur) => false,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id =
        std::env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| Uuid::now_v7().to_string());

    let backend = Arc::new(InMemoryPromptBackend::new());
    let renderer = Arc::new(TemplateRenderer::new());
    info!("Prompt manager initialized with InMemoryBackend");

    // Initialize default prompts
    if let Err(e) = initialize_default_prompts(backend.clone()).await {
        warn!("Failed to initialize default prompts: {}", e);
    }

    let mut attempt: u32 = 0;

    loop {
        match run_once(&gateway, &instance_id, backend.clone(), renderer.clone()).await {
            Ok(()) => {
                attempt = 0;
                info!("prompt-manager: work stream ended; reconnecting in 1s");
                if sleep_with_shutdown(Duration::from_secs(1)).await {
                    info!("prompt-manager: shutdown during backoff");
                    break;
                }
            }
            Err(e) => {
                attempt = attempt.saturating_add(1);
                let pow = (1u64 << attempt.min(6)) * 500;
                let backoff_ms = pow.min(30_000);
                warn!(error=%e.to_string(), backoff_ms, "prompt-manager: run failed; will retry");
                if sleep_with_shutdown(Duration::from_millis(backoff_ms)).await {
                    info!("prompt-manager: shutdown during backoff");
                    break;
                }
            }
        }
    }

    info!("prompt-manager: exiting");
    Ok(())
}

async fn run_once(
    gateway: &str,
    instance_id: &str,
    backend: Arc<InMemoryPromptBackend>,
    renderer: Arc<TemplateRenderer>,
) -> Result<(), Box<dyn std::error::Error>> {
    let channel = Channel::from_shared(gateway.to_string())?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let admin_channel = Channel::from_shared(gateway.to_string())?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel);

    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let tx_out = tx.clone();

    let tool_info = build_tool_info();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);

    // Heartbeats
    {
        let mut hb_stop = stop_rx.clone();
        let hb_tx = tx_out.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(20));
            loop {
                tokio::select! {
                    _ = hb_stop.changed() => { if *hb_stop.borrow() { break; } }
                    _ = ticker.tick() => {
                        let ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
                        if hb_tx.send(WorkerClientMsg { msg: Some(worker_client_msg::Msg::Hb(Heartbeat { at_millis: ms })) }).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }

    // Renew lease
    {
        let mut renew_stop = stop_rx.clone();
        let inst = instance_id.to_string();
        let mut admin_client = UtcpServiceV1Client::new(admin_channel.clone());
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(45));
            loop {
                tokio::select! {
                    _ = renew_stop.changed() => { if *renew_stop.borrow() { break; } }
                    _ = ticker.tick() => {
                        if let Err(e) = admin_client.renew_lease(RenewLeaseRequest{ instance_id: inst.clone(), lease_seconds: 60 }).await {
                            warn!(error=%e, "prompt-manager: renew_lease failed");
                        }
                    }
                }
            }
        });
    }

    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id: instance_id.to_string(),
            max_concurrency: 8,
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };

    tx.send(hello).await?;
    let outbound = ReceiverStream::new(rx);
    let work_resp = runtime_client.work(outbound).await?;
    let mut inbound = work_resp.into_inner();

    while let Some(msg) = inbound.message().await? {
        if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
            handle_assign(assign, &tx_out, backend.clone(), renderer.clone()).await;
        } else if let Some(worker_server_msg::Msg::Cancel(cancel)) = msg.msg {
            warn!(reason=%cancel.reason, "prompt-manager: cancel received");
        }
    }

    let _ = stop_tx.send(true);
    Ok(())
}

fn build_tool_info() -> ToolInfo {
    ToolInfo {
        name: "context.prompts.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: true,
            supports_batch: false,
            stateful: true,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: 8,
            queue_capacity: 32,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: true,
        }),
        interface: Some(ToolInterface {
            input_params: vec![
                Parameter {
                    name: "action".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Operation: store, retrieve, list, update, delete, render, search"
                        .into(),
                    constraints: vec![],
                    default_value: None,
                    example: "retrieve".into(),
                },
                Parameter {
                    name: "namespace".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Prompt namespace (e.g., 'summarization', 'translation')".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "summarization".into(),
                },
                Parameter {
                    name: "name".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Prompt name within namespace".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "general".into(),
                },
                Parameter {
                    name: "version".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Specific version (default: latest)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "2".into(),
                },
                Parameter {
                    name: "content".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Prompt template content (for store/update)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "Summarize: {{context}}".into(),
                },
                Parameter {
                    name: "variables".into(),
                    r#type: parameter::Type::Map as i32,
                    required: false,
                    description: "Variable values for rendering (for render action)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "{}".into(),
                },
                Parameter {
                    name: "description".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Human-readable description".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "General-purpose summarization".into(),
                },
                Parameter {
                    name: "tags".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Comma-separated tags".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "summary,general".into(),
                },
                Parameter {
                    name: "model_hints".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Comma-separated recommended models".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "gpt-4,claude-3-opus".into(),
                },
                Parameter {
                    name: "query".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Search query (for search action)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "technical summary".into(),
                },
            ],
            output_params: vec![
                Parameter {
                    name: "status".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Operation status".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "ok".into(),
                },
                Parameter {
                    name: "prompt".into(),
                    r#type: parameter::Type::Map as i32,
                    required: false,
                    description: "Prompt template object".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "{}".into(),
                },
                Parameter {
                    name: "prompts".into(),
                    r#type: parameter::Type::Array as i32,
                    required: false,
                    description: "List of prompt templates".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "[]".into(),
                },
                Parameter {
                    name: "rendered".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Rendered prompt text".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "Summarize...".into(),
                },
                Parameter {
                    name: "prompt_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Prompt ID".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "uuid".into(),
                },
                Parameter {
                    name: "version".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Version number".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "1".into(),
                },
            ],
            examples: vec![],
            error_guides: vec![],
            description:
                "Centralized prompt repository with versioning, namespaces, and template rendering"
                    .into(),
        }),
        metadata: Default::default(),
        tags: vec!["prompts".into(), "templates".into(), "management".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "utcp-demo".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["management".into(), "prompts".into()],
            keywords: vec![
                "templates".into(),
                "versioning".into(),
                "prompts".into(),
                "rendering".into(),
            ],
            use_cases: vec![
                "Store and version prompt templates".into(),
                "Render templates with variables".into(),
                "Search and discover prompts".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
    }
}

async fn handle_assign(
    assign: WorkerAssign,
    tx_out: &mpsc::Sender<WorkerClientMsg>,
    backend: Arc<InMemoryPromptBackend>,
    renderer: Arc<TemplateRenderer>,
) {
    let Some(start) = assign.start.clone() else {
        error!("prompt-manager: missing start in assign");
        return;
    };

    let action = get_string_param(&start.parameters, "action")
        .unwrap_or_else(|| "list".to_string())
        .to_lowercase();

    let started = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Started(Started {
            invocation_id: assign.invocation_id.clone(),
            session_id: start.session_id.clone(),
        })),
    };
    if tx_out.send(started).await.is_err() {
        return;
    }

    let tenant_id = normalize_tenant(&start.tenant);

    let result = match action.as_str() {
        "store" => handle_store(backend, &start.parameters, tenant_id).await,
        "retrieve" => handle_retrieve(backend, &start.parameters, tenant_id).await,
        "list" => handle_list(backend, &start.parameters, tenant_id).await,
        "update" => handle_update(backend, &start.parameters, tenant_id).await,
        "delete" => handle_delete(backend, &start.parameters, tenant_id).await,
        "render" => handle_render(backend, renderer, &start.parameters, tenant_id).await,
        "search" => handle_search(backend, &start.parameters, tenant_id).await,
        other => Err(format!("unsupported action: {}", other)),
    };

    match result {
        Ok(output_map) => {
            if tx_out
                .send(WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Output(Output { data: output_map })),
                })
                .await
                .is_err()
            {
                warn!("prompt-manager: failed to send output");
            }
        }
        Err(err_msg) => {
            warn!(error=%err_msg, "prompt-manager: action failed");
            let mut data = HashMap::new();
            data.insert("status".into(), make_string_value("error"));
            data.insert("error".into(), make_string_value(err_msg));
            let _ = tx_out
                .send(WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Output(Output { data })),
                })
                .await;
        }
    }
}

async fn handle_store(
    backend: Arc<InMemoryPromptBackend>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let namespace =
        get_string_param(params, "namespace").ok_or_else(|| "missing namespace".to_string())?;
    let name = get_string_param(params, "name").ok_or_else(|| "missing name".to_string())?;
    let content =
        get_string_param(params, "content").ok_or_else(|| "missing content".to_string())?;

    let description = get_string_param(params, "description").unwrap_or_default();
    let tags = parse_tags(get_string_param(params, "tags"));
    let model_hints = parse_tags(get_string_param(params, "model_hints"));

    let template = PromptTemplate {
        id: Uuid::nil(),
        namespace,
        name,
        version: 0, // auto-increment
        content,
        variables: vec![],
        tenant_id,
        metadata: PromptMetadata {
            description,
            tags,
            model_hints,
            performance_score: None,
            usage_count: 0,
            author: None,
        },
        created_at: 0,
        updated_at: 0,
        is_deleted: false,
    };

    let id = backend
        .store(template.clone())
        .await
        .map_err(|e| e.to_string())?;

    // Retrieve to get actual version
    let stored = backend
        .retrieve(
            &template.namespace,
            &template.name,
            None,
            template.tenant_id.as_deref(),
        )
        .await
        .map_err(|e| e.to_string())?;

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert("prompt_id".into(), make_string_value(id.to_string()));
    data.insert("version".into(), make_number_value(stored.version as f64));
    Ok(data)
}

async fn handle_retrieve(
    backend: Arc<InMemoryPromptBackend>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let namespace =
        get_string_param(params, "namespace").ok_or_else(|| "missing namespace".to_string())?;
    let name = get_string_param(params, "name").ok_or_else(|| "missing name".to_string())?;
    let version = get_number_param(params, "version").map(|v| v as u32);

    let template = backend
        .retrieve(&namespace, &name, version, tenant_id.as_deref())
        .await
        .map_err(|e| e.to_string())?;

    // Increment usage counter
    let _ = backend
        .increment_usage(&namespace, &name, tenant_id.as_deref())
        .await;

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert("prompt".into(), prompt_template_to_value(&template));
    Ok(data)
}

async fn handle_list(
    backend: Arc<InMemoryPromptBackend>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let namespace = get_string_param(params, "namespace");

    let templates = backend
        .list(namespace.as_deref(), tenant_id.as_deref())
        .await
        .map_err(|e| e.to_string())?;

    let values: Vec<Value> = templates.iter().map(prompt_template_to_value).collect();

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert(
        "prompts".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue { values })),
        },
    );
    Ok(data)
}

async fn handle_update(
    backend: Arc<InMemoryPromptBackend>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let namespace =
        get_string_param(params, "namespace").ok_or_else(|| "missing namespace".to_string())?;
    let name = get_string_param(params, "name").ok_or_else(|| "missing name".to_string())?;
    let content =
        get_string_param(params, "content").ok_or_else(|| "missing content".to_string())?;

    let updated = backend
        .update(&namespace, &name, content, tenant_id.as_deref())
        .await
        .map_err(|e| e.to_string())?;

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert(
        "prompt_id".into(),
        make_string_value(updated.id.to_string()),
    );
    data.insert("version".into(), make_number_value(updated.version as f64));
    Ok(data)
}

async fn handle_delete(
    backend: Arc<InMemoryPromptBackend>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let namespace =
        get_string_param(params, "namespace").ok_or_else(|| "missing namespace".to_string())?;
    let name = get_string_param(params, "name").ok_or_else(|| "missing name".to_string())?;

    backend
        .delete(&namespace, &name, tenant_id.as_deref())
        .await
        .map_err(|e| e.to_string())?;

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    Ok(data)
}

async fn handle_render(
    backend: Arc<InMemoryPromptBackend>,
    renderer: Arc<TemplateRenderer>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let namespace =
        get_string_param(params, "namespace").ok_or_else(|| "missing namespace".to_string())?;
    let name = get_string_param(params, "name").ok_or_else(|| "missing name".to_string())?;
    let version = get_number_param(params, "version").map(|v| v as u32);

    let variables = get_map_param(params, "variables").unwrap_or_default();

    // Convert prost Value to serde_json Value
    let json_variables: HashMap<String, serde_json::Value> = variables
        .into_iter()
        .map(|(k, v)| (k, prost_value_to_json(&v)))
        .collect();

    // Retrieve template
    let template = backend
        .retrieve(&namespace, &name, version, tenant_id.as_deref())
        .await
        .map_err(|e| e.to_string())?;

    // Increment usage
    let _ = backend
        .increment_usage(&namespace, &name, tenant_id.as_deref())
        .await;

    // Render
    let rendered = renderer
        .render(&template.content, &json_variables)
        .map_err(|e| format!("render error: {}", e))?;

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert("rendered".into(), make_string_value(rendered));
    data.insert("version".into(), make_number_value(template.version as f64));
    Ok(data)
}

async fn handle_search(
    backend: Arc<InMemoryPromptBackend>,
    params: &HashMap<String, Value>,
    tenant_id: Option<String>,
) -> Result<HashMap<String, Value>, String> {
    let query = get_string_param(params, "query").ok_or_else(|| "missing query".to_string())?;
    let namespace = get_string_param(params, "namespace");

    let templates = backend
        .search(&query, namespace.as_deref(), tenant_id.as_deref())
        .await
        .map_err(|e| e.to_string())?;

    let values: Vec<Value> = templates.iter().map(prompt_template_to_value).collect();

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert(
        "prompts".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue { values })),
        },
    );
    Ok(data)
}

fn prost_value_to_json(value: &Value) -> serde_json::Value {
    match &value.kind {
        Some(ValueKind::NullValue(_)) => serde_json::Value::Null,
        Some(ValueKind::NumberValue(n)) => serde_json::json!(n),
        Some(ValueKind::StringValue(s)) => serde_json::json!(s),
        Some(ValueKind::BoolValue(b)) => serde_json::json!(b),
        Some(ValueKind::StructValue(s)) => {
            let map: serde_json::Map<String, serde_json::Value> = s
                .fields
                .iter()
                .map(|(k, v)| (k.clone(), prost_value_to_json(v)))
                .collect();
            serde_json::Value::Object(map)
        }
        Some(ValueKind::ListValue(l)) => {
            let arr: Vec<serde_json::Value> = l.values.iter().map(prost_value_to_json).collect();
            serde_json::Value::Array(arr)
        }
        None => serde_json::Value::Null,
    }
}

async fn initialize_default_prompts(backend: Arc<InMemoryPromptBackend>) -> Result<(), String> {
    info!("Initializing default prompts...");

    // Summarization prompts
    let prompts = vec![
        PromptTemplate {
            id: Uuid::nil(),
            namespace: "summarization".into(),
            name: "general".into(),
            version: 0,
            content: r#"Summarize the following conversation context in a clear and concise manner.

Context:
{{context}}

Focus: {{focus}}
Max tokens: {{max_tokens}}

Provide a balanced summary that captures the main points and key information."#.into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "General-purpose conversation summarization".into(),
                tags: vec!["summary".into(), "general".into(), "balanced".into()],
                model_hints: vec!["gpt-4".into(), "claude-3-opus".into()],
                performance_score: None,
                usage_count: 0,
                author: Some("utcp-system".into()),
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        },
        PromptTemplate {
            id: Uuid::nil(),
            namespace: "summarization".into(),
            name: "technical".into(),
            version: 0,
            content: r#"Provide a technical summary of the following conversation, focusing on:
- Technical concepts and terminology
- Implementation details
- Code snippets and examples
- Architecture decisions

Context:
{{context}}

Max tokens: {{max_tokens}}

Format the summary for a technical audience, preserving accuracy and detail."#.into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "Technical conversation summarization with code focus".into(),
                tags: vec!["summary".into(), "technical".into(), "code".into()],
                model_hints: vec!["gpt-4".into(), "claude-3-opus".into()],
                performance_score: None,
                usage_count: 0,
                author: Some("utcp-system".into()),
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        },
        PromptTemplate {
            id: Uuid::nil(),
            namespace: "summarization".into(),
            name: "action-items".into(),
            version: 0,
            content: r#"Extract and list all action items, decisions, and next steps from the conversation.

Context:
{{context}}

Format as a bulleted list with:
- Clear action items
- Responsible parties (if mentioned)
- Deadlines (if mentioned)
- Decisions made
- Open questions

Focus on actionable outcomes."#.into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "Extract action items and decisions from conversation".into(),
                tags: vec!["summary".into(), "action-items".into(), "decisions".into()],
                model_hints: vec!["gpt-4".into(), "claude-3-sonnet".into()],
                performance_score: None,
                usage_count: 0,
                author: Some("utcp-system".into()),
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        },
        PromptTemplate {
            id: Uuid::nil(),
            namespace: "summarization".into(),
            name: "keypoints".into(),
            version: 0,
            content: r#"Extract the key points from the conversation in a concise bullet list.

Context:
{{context}}

Limit: {{max_keypoints}} key points

Format:
- Brief, single-sentence key points
- Most important information first
- No explanations or details
- Objective and factual"#.into(),
            variables: vec![],
            tenant_id: None,
            metadata: PromptMetadata {
                description: "Extract key points as concise bullets".into(),
                tags: vec!["summary".into(), "keypoints".into(), "brief".into()],
                model_hints: vec!["gpt-3.5-turbo".into(), "claude-3-haiku".into()],
                performance_score: None,
                usage_count: 0,
                author: Some("utcp-system".into()),
            },
            created_at: 0,
            updated_at: 0,
            is_deleted: false,
        },
    ];

    for prompt in prompts {
        match backend.store(prompt.clone()).await {
            Ok(id) => info!(
                "Initialized prompt: {}/{} (id: {})",
                prompt.namespace, prompt.name, id
            ),
            Err(e) => warn!(
                "Failed to initialize prompt {}/{}: {}",
                prompt.namespace, prompt.name, e
            ),
        }
    }

    info!("Default prompts initialized");
    Ok(())
}
