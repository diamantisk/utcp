use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::signal;
#[cfg(unix)]
use tokio::signal::unix::{signal as unix_signal, SignalKind};
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use uuid::Uuid;

use prost_types::{value::Kind as ValueKind, ListValue, Value};
use utcp_core::context_backend::{
    ContextEvent, EventMetadata, InMemoryContextBackend, Role, SearchResult,
};
use utcp_core::context_manager::{ContextManager, ContextManagerConfig, NoopEmbeddingProvider};
use utcp_core::embedding_registry::EmbeddingRegistry;
use utcp_core::utcp::v1::tool_capabilities;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    access_policy, parameter, partial, worker_client_msg, worker_server_msg, AccessPolicy,
    Heartbeat, Output, Parameter, Partial, RenewLeaseRequest, Started, ToolCapabilities, ToolInfo,
    ToolInterface, ToolMetadataV2, WorkerAssign, WorkerClientMsg, WorkerHello,
};

type Manager = ContextManager<InMemoryContextBackend, NoopEmbeddingProvider>;

fn get_string_param(params: &HashMap<String, Value>, key: &str) -> Option<String> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::StringValue(s)) => Some(s.clone()),
        Some(ValueKind::StructValue(s)) => {
            s.fields
                .get("string_value")
                .and_then(|inner| match &inner.kind {
                    Some(ValueKind::StringValue(inner_s)) => Some(inner_s.clone()),
                    _ => None,
                })
        }
        _ => None,
    })
}

fn get_number_param(params: &HashMap<String, Value>, key: &str) -> Option<f64> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::NumberValue(n)) => Some(*n),
        Some(ValueKind::StructValue(s)) => {
            s.fields
                .get("number_value")
                .and_then(|inner| match &inner.kind {
                    Some(ValueKind::NumberValue(inner_n)) => Some(*inner_n),
                    _ => None,
                })
        }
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

fn context_event_to_value(event: &ContextEvent) -> Value {
    let mut fields = BTreeMap::new();
    fields.insert(
        "role".into(),
        make_string_value(format!("{:?}", event.role)),
    );
    fields.insert("content".into(), make_string_value(event.content.clone()));
    fields.insert(
        "timestamp".into(),
        make_number_value(event.timestamp as f64),
    );

    if !event.meta.tags.is_empty() {
        let tag_values: Vec<Value> = event
            .meta
            .tags
            .iter()
            .map(|tag| make_string_value(tag.clone()))
            .collect();
        fields.insert(
            "tags".into(),
            Value {
                kind: Some(ValueKind::ListValue(ListValue { values: tag_values })),
            },
        );
    }

    if let Some(trace) = event.meta.trace_id.as_ref() {
        fields.insert("trace_id".into(), make_string_value(trace.clone()));
    }

    fields.insert("event_id".into(), make_string_value(event.id.to_string()));
    fields.insert("seq".into(), make_number_value(event.seq as f64));
    fields.insert("tokens".into(), make_number_value(event.tokens as f64));

    Value {
        kind: Some(ValueKind::StructValue(prost_types::Struct { fields })),
    }
}

fn build_event_list(events: &[ContextEvent]) -> Value {
    let values: Vec<Value> = events.iter().map(context_event_to_value).collect();
    Value {
        kind: Some(ValueKind::ListValue(ListValue { values })),
    }
}

fn parse_tags(raw: Option<String>) -> Vec<String> {
    raw.map(|s| {
        s.split(',')
            .map(|part| part.trim().to_string())
            .filter(|entry| !entry.is_empty())
            .collect()
    })
    .unwrap_or_else(Vec::new)
}

fn normalize_tenant(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        "default".into()
    } else {
        trimmed.to_string()
    }
}

fn parse_role(input: &str) -> Role {
    match input.to_lowercase().as_str() {
        "assistant" => Role::Assistant,
        "system" => Role::System,
        "tool" => Role::Tool,
        _ => Role::User,
    }
}

fn search_result_to_value(result: &SearchResult) -> Value {
    let mut fields = BTreeMap::new();
    fields.insert(
        "similarity".into(),
        make_number_value(result.similarity as f64),
    );
    fields.insert("rank".into(), make_number_value(result.rank as f64));
    if let Some(score) = result.hybrid_score {
        fields.insert("hybrid_score".into(), make_number_value(score as f64));
    }
    fields.insert("snippet".into(), make_string_value(result.snippet.clone()));
    fields.insert("event".into(), context_event_to_value(&result.event));

    Value {
        kind: Some(ValueKind::StructValue(prost_types::Struct { fields })),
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
    let backend = Arc::new(InMemoryContextBackend::new());

    // Use NoopEmbeddingProvider - embeddings will be generated asynchronously via UTCP embedding.text.v1 tool
    let embedder = Arc::new(NoopEmbeddingProvider);
    let embedding_registry = Arc::new(EmbeddingRegistry::new());
    info!("Using NoopEmbeddingProvider with async embedding generation via UTCP");

    let manager_config = ContextManagerConfig {
        token_threshold: std::env::var("UTCP_CONTEXT_TOKEN_THRESHOLD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(50_000),
        incremental_chunk_tokens: std::env::var("UTCP_CONTEXT_INCREMENTAL_CHUNK")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000),
        recent_events_limit: std::env::var("UTCP_CONTEXT_RECENT_LIMIT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20),
        summary_mode: match std::env::var("UTCP_CONTEXT_SUMMARY_MODE")
            .as_deref()
            .unwrap_or("")
        {
            "action-items" => utcp_core::context_backend::SummaryMode::ActionItems,
            "technical" => utcp_core::context_backend::SummaryMode::Technical,
            "keypoints" => utcp_core::context_backend::SummaryMode::Keypoints,
            _ => utcp_core::context_backend::SummaryMode::General,
        },
        embedding_batch_size: std::env::var("UTCP_CONTEXT_EMBEDDING_BATCH_SIZE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10),
        embedding_cache_ttl_secs: std::env::var("UTCP_CONTEXT_CACHE_TTL")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3600),
        enable_incremental_summarization: std::env::var("UTCP_CONTEXT_ENABLE_INCREMENTAL")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(true),
        similarity_threshold: std::env::var("UTCP_CONTEXT_SIMILARITY_THRESHOLD")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.7),
    };

    let context_manager = Arc::new(ContextManager::with_embedding_registry(
        backend,
        embedder,
        manager_config,
        embedding_registry,
    ));
    let mut attempt: u32 = 0;

    loop {
        let manager_ref = context_manager.clone();
        match run_once(&gateway, &instance_id, manager_ref.clone()).await {
            Ok(()) => {
                attempt = 0;
                info!("context-parking: work stream ended; reconnecting in 1s");
                if sleep_with_shutdown(Duration::from_secs(1)).await {
                    info!("context-parking: shutdown during backoff");
                    break;
                }
            }
            Err(e) => {
                attempt = attempt.saturating_add(1);
                let pow = (1u64 << attempt.min(6)) * 500;
                let backoff_ms = pow.min(30_000);
                warn!(error=%e.to_string(), backoff_ms, "context-parking: run failed; will retry");
                if sleep_with_shutdown(Duration::from_millis(backoff_ms)).await {
                    info!("context-parking: shutdown during backoff");
                    break;
                }
            }
        }
    }

    info!("context-parking: exiting");
    Ok(())
}

async fn run_once(
    gateway: &str,
    instance_id: &str,
    manager: Arc<Manager>,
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

    let (stop_tx, stop_rx) = watch::channel(false);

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
                            warn!(error=%e, "context-parking: renew_lease failed");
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
            max_concurrency: 4,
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
            handle_assign(assign, &tx_out, manager.clone(), gateway, &admin_channel).await;
        } else if let Some(worker_server_msg::Msg::Cancel(cancel)) = msg.msg {
            warn!(reason=%cancel.reason, "context-parking: cancel received");
        }
    }

    let _ = stop_tx.send(true);
    Ok(())
}

fn build_tool_info() -> ToolInfo {
    ToolInfo {
        name: "context.parking.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: true,
            supports_cancellation: true,
            supports_batch: false,
            stateful: true,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: 4,
            queue_capacity: 64,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: true,
        }),
        interface: Some(ToolInterface {
            input_params: vec![
                Parameter {
                    name: "action".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Operation to perform (store, fetch, search, summarize, metadata)"
                        .into(),
                    constraints: vec![],
                    default_value: None,
                    example: "store".into(),
                },
                Parameter {
                    name: "session_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Override session identifier".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "abc123".into(),
                },
                Parameter {
                    name: "role".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Message role (user/assistant/system)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "user".into(),
                },
                Parameter {
                    name: "message".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Message content for store operations".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "Hello!".into(),
                },
                Parameter {
                    name: "tags".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Comma separated tags".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "summary,important".into(),
                },
                Parameter {
                    name: "query".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Search query for history lookup".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "error".into(),
                },
                Parameter {
                    name: "max_results".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Limit for search results".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "5".into(),
                },
                Parameter {
                    name: "focus".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Focus area for summarization".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "action-items".into(),
                },
                Parameter {
                    name: "max_tokens".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Desired summary length budget".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "256".into(),
                },
                Parameter {
                    name: "history_limit".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Maximum number of recent messages to include".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "20".into(),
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
                    name: "history".into(),
                    r#type: parameter::Type::Array as i32,
                    required: false,
                    description: "History entries for fetch/search operations".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "[]".into(),
                },
                Parameter {
                    name: "summary".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Generated summary text".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "Summary of last messages".into(),
                },
                Parameter {
                    name: "metadata".into(),
                    r#type: parameter::Type::Map as i32,
                    required: false,
                    description: "Additional metadata (counts, tokens, etc.)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "{}".into(),
                },
            ],
            examples: vec![],
            error_guides: vec![],
            description:
                "Manages conversational history with storage, retrieval, search, and summarization"
                    .into(),
        }),
        metadata: Default::default(),
        tags: vec!["context".into(), "memory".into(), "summarization".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "utcp-demo".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["memory".into(), "conversation".into()],
            keywords: vec![
                "history".into(),
                "summarize".into(),
                "context".into(),
                "search".into(),
            ],
            use_cases: vec![
                "Store chat history".into(),
                "Retrieve relevant messages".into(),
                "Summarize conversation context".into(),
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
    manager: Arc<Manager>,
    gateway: &str,
    _admin_channel: &Channel,
) {
    let Some(start) = assign.start.clone() else {
        error!("context-parking: missing start in assign");
        return;
    };

    let action = get_string_param(&start.parameters, "action")
        .unwrap_or_else(|| "fetch".to_string())
        .to_lowercase();

    let session_override = get_string_param(&start.parameters, "session_id");
    let session_id = session_override
        .as_ref()
        .and_then(|s| {
            if !s.trim().is_empty() {
                Some(s.trim().to_string())
            } else {
                None
            }
        })
        .unwrap_or_else(|| start.session_id.clone());

    let started = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Started(Started {
            invocation_id: assign.invocation_id.clone(),
            session_id: start.session_id.clone(),
        })),
    };
    if tx_out.send(started).await.is_err() {
        return;
    }

    let result = match action.as_str() {
        "store" => {
            handle_store(
                manager.clone(),
                &start.parameters,
                &session_id,
                start.tenant.clone(),
                gateway,
            )
            .await
        }
        "fetch" => {
            handle_fetch(
                manager.clone(),
                &start.parameters,
                &session_id,
                start.tenant.clone(),
            )
            .await
        }
        "search" => {
            handle_search(
                manager.clone(),
                &start.parameters,
                &session_id,
                start.tenant.clone(),
            )
            .await
        }
        "summarize" => {
            handle_summarize(
                manager.clone(),
                &start.parameters,
                &session_id,
                tx_out,
                gateway,
            )
            .await
        }
        "metadata" => handle_metadata(manager.clone(), &session_id, start.tenant.clone()).await,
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
                warn!("context-parking: failed to send output");
            }
        }
        Err(err_msg) => {
            warn!(error=%err_msg, "context-parking: action failed");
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
    manager: Arc<Manager>,
    params: &HashMap<String, Value>,
    session_id: &str,
    tenant_id: String,
    gateway: &str,
) -> Result<HashMap<String, Value>, String> {
    let tenant = normalize_tenant(&tenant_id);
    let role_raw = get_string_param(params, "role").unwrap_or_else(|| "user".into());
    let role = parse_role(&role_raw);
    let message = get_string_param(params, "message")
        .or_else(|| get_string_param(params, "text"))
        .ok_or_else(|| "missing message parameter".to_string())?;

    if message.trim().is_empty() {
        return Err("message parameter is empty".into());
    }

    let tags = parse_tags(get_string_param(params, "tags"));
    let trace_id = get_string_param(params, "trace_id");
    let tool_name = get_string_param(params, "tool_name");

    let mut meta = EventMetadata::default();
    meta.tags = tags;
    meta.trace_id = trace_id;
    meta.tool_name = tool_name;

    let event_id = manager
        .store_event(&tenant, session_id, role, message.clone(), meta)
        .await
        .map_err(|e| e.to_string())?;

    // Spawn async task to generate embedding via UTCP embedding.text.v1 tool
    let manager_clone = manager.clone();
    let tenant_clone = tenant.clone();
    let session_id_clone = session_id.to_string();
    let gateway_clone = gateway.to_string();

    tokio::spawn(async move {
        if let Err(e) = generate_embedding_async(
            manager_clone,
            &tenant_clone,
            &session_id_clone,
            event_id,
            message,
            &gateway_clone,
        )
        .await
        {
            warn!("Failed to generate embedding for event {}: {}", event_id, e);
        }
    });

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("stored"));
    data.insert("event_id".into(), make_string_value(event_id.to_string()));
    Ok(data)
}

async fn generate_embedding_async(
    manager: Arc<Manager>,
    tenant: &str,
    session_id: &str,
    event_id: uuid::Uuid,
    message: String,
    gateway: &str,
) -> Result<(), String> {
    use utcp_core::utcp::v1::{client_to_server_msg, ClientToServerMsg, InvocationRequest};

    // Connect to gateway
    let channel = Channel::from_shared(gateway.to_string())
        .map_err(|e| format!("Invalid gateway URL: {}", e))?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .map_err(|e| format!("Failed to connect to gateway: {}", e))?;

    let mut client = UtcpServiceV1Client::new(channel);

    // Prepare embedding request
    let mut params = HashMap::new();
    params.insert(
        "texts".to_string(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue {
                values: vec![make_string_value(message)],
            })),
        },
    );
    params.insert(
        "quality_preference".to_string(),
        make_string_value("balanced"),
    );

    let start = InvocationRequest {
        tool_name: "embedding.text.v1".to_string(),
        parameters: params,
        priority: 5,
        timeout_ms: 30_000,
        session_id: session_id.to_string(),
        tenant: tenant.to_string(),
        metadata: HashMap::new(),
    };

    // Create request stream
    let (tx, rx) = mpsc::channel::<ClientToServerMsg>(8);
    tx.send(ClientToServerMsg {
        msg: Some(client_to_server_msg::Msg::Start(start)),
    })
    .await
    .map_err(|e| format!("Failed to send start message: {}", e))?;

    let outbound = ReceiverStream::new(rx);

    // Invoke tool
    let response = client
        .invoke(outbound)
        .await
        .map_err(|e| format!("Invoke RPC failed: {}", e))?;

    let mut inbound = response.into_inner();

    // Wait for output
    let mut embeddings: Option<Vec<f32>> = None;
    let mut model_used: Option<String> = None;

    while let Some(msg) = inbound
        .message()
        .await
        .map_err(|e| format!("Stream error: {}", e))?
    {
        use utcp_core::utcp::v1::{server_to_client_msg, ServerToClientMsg};

        if let Some(server_to_client_msg::Msg::Output(output)) = msg.msg {
            // Extract embeddings array
            if let Some(embeddings_value) = output.data.get("embeddings") {
                if let Some(ValueKind::ListValue(list)) = &embeddings_value.kind {
                    if let Some(first_embedding) = list.values.first() {
                        if let Some(ValueKind::ListValue(embedding_list)) = &first_embedding.kind {
                            embeddings = Some(
                                embedding_list
                                    .values
                                    .iter()
                                    .filter_map(|v| match &v.kind {
                                        Some(ValueKind::NumberValue(n)) => Some(*n as f32),
                                        _ => None,
                                    })
                                    .collect(),
                            );
                        }
                    }
                }
            }

            // Extract model_used
            if let Some(model_value) = output.data.get("model_used") {
                if let Some(ValueKind::StringValue(s)) = &model_value.kind {
                    model_used = Some(s.clone());
                }
            }

            break;
        } else if let Some(server_to_client_msg::Msg::Failure(failure)) = msg.msg {
            return Err(format!("Embedding tool failed: {}", failure.error_message));
        }
    }

    let embeddings = embeddings.ok_or_else(|| "No embeddings in response".to_string())?;
    let model_used = model_used.ok_or_else(|| "No model_used in response".to_string())?;

    // Update event with embedding
    manager
        .update_embedding_with_model(tenant, session_id, event_id, embeddings, model_used)
        .await
        .map_err(|e| format!("Failed to update embedding: {}", e))?;

    info!(
        "Successfully generated embedding for event {} using model",
        event_id
    );
    Ok(())
}

async fn retrieve_and_render_prompt(
    gateway: &str,
    namespace: &str,
    name: &str,
    variables: HashMap<String, Value>,
) -> Result<String, String> {
    use utcp_core::utcp::v1::{client_to_server_msg, ClientToServerMsg, InvocationRequest};

    // Connect to gateway
    let channel = Channel::from_shared(gateway.to_string())
        .map_err(|e| format!("Invalid gateway URL: {}", e))?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .map_err(|e| format!("Failed to connect to gateway: {}", e))?;

    let mut client = UtcpServiceV1Client::new(channel);

    // Prepare prompt request
    let mut params = HashMap::new();
    params.insert("action".to_string(), make_string_value("render"));
    params.insert("namespace".to_string(), make_string_value(namespace));
    params.insert("name".to_string(), make_string_value(name));
    params.insert(
        "variables".to_string(),
        Value {
            kind: Some(ValueKind::StructValue(prost_types::Struct {
                fields: variables,
            })),
        },
    );

    let start = InvocationRequest {
        tool_name: "context.prompts.v1".to_string(),
        parameters: params,
        priority: 5,
        timeout_ms: 10_000,
        session_id: String::new(),
        tenant: String::new(),
        metadata: HashMap::new(),
    };

    // Create request stream
    let (tx, rx) = mpsc::channel::<ClientToServerMsg>(8);
    tx.send(ClientToServerMsg {
        msg: Some(client_to_server_msg::Msg::Start(start)),
    })
    .await
    .map_err(|e| format!("Failed to send start message: {}", e))?;

    let outbound = ReceiverStream::new(rx);

    // Invoke tool
    let response = client
        .invoke(outbound)
        .await
        .map_err(|e| format!("Invoke RPC failed: {}", e))?;

    let mut inbound = response.into_inner();

    // Wait for output
    while let Some(msg) = inbound
        .message()
        .await
        .map_err(|e| format!("Stream error: {}", e))?
    {
        use utcp_core::utcp::v1::{server_to_client_msg, ServerToClientMsg};

        if let Some(server_to_client_msg::Msg::Output(output)) = msg.msg {
            // Extract rendered text
            if let Some(rendered_value) = output.data.get("rendered") {
                if let Some(ValueKind::StringValue(s)) = &rendered_value.kind {
                    return Ok(s.clone());
                }
            }
            return Err("No rendered text in response".to_string());
        } else if let Some(server_to_client_msg::Msg::Failure(failure)) = msg.msg {
            return Err(format!("Prompt tool failed: {}", failure.error_message));
        }
    }

    Err("No response from prompt tool".to_string())
}

async fn handle_fetch(
    manager: Arc<Manager>,
    params: &HashMap<String, Value>,
    session_id: &str,
    tenant_id: String,
) -> Result<HashMap<String, Value>, String> {
    let tenant = normalize_tenant(&tenant_id);
    let mode = get_string_param(params, "mode")
        .unwrap_or_else(|| "summary".into())
        .to_lowercase();
    let limit = get_number_param(params, "history_limit")
        .map(|n| n as usize)
        .unwrap_or(20);

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));

    match mode.as_str() {
        "recent" => {
            let events = manager
                .fetch_recent(&tenant, session_id, limit)
                .await
                .map_err(|e| e.to_string())?;
            data.insert("history".into(), build_event_list(&events));
        }
        "full" => {
            let events = manager
                .fetch_full(&tenant, session_id)
                .await
                .map_err(|e| e.to_string())?;
            data.insert("history".into(), build_event_list(&events));
        }
        "keypoints" => {
            let summary = manager
                .fetch_summary(&tenant, session_id)
                .await
                .map_err(|e| e.to_string())?;
            if let Some(summary) = summary {
                let keypoints: Vec<Value> = summary
                    .keypoints
                    .into_iter()
                    .map(make_string_value)
                    .collect();
                data.insert(
                    "keypoints".into(),
                    Value {
                        kind: Some(ValueKind::ListValue(ListValue { values: keypoints })),
                    },
                );
                data.insert(
                    "summary_version".into(),
                    make_number_value(summary.version as f64),
                );
            }
        }
        _ => {
            let summary = manager
                .fetch_summary(&tenant, session_id)
                .await
                .map_err(|e| e.to_string())?;
            if let Some(summary) = summary {
                data.insert("summary".into(), make_string_value(summary.text));
                data.insert(
                    "summary_version".into(),
                    make_number_value(summary.version as f64),
                );
                let keypoints: Vec<Value> = summary
                    .keypoints
                    .into_iter()
                    .map(make_string_value)
                    .collect();
                data.insert(
                    "keypoints".into(),
                    Value {
                        kind: Some(ValueKind::ListValue(ListValue { values: keypoints })),
                    },
                );
            }
            let events = manager
                .fetch_recent(&tenant, session_id, limit)
                .await
                .map_err(|e| e.to_string())?;
            data.insert("history".into(), build_event_list(&events));
        }
    }

    Ok(data)
}

async fn handle_search(
    manager: Arc<Manager>,
    params: &HashMap<String, Value>,
    session_id: &str,
    tenant_id: String,
) -> Result<HashMap<String, Value>, String> {
    let query = get_string_param(params, "query").ok_or_else(|| "missing query".to_string())?;
    if query.trim().is_empty() {
        return Err("query is empty".into());
    }

    let max_results = get_number_param(params, "max_results")
        .map(|n| n as usize)
        .unwrap_or(5);
    let threshold = get_number_param(params, "threshold")
        .map(|n| n as f32)
        .unwrap_or(0.5);
    let tenant = normalize_tenant(&tenant_id);
    let results = manager
        .search(&tenant, session_id, &query, max_results, threshold)
        .await
        .map_err(|e| e.to_string())?;

    let values: Vec<Value> = results.iter().map(search_result_to_value).collect();

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert(
        "results".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue { values })),
        },
    );
    Ok(data)
}

async fn handle_metadata(
    manager: Arc<Manager>,
    session_id: &str,
    tenant_id: String,
) -> Result<HashMap<String, Value>, String> {
    let tenant = normalize_tenant(&tenant_id);
    let events = manager
        .fetch_full(&tenant, session_id)
        .await
        .map_err(|e| e.to_string())?;
    let total_messages = events.len() as f64;

    let mut role_counter: BTreeMap<String, usize> = BTreeMap::new();
    for event in &events {
        *role_counter
            .entry(format!("{:?}", event.role))
            .or_insert(0usize) += 1;
    }

    let mut role_fields = BTreeMap::new();
    for (role, count) in role_counter {
        role_fields.insert(role, make_number_value(count as f64));
    }

    let mut counts = BTreeMap::new();
    counts.insert("total_messages".into(), make_number_value(total_messages));
    counts.insert(
        "role_counts".into(),
        Value {
            kind: Some(ValueKind::StructValue(prost_types::Struct {
                fields: role_fields,
            })),
        },
    );

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert(
        "metadata".into(),
        Value {
            kind: Some(ValueKind::StructValue(prost_types::Struct {
                fields: counts,
            })),
        },
    );
    Ok(data)
}

async fn handle_summarize(
    manager: Arc<Manager>,
    params: &HashMap<String, Value>,
    session_id: &str,
    tx_out: &mpsc::Sender<WorkerClientMsg>,
    gateway: &str,
) -> Result<HashMap<String, Value>, String> {
    let focus = get_string_param(params, "focus").unwrap_or_else(|| "general".into());
    let history_limit = get_number_param(params, "history_limit")
        .map(|n| n as usize)
        .unwrap_or(32);
    let tenant = params
        .get("tenant_override")
        .and_then(|v| match &v.kind {
            Some(ValueKind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_default();
    let tenant = normalize_tenant(&tenant);

    tx_out
        .send(WorkerClientMsg {
            msg: Some(worker_client_msg::Msg::Partial(Partial {
                payload: Some(partial::Payload::Tokens("summarizing context...".into())),
                progress: 0.1,
            })),
        })
        .await
        .ok();

    let events = manager
        .fetch_recent(&tenant, session_id, history_limit)
        .await
        .map_err(|e| e.to_string())?;
    if events.is_empty() {
        return Err("no history available for summarization".into());
    }

    // Retrieve and render prompt template from prompt manager
    let context_text = events
        .iter()
        .map(|e| format!("{:?}: {}", e.role, e.content))
        .collect::<Vec<_>>()
        .join("\n");

    let mut prompt_vars = HashMap::new();
    prompt_vars.insert("context".to_string(), make_string_value(&context_text));
    prompt_vars.insert("focus".to_string(), make_string_value(&focus));
    prompt_vars.insert("max_tokens".to_string(), make_number_value(256.0));
    prompt_vars.insert("max_keypoints".to_string(), make_number_value(5.0));

    // Try to fetch prompt from prompt manager, fall back to compression if unavailable
    let rendered_prompt =
        retrieve_and_render_prompt(gateway, "summarization", &focus, prompt_vars.clone()).await;

    let summary = match rendered_prompt {
        Ok(prompt_text) => {
            // Send partial progress
            tx_out
                .send(WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Partial(Partial {
                        payload: Some(partial::Payload::Tokens(format!(
                            "Using {} prompt template",
                            focus
                        ))),
                        progress: 0.3,
                    })),
                })
                .await
                .ok();

            // TODO: In production, invoke LLM tool with rendered_prompt
            // For now, use existing compress() method
            info!(
                "Retrieved prompt template for '{}': {}",
                focus,
                prompt_text.chars().take(100).collect::<String>()
            );
            manager
                .compress(&tenant, session_id)
                .await
                .map_err(|e| e.to_string())?
        }
        Err(e) => {
            warn!(
                "Failed to retrieve prompt template: {}, using default compression",
                e
            );
            manager
                .compress(&tenant, session_id)
                .await
                .map_err(|e| e.to_string())?
        }
    };

    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("ok"));
    data.insert("summary".into(), make_string_value(summary.text.clone()));
    data.insert(
        "summary_version".into(),
        make_number_value(summary.version as f64),
    );
    data.insert("focus".into(), make_string_value(focus));
    let keypoints: Vec<Value> = summary
        .keypoints
        .iter()
        .map(|kp| make_string_value(kp.clone()))
        .collect();
    data.insert(
        "keypoints".into(),
        Value {
            kind: Some(ValueKind::ListValue(ListValue { values: keypoints })),
        },
    );
    data.insert("history".into(), build_event_list(&events));
    Ok(data)
}
