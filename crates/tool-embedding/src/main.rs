mod providers;

use providers::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::signal;
use tokio::sync::mpsc;
use tokio::time::interval;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use uuid::Uuid;

use prost_types::{value::Kind as ValueKind, ListValue, Value};
use utcp_core::utcp::v1::tool_capabilities;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg, worker_server_msg, AccessPolicy, Heartbeat,
    Output, Parameter, RenewLeaseRequest, Started, ToolCapabilities, ToolInfo, ToolInterface,
    ToolMetadataV2, WorkerAssign, WorkerClientMsg, WorkerHello,
};

fn get_string_param(params: &HashMap<String, Value>, key: &str) -> Option<String> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::StringValue(s)) => Some(s.clone()),
        _ => None,
    })
}

fn get_array_param(params: &HashMap<String, Value>, key: &str) -> Option<Vec<String>> {
    params.get(key).and_then(|value| match &value.kind {
        Some(ValueKind::ListValue(list)) => Some(
            list.values
                .iter()
                .filter_map(|v| match &v.kind {
                    Some(ValueKind::StringValue(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    })
}

fn get_bool_param(params: &HashMap<String, Value>, key: &str, default: bool) -> bool {
    params
        .get(key)
        .and_then(|value| match &value.kind {
            Some(ValueKind::BoolValue(b)) => Some(*b),
            _ => None,
        })
        .unwrap_or(default)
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

fn make_array_value(values: Vec<Value>) -> Value {
    Value {
        kind: Some(ValueKind::ListValue(ListValue { values })),
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigint = signal(SignalKind::interrupt()).unwrap();
        let mut sigterm = signal(SignalKind::terminate()).unwrap();
        tokio::select! {
            _ = sigint.recv() => {},
            _ = sigterm.recv() => {},
        }
    }

    #[cfg(not(unix))]
    {
        signal::ctrl_c().await.ok();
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

    info!("tool-embedding: initializing providers");

    // Build provider registry
    let mut registry = ProviderRegistry::new();

    // 1. FastEmbed (if enabled)
    #[cfg(feature = "fastembed-provider")]
    {
        match fastembed::FastEmbedProvider::new(None).await {
            Ok(provider) => {
                info!("FastEmbed provider initialized: {}", provider.model_info());
                registry.register(Box::new(provider));
            }
            Err(e) => {
                warn!("Failed to initialize FastEmbed: {}", e);
            }
        }
    }

    // 2. OpenAI (if API key available)
    if let Ok(provider) = openai::OpenAIProvider::from_env(Some("text-embedding-3-small")) {
        info!("OpenAI provider initialized: {}", provider.model_info());
        registry.register(Box::new(provider));
    } else {
        info!("OpenAI provider not available (OPENAI_API_KEY not set)");
    }

    // 3. Hash fallback (always available)
    let hash_provider = hash::HashEmbeddingProvider::new(Some(384));
    info!(
        "Hash fallback provider initialized: {}",
        hash_provider.model_info()
    );
    registry.register(Box::new(hash_provider));

    info!("Available embedding models:");
    for model in registry.list_models() {
        info!("  - {}", model);
    }

    let registry = Arc::new(registry);
    let mut attempt: u32 = 0;

    loop {
        let registry_ref = registry.clone();
        match run_once(&gateway, &instance_id, registry_ref).await {
            Ok(()) => {
                attempt = 0;
                info!("tool-embedding: work stream ended; reconnecting in 1s");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => {
                attempt = attempt.saturating_add(1);
                let backoff_ms = (1u64 << attempt.min(6)) * 500;
                warn!(
                    error = %e,
                    backoff_ms,
                    "tool-embedding: run failed; will retry"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms.min(30_000))).await;
            }
        }
    }
}

async fn run_once(
    gateway: &str,
    instance_id: &str,
    registry: Arc<ProviderRegistry>,
) -> Result<(), Box<dyn std::error::Error>> {
    let channel = Channel::from_shared(gateway.to_string())?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .connect()
        .await?;

    let admin_channel = channel.clone();
    let mut runtime_client = ToolRuntimeV1Client::new(channel);

    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let tx_out = tx.clone();

    let tool_info = build_tool_info(&registry);

    // Heartbeat task
    let hb_tx = tx_out.clone();
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(20));
        loop {
            ticker.tick().await;
            let ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            if hb_tx
                .send(WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Hb(Heartbeat { at_millis: ms })),
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // Lease renewal task
    let inst = instance_id.to_string();
    let mut admin_client = UtcpServiceV1Client::new(admin_channel);
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(45));
        loop {
            ticker.tick().await;
            if let Err(e) = admin_client
                .renew_lease(RenewLeaseRequest {
                    instance_id: inst.clone(),
                    lease_seconds: 60,
                })
                .await
            {
                warn!(error = %e, "tool-embedding: renew_lease failed");
            }
        }
    });

    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info),
            instance_id: instance_id.to_string(),
            max_concurrency: 10, // Can handle multiple embedding requests concurrently
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };

    tx.send(hello).await?;
    let outbound = ReceiverStream::new(rx);
    let work_resp = runtime_client.work(outbound).await?;
    let mut inbound = work_resp.into_inner();

    info!("tool-embedding: connected to gateway, awaiting assignments");

    while let Some(msg) = inbound.message().await? {
        if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
            let registry_clone = registry.clone();
            let tx_clone = tx_out.clone();
            tokio::spawn(async move {
                handle_assign(assign, &tx_clone, registry_clone).await;
            });
        } else if let Some(worker_server_msg::Msg::Cancel(cancel)) = msg.msg {
            warn!(reason = %cancel.reason, "tool-embedding: cancel received");
        }
    }

    Ok(())
}

fn build_tool_info(registry: &ProviderRegistry) -> ToolInfo {
    let available_models = registry
        .list_models()
        .iter()
        .map(|m| format!("• {} - {}", m.model_id, m.display_name))
        .collect::<Vec<_>>()
        .join("\n");

    ToolInfo {
        name: "embedding.text.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            supports_batch: true,
            stateful: false,
            requires_auth: false,
            max_batch_size: 100,
            max_concurrency: 10,
            queue_capacity: 128,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: false,
        }),
        interface: Some(ToolInterface {
            input_params: vec![
                Parameter {
                    name: "texts".into(),
                    r#type: parameter::Type::Array as i32,
                    required: true,
                    description: "Array of texts to embed".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "[\"hello world\", \"test\"]".into(),
                },
                Parameter {
                    name: "model".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: format!(
                        "Embedding model to use (auto-select if omitted).\nAvailable:\n{}",
                        available_models
                    ),
                    constraints: vec![],
                    default_value: None,
                    example: "fastembed:all-MiniLM-L6-v2".into(),
                },
                Parameter {
                    name: "normalize".into(),
                    r#type: parameter::Type::Boolean as i32,
                    required: false,
                    description: "Normalize vectors to unit length (default: true)".into(),
                    constraints: vec![],
                    default_value: Some(make_bool_param(&HashMap::new(), "normalize", true).into()),
                    example: "true".into(),
                },
                Parameter {
                    name: "quality_preference".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Quality preference for auto-selection: high, medium, low, fastest, cheapest".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "high".into(),
                },
            ],
            output_params: vec![
                Parameter {
                    name: "embeddings".into(),
                    r#type: parameter::Type::Array as i32,
                    required: true,
                    description: "Array of embedding vectors (each is an array of floats)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "[[0.1, 0.2, ...], ...]".into(),
                },
                Parameter {
                    name: "model_used".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Model that generated the embeddings".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "fastembed:all-MiniLM-L6-v2".into(),
                },
                Parameter {
                    name: "dimensions".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: true,
                    description: "Dimensionality of embeddings".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "384".into(),
                },
                Parameter {
                    name: "tokens_used".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: true,
                    description: "Total tokens processed".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "100".into(),
                },
                Parameter {
                    name: "cost_usd".into(),
                    r#type: parameter::Type::Number as i32,
                    required: true,
                    description: "Cost in USD for this operation".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "0.000002".into(),
                },
                Parameter {
                    name: "latency_ms".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: true,
                    description: "Time taken in milliseconds".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "45".into(),
                },
            ],
            examples: vec![],
            error_guides: vec![],
            description: "Generate text embeddings using various models (FastEmbed, OpenAI, etc.)".into(),
        }),
        metadata: Default::default(),
        tags: vec!["embedding".into(), "ml".into(), "vector".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "utcp-core".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["ml".into(), "embedding".into(), "vector".into()],
            keywords: vec!["embed".into(), "vector".into(), "similarity".into(), "semantic".into()],
            use_cases: vec![
                "Generate embeddings for semantic search".into(),
                "Create vector representations of text".into(),
                "Embed documents for similarity comparison".into(),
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
    registry: Arc<ProviderRegistry>,
) {
    let Some(start) = assign.start else {
        error!("tool-embedding: missing start in assign");
        return;
    };

    let invocation_id = assign.invocation_id.clone();
    let session_id = start.session_id.clone();

    // Send started
    if tx_out
        .send(WorkerClientMsg {
            msg: Some(worker_client_msg::Msg::Started(Started {
                invocation_id: invocation_id.clone(),
                session_id: session_id.clone(),
            })),
        })
        .await
        .is_err()
    {
        return;
    }

    // Parse parameters
    let texts = match get_array_param(&start.parameters, "texts") {
        Some(t) if !t.is_empty() => t,
        _ => {
            send_error(tx_out, "Missing or empty 'texts' parameter").await;
            return;
        }
    };

    let model_preference = get_string_param(&start.parameters, "model");
    let normalize = get_bool_param(&start.parameters, "normalize", true);
    let quality_pref = get_string_param(&start.parameters, "quality_preference");

    info!(
        "tool-embedding: processing {} texts, model={:?}, normalize={}",
        texts.len(),
        model_preference,
        normalize
    );

    // Select provider
    let provider = if let Some(model_id) = &model_preference {
        registry.get_by_model(model_id)
    } else {
        // Auto-select based on quality preference
        let criteria = match quality_pref.as_deref() {
            Some("high") => SelectionCriteria {
                quality_weight: 1.0,
                cost_weight: 0.0,
                latency_weight: 0.0,
                ..Default::default()
            },
            Some("fastest") => SelectionCriteria {
                quality_weight: 0.0,
                cost_weight: 0.0,
                latency_weight: 1.0,
                ..Default::default()
            },
            Some("cheapest") => SelectionCriteria {
                quality_weight: 0.0,
                cost_weight: 1.0,
                latency_weight: 0.0,
                ..Default::default()
            },
            _ => SelectionCriteria::default(),
        };

        registry.select_best(&criteria)
    };

    let Some(provider) = provider else {
        send_error(tx_out, "No suitable embedding provider available").await;
        return;
    };

    // Generate embeddings
    let request = EmbeddingRequest {
        texts,
        model_preference: model_preference.clone(),
        normalize,
        truncate: true,
    };

    match provider.embed(request).await {
        Ok(result) => {
            info!(
                "tool-embedding: generated {} embeddings using {} in {}ms (${:.6})",
                result.embeddings.len(),
                result.model_used,
                result.latency_ms,
                result.cost_usd
            );

            // Convert embeddings to Value format
            let embedding_arrays: Vec<Value> = result
                .embeddings
                .into_iter()
                .map(|emb| {
                    let floats: Vec<Value> = emb
                        .into_iter()
                        .map(|f| make_number_value(f as f64))
                        .collect();
                    make_array_value(floats)
                })
                .collect();

            let mut output = HashMap::new();
            output.insert("embeddings".into(), make_array_value(embedding_arrays));
            output.insert("model_used".into(), make_string_value(result.model_used));
            output.insert(
                "dimensions".into(),
                make_number_value(result.dimensions as f64),
            );
            output.insert(
                "tokens_used".into(),
                make_number_value(result.tokens_used as f64),
            );
            output.insert("cost_usd".into(), make_number_value(result.cost_usd));
            output.insert(
                "latency_ms".into(),
                make_number_value(result.latency_ms as f64),
            );

            let _ = tx_out
                .send(WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Output(Output { data: output })),
                })
                .await;
        }
        Err(e) => {
            error!("tool-embedding: embedding failed: {}", e);
            send_error(tx_out, &format!("Embedding failed: {}", e)).await;
        }
    }
}

async fn send_error(tx: &mpsc::Sender<WorkerClientMsg>, message: &str) {
    let mut data = HashMap::new();
    data.insert("status".into(), make_string_value("error"));
    data.insert("error".into(), make_string_value(message));

    let _ = tx
        .send(WorkerClientMsg {
            msg: Some(worker_client_msg::Msg::Output(Output { data })),
        })
        .await;
}
