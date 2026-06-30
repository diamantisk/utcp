mod inference;
mod model_loader;

use inference::{InferenceEngine, InferenceRequest, InferenceResult};
use model_loader::LoadedModel;
use serde_json::{json, Value};
use std::env;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use utcp_core::utcp::v1::{
    tool_runtime_v1_client::ToolRuntimeV1Client, worker_hello, worker_message, worker_response,
    InvocationStatus, ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerHello,
    WorkerMessage, WorkerResponse,
};

const DEFAULT_GATEWAY_ADDR: &str = "http://127.0.0.1:50051";
const DEFAULT_CONFIG_PATH: &str = "./model.yaml";
const HEARTBEAT_INTERVAL_SECS: u64 = 30;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into()),
        )
        .init();

    info!("🚀 Starting UTCP Local Inference Worker (Single Model Instance)");

    // Read configuration
    let gateway_addr = env::var("UTCP_ADDR").unwrap_or_else(|_| DEFAULT_GATEWAY_ADDR.to_string());
    let config_path = env::var("MODEL_CONFIG").unwrap_or_else(|_| DEFAULT_CONFIG_PATH.to_string());
    let instance_id =
        env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| format!("inference-{}", Uuid::new_v4()));

    info!("Configuration:");
    info!("  Gateway: {}", gateway_addr);
    info!("  Model config: {}", config_path);
    info!("  Instance ID: {}", instance_id);

    // Load model (single model per instance)
    info!("Loading model from {}...", config_path);
    let model = match LoadedModel::load_from_config(&config_path) {
        Ok(m) => {
            info!("✓ Model loaded: {}", m.tool_name());
            Arc::new(m)
        }
        Err(e) => {
            error!("Failed to load model: {}", e);
            return Err(e.into());
        }
    };

    // Connect to gateway with retry
    let mut retry_count = 0;
    let max_retries = 5;
    let channel = loop {
        match Channel::from_shared(gateway_addr.clone())
            .unwrap()
            .connect()
            .await
        {
            Ok(ch) => break ch,
            Err(e) => {
                retry_count += 1;
                if retry_count >= max_retries {
                    error!(
                        "Failed to connect to gateway after {} retries: {}",
                        max_retries, e
                    );
                    return Err(e.into());
                }
                warn!(
                    "Failed to connect to gateway (attempt {}/{}): {}",
                    retry_count, max_retries, e
                );
                tokio::time::sleep(tokio::time::Duration::from_secs(2u64.pow(retry_count))).await;
            }
        }
    };

    info!("✓ Connected to gateway at {}", gateway_addr);

    // Create gRPC client
    let mut client = ToolRuntimeV1Client::new(channel);

    // Setup bidirectional stream
    let (tx_to_gateway, rx_from_worker) = mpsc::channel(100);
    let stream = ReceiverStream::new(rx_from_worker);

    // Register tool
    let tool_info = build_tool_info(&model, &instance_id);
    info!("Registering tool: {}", model.tool_name());

    let hello = WorkerMessage {
        message: Some(worker_message::Message::Hello(WorkerHello {
            hello: Some(worker_hello::Hello::ToolInfo(tool_info)),
        })),
    };

    tx_to_gateway.send(hello).await?;
    info!("✓ Tool registered: {}", model.tool_name());

    // Spawn stream handler
    tokio::spawn(handle_gateway_stream(
        client.work(stream).await?.into_inner(),
        tx_to_gateway.clone(),
        model.clone(),
    ));

    // Heartbeat task
    let tx_heartbeat = tx_to_gateway.clone();
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(tokio::time::Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
        loop {
            interval.tick().await;
            let heartbeat = WorkerMessage {
                message: Some(worker_message::Message::Heartbeat(
                    utcp_core::utcp::v1::WorkerHeartbeat {
                        timestamp: chrono::Utc::now().timestamp_millis(),
                    },
                )),
            };
            if tx_heartbeat.send(heartbeat).await.is_err() {
                break;
            }
        }
    });

    info!("✓ Worker ready and listening for invocations");

    // Wait for shutdown signal
    shutdown_signal().await;
    info!("Shutdown signal received, exiting...");

    Ok(())
}

async fn handle_gateway_stream(
    mut stream: tonic::Streaming<WorkerResponse>,
    tx: mpsc::Sender<WorkerMessage>,
    model: Arc<LoadedModel>,
) {
    while let Some(result) = stream.message().await.transpose() {
        match result {
            Ok(response) => {
                if let Some(worker_response::Response::Assign(assignment)) = response.response {
                    debug!("Received assignment: {}", assignment.invocation_id);

                    // Spawn task to handle inference
                    let tx_clone = tx.clone();
                    let model_clone = model.clone();
                    tokio::spawn(async move {
                        if let Err(e) = handle_assignment(assignment, tx_clone, model_clone).await {
                            error!("Failed to handle assignment: {}", e);
                        }
                    });
                }
            }
            Err(e) => {
                error!("Stream error: {}", e);
                break;
            }
        }
    }
}

async fn handle_assignment(
    assignment: utcp_core::utcp::v1::WorkerAssign,
    tx: mpsc::Sender<WorkerMessage>,
    model: Arc<LoadedModel>,
) -> Result<(), Box<dyn std::error::Error>> {
    let invocation_id = assignment.invocation_id.clone();

    // Send Started
    tx.send(WorkerMessage {
        message: Some(worker_message::Message::Response(WorkerResponse {
            response: Some(worker_response::Response::Started(
                utcp_core::utcp::v1::WorkerStarted {
                    invocation_id: invocation_id.clone(),
                    status: InvocationStatus::Running as i32,
                },
            )),
        })),
    })
    .await?;

    // Parse parameters
    let params = assignment.parameters;
    let text = params
        .get("text")
        .and_then(|v| v.string_value.as_ref())
        .ok_or("Missing 'text' parameter")?;

    let request = InferenceRequest {
        text: text.clone(),
        max_length: params
            .get("max_length")
            .and_then(|v| v.number_value.as_ref())
            .map(|n| *n as usize),
        truncation: params.get("truncation").and_then(|v| v.bool_value),
        return_tokens: params.get("return_tokens").and_then(|v| v.bool_value),
    };

    // Run inference
    let result = InferenceEngine::infer(&model, &request);

    match result {
        Ok(inference_result) => {
            // Convert to JSON
            let output_json = serde_json::to_value(&inference_result)?;

            // Send Output
            tx.send(WorkerMessage {
                message: Some(worker_message::Message::Response(WorkerResponse {
                    response: Some(worker_response::Response::Output(
                        utcp_core::utcp::v1::WorkerOutput {
                            invocation_id: invocation_id.clone(),
                            results: output_json_to_params(output_json),
                        },
                    )),
                })),
            })
            .await?;
        }
        Err(e) => {
            error!("Inference error: {}", e);
            // Send Failure
            tx.send(WorkerMessage {
                message: Some(worker_message::Message::Response(WorkerResponse {
                    response: Some(worker_response::Response::Failure(
                        utcp_core::utcp::v1::WorkerFailure {
                            invocation_id: invocation_id.clone(),
                            error_message: e.to_string(),
                            error_type: "INFERENCE_ERROR".to_string(),
                        },
                    )),
                })),
            })
            .await?;
        }
    }

    Ok(())
}

fn build_tool_info(model: &LoadedModel, instance_id: &str) -> ToolInfo {
    let config = &model.config;

    ToolInfo {
        name: config.tool_name.clone(),
        instance_id: instance_id.to_string(),
        tags: config.utcp.tags.clone(),
        interface: Some(ToolInterface {
            description: config.description.clone(),
            input_params: vec![
                json!({
                    "name": "text",
                    "type": "string",
                    "description": "Input text for inference",
                    "required": true
                }),
                json!({
                    "name": "max_length",
                    "type": "integer",
                    "description": "Maximum sequence length",
                    "required": false,
                    "default": config.performance.max_tokens
                }),
                json!({
                    "name": "truncation",
                    "type": "boolean",
                    "description": "Whether to truncate long sequences",
                    "required": false,
                    "default": true
                }),
                json!({
                    "name": "return_tokens",
                    "type": "boolean",
                    "description": "Return token-level predictions (for NER)",
                    "required": false,
                    "default": false
                }),
            ],
            output_params: build_output_params(&config.model_type),
            examples: config.examples.clone(),
        }),
        capabilities: Some(ToolCapabilities {
            max_concurrency: config.performance.max_concurrency as i32,
            estimated_cost_per_call: config.utcp.cost_per_call,
            avg_latency_ms: config.utcp.avg_latency_ms as i32,
            queue_capacity: config.utcp.queue_capacity as i32,
            drop_strategy: 0,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: config.utcp.categories.clone(),
            keywords: config.utcp.tags.clone(),
            use_cases: config.utcp.use_cases.clone(),
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
    }
}

fn build_output_params(model_type: &model_loader::ModelType) -> Vec<Value> {
    use model_loader::ModelType;

    match model_type {
        ModelType::Classification | ModelType::Sentiment | ModelType::Intent => vec![
            json!({
                "name": "label",
                "type": "string",
                "description": "Predicted class label"
            }),
            json!({
                "name": "confidence",
                "type": "number",
                "description": "Confidence score (0-1)"
            }),
            json!({
                "name": "latency_ms",
                "type": "integer",
                "description": "Inference latency in milliseconds"
            }),
        ],
        ModelType::Emotion => vec![
            json!({
                "name": "primary_emotion",
                "type": "string",
                "description": "Primary detected emotion"
            }),
            json!({
                "name": "confidence",
                "type": "number",
                "description": "Confidence score for primary emotion"
            }),
            json!({
                "name": "all_emotions",
                "type": "object",
                "description": "All emotion scores"
            }),
            json!({
                "name": "latency_ms",
                "type": "integer",
                "description": "Inference latency in milliseconds"
            }),
        ],
        ModelType::Toxicity => vec![
            json!({
                "name": "is_safe",
                "type": "boolean",
                "description": "Whether content is safe"
            }),
            json!({
                "name": "toxicity",
                "type": "number",
                "description": "Toxicity score (0-1)"
            }),
            json!({
                "name": "blocked_reasons",
                "type": "array",
                "description": "Reasons for blocking if unsafe"
            }),
            json!({
                "name": "latency_ms",
                "type": "integer",
                "description": "Inference latency in milliseconds"
            }),
        ],
        ModelType::TokenClassification | ModelType::Ner => vec![
            json!({
                "name": "entities",
                "type": "array",
                "description": "Extracted entities with labels and positions"
            }),
            json!({
                "name": "latency_ms",
                "type": "integer",
                "description": "Inference latency in milliseconds"
            }),
        ],
        ModelType::Custom => vec![
            json!({
                "name": "result",
                "type": "object",
                "description": "Custom model output"
            }),
            json!({
                "name": "latency_ms",
                "type": "integer",
                "description": "Inference latency in milliseconds"
            }),
        ],
    }
}

fn output_json_to_params(
    value: Value,
) -> std::collections::HashMap<String, utcp_core::utcp::v1::Value> {
    let mut params = std::collections::HashMap::new();

    if let Value::Object(map) = value {
        for (key, val) in map {
            let utcp_val = match val {
                Value::String(s) => utcp_core::utcp::v1::Value {
                    string_value: Some(s),
                    ..Default::default()
                },
                Value::Number(n) => utcp_core::utcp::v1::Value {
                    number_value: Some(n.as_f64().unwrap_or(0.0)),
                    ..Default::default()
                },
                Value::Bool(b) => utcp_core::utcp::v1::Value {
                    bool_value: Some(b),
                    ..Default::default()
                },
                _ => utcp_core::utcp::v1::Value {
                    string_value: Some(val.to_string()),
                    ..Default::default()
                },
            };
            params.insert(key, utcp_val);
        }
    }

    params
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
