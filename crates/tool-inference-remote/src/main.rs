use anyhow::{Context, Result};
use futures::stream::StreamExt;
use std::env;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tool_inference_remote::{create_provider, EndpointConfig, InferenceProvider, InferenceRequest};
use tracing::{debug, error, info, warn};
use utcp_core::cost_tracker::{ApiType, CostTracker};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::*;
use uuid::Uuid;

const DEFAULT_GATEWAY_URL: &str = "http://127.0.0.1:50051";
const HEARTBEAT_INTERVAL_SECS: u64 = 30;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    info!("🚀 UTCP Remote Inference Worker starting...");

    // Load configuration
    let config_path = env::var("ENDPOINT_CONFIG").context(
        "ENDPOINT_CONFIG environment variable not set. Set it to path of YAML config file.",
    )?;

    let config_str = std::fs::read_to_string(&config_path)
        .context(format!("Failed to read config file: {}", config_path))?;

    let config: EndpointConfig =
        serde_yaml::from_str(&config_str).context("Failed to parse YAML config")?;

    info!("📋 Loaded config for tool: {}", config.tool_name);
    info!("   Provider: {:?}", config.provider);
    info!("   Model: {}", config.model);

    // Create provider
    let provider = create_provider(config.clone())?;

    info!("🔌 Provider created, running health check...");

    // Health check
    match provider.health_check().await {
        Ok(_) => info!("✓ Health check passed"),
        Err(e) => {
            error!("✗ Health check failed: {}", e);
            return Err(e.into());
        }
    }

    // Connect to gateway
    let gateway_url = env::var("UTCP_ADDR").unwrap_or_else(|_| DEFAULT_GATEWAY_URL.to_string());
    let instance_id = env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| Uuid::new_v4().to_string());

    info!("🔗 Connecting to UTCP gateway at {}", gateway_url);
    info!("   Instance ID: {}", instance_id);

    // Build ToolInfo
    let tool_info = build_tool_info(&config, &instance_id);

    // Create cost tracker (shared across all invocations)
    let cost_tracker = Arc::new(CostTracker::new());
    info!("💰 Cost tracking initialized");

    // Run worker loop with reconnection
    loop {
        match run_worker(
            &gateway_url,
            &instance_id,
            &tool_info,
            provider.clone(),
            cost_tracker.clone(),
        )
        .await
        {
            Ok(_) => {
                warn!("Worker loop exited normally, reconnecting in 5s...");
            }
            Err(e) => {
                error!("Worker loop error: {}, reconnecting in 5s...", e);
            }
        }
        sleep(Duration::from_secs(5)).await;
    }
}

/// Build ToolInfo from endpoint config
fn build_tool_info(config: &EndpointConfig, instance_id: &str) -> ToolInfo {
    let mut tags = config.utcp.tags.clone();
    tags.push("remote".to_string());
    tags.push(format!("provider:{:?}", config.provider).to_lowercase());

    let mut categories = config.utcp.categories.clone();
    categories.push(format!("inference.remote.{:?}", config.provider).to_lowercase());

    // Build input/output parameters based on task type
    let (input_params, output_params) = match config.task_type.as_str() {
        "text-generation" => (
            vec![
                tool_parameter("inputs", "string", "Input prompt or text", true, None),
                tool_parameter(
                    "max_new_tokens",
                    "integer",
                    "Maximum tokens to generate",
                    false,
                    Some(serde_json::json!(128)),
                ),
                tool_parameter(
                    "temperature",
                    "number",
                    "Sampling temperature (0.0-2.0)",
                    false,
                    Some(serde_json::json!(0.7)),
                ),
                tool_parameter(
                    "stream",
                    "boolean",
                    "Stream results",
                    false,
                    Some(serde_json::json!(false)),
                ),
            ],
            vec![tool_parameter(
                "generated_text",
                "string",
                "Generated text output",
                false,
                None,
            )],
        ),
        "text-classification" => (
            vec![tool_parameter(
                "inputs",
                "string",
                "Input text to classify",
                true,
                None,
            )],
            vec![
                tool_parameter("label", "string", "Classification label", false, None),
                tool_parameter("score", "number", "Confidence score", false, None),
            ],
        ),
        "image-classification" => (
            vec![tool_parameter(
                "inputs",
                "string",
                "Image URL or base64 data",
                true,
                None,
            )],
            vec![
                tool_parameter("label", "string", "Classification label", false, None),
                tool_parameter("score", "number", "Confidence score", false, None),
            ],
        ),
        _ => (
            vec![tool_parameter(
                "inputs",
                "object",
                "Input data (provider-specific)",
                true,
                None,
            )],
            vec![tool_parameter(
                "output",
                "object",
                "Output data (provider-specific)",
                false,
                None,
            )],
        ),
    };

    ToolInfo {
        name: config.tool_name.clone(),
        tags,
        interface: Some(ToolInterface {
            description: config.description.clone(),
            input_params,
            output_params,
            examples: vec![],
        }),
        capabilities: Some(ToolCapabilities {
            streaming: true, // Most providers support streaming
            max_concurrency: config.utcp.max_concurrency.unwrap_or(5),
            queue_capacity: config.utcp.queue_capacity.unwrap_or(100),
            priority_levels: vec!["low".into(), "normal".into(), "high".into()],
            timeout_ms: Some(config.timeout_ms),
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories,
            keywords: vec![
                "inference".into(),
                "ml".into(),
                config.task_type.clone(),
                format!("{:?}", config.provider).to_lowercase(),
            ],
            use_cases: config.utcp.use_cases.clone(),
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        instance_id: instance_id.to_string(),
        endpoint: "worker".to_string(),
    }
}

fn tool_parameter(
    name: &str,
    type_name: &str,
    description: &str,
    required: bool,
    default: Option<serde_json::Value>,
) -> ToolParameter {
    ToolParameter {
        name: name.to_string(),
        type_name: type_name.to_string(),
        description: description.to_string(),
        required,
        default: default.map(|v| v.to_string()),
        ..Default::default()
    }
}

/// Main worker loop
async fn run_worker(
    gateway_url: &str,
    instance_id: &str,
    tool_info: &ToolInfo,
    provider: Arc<dyn InferenceProvider>,
    cost_tracker: Arc<CostTracker>,
) -> Result<()> {
    let mut client = ToolRuntimeV1Client::connect(gateway_url.to_string())
        .await
        .context("Failed to connect to gateway")?;

    info!("✓ Connected to gateway");

    let (tx, mut rx) = mpsc::channel::<WorkerMessage>(32);

    // Create bidirectional stream
    let outbound = async_stream::stream! {
        // Send hello
        yield WorkerMessage {
            message: Some(worker_message::Message::Hello(WorkerHello {
                tool_info: Some(tool_info.clone()),
            })),
        };

        // Forward messages from channel
        while let Some(msg) = rx.recv().await {
            yield msg;
        }
    };

    let mut response_stream = client.work(outbound).await?.into_inner();

    info!("✓ Bidirectional stream established");

    // Spawn heartbeat task
    let tx_heartbeat = tx.clone();
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(HEARTBEAT_INTERVAL_SECS)).await;
            if tx_heartbeat
                .send(WorkerMessage {
                    message: Some(worker_message::Message::Heartbeat(WorkerHeartbeat {
                        timestamp: chrono::Utc::now().timestamp(),
                    })),
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // Process inbound messages
    while let Some(msg) = response_stream.next().await {
        let gateway_msg = msg?;

        match gateway_msg.message {
            Some(gateway_message::Message::Assign(assign)) => {
                info!("📥 Received assignment: {}", assign.job_id);
                handle_assignment(assign, tx.clone(), provider.clone(), cost_tracker.clone()).await;
            }
            Some(gateway_message::Message::Cancel(cancel)) => {
                warn!("⚠️  Received cancellation: {}", cancel.job_id);
                // TODO: Implement cancellation for in-flight requests
            }
            Some(gateway_message::Message::Upload(_upload)) => {
                debug!("Received upload (not implemented)");
            }
            None => {
                warn!("Received empty gateway message");
            }
        }
    }

    info!("Stream ended");
    Ok(())
}

/// Handle assignment
async fn handle_assignment(
    assign: WorkerAssign,
    tx: mpsc::Sender<WorkerMessage>,
    provider: Arc<dyn InferenceProvider>,
    cost_tracker: Arc<CostTracker>,
) {
    let job_id = assign.job_id.clone();
    let tenant_id = extract_tenant_id(&assign.parameters);

    tokio::spawn(async move {
        // Send Started
        let _ = tx
            .send(WorkerMessage {
                message: Some(worker_message::Message::Started(WorkerStarted {
                    job_id: job_id.clone(),
                })),
            })
            .await;

        // Parse input parameters
        let inputs = match assign.parameters.get("inputs") {
            Some(inputs_str) => match serde_json::from_str::<serde_json::Value>(inputs_str) {
                Ok(v) => v,
                Err(e) => {
                    error!("Failed to parse inputs: {}", e);
                    let _ = tx
                        .send(WorkerMessage {
                            message: Some(worker_message::Message::Failure(WorkerFailure {
                                job_id: job_id.clone(),
                                error_type: error_type::ErrorType::ValidationFailed as i32,
                                error_message: format!("Invalid inputs: {}", e),
                                retryable: false,
                            })),
                        })
                        .await;
                    return;
                }
            },
            None => {
                error!("Missing 'inputs' parameter");
                let _ = tx
                    .send(WorkerMessage {
                        message: Some(worker_message::Message::Failure(WorkerFailure {
                            job_id: job_id.clone(),
                            error_type: error_type::ErrorType::ValidationFailed as i32,
                            error_message: "Missing required parameter: inputs".into(),
                            retryable: false,
                        })),
                    })
                    .await;
                return;
            }
        };

        // Parse other parameters
        let stream = assign
            .parameters
            .get("stream")
            .and_then(|s| s.parse::<bool>().ok())
            .unwrap_or(false);

        // Build inference request
        let mut parameters = std::collections::HashMap::new();
        for (k, v) in assign.parameters.iter() {
            if k != "inputs" && k != "stream" {
                if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(v) {
                    parameters.insert(k.clone(), json_val);
                }
            }
        }

        let request = InferenceRequest {
            inputs,
            parameters: if parameters.is_empty() {
                None
            } else {
                Some(parameters)
            },
            stream,
        };

        // Execute inference
        if stream {
            // Streaming
            // TODO: Add cost tracking for streaming responses
            // StreamChunk doesn't include metadata, so we'd need to either:
            // 1. Call estimate_cost() before streaming starts
            // 2. Add metadata to final chunk
            // 3. Implement provider-specific cost tracking
            match provider.infer_stream(request).await {
                Ok(mut stream) => {
                    while let Some(chunk_result) = stream.next().await {
                        match chunk_result {
                            Ok(chunk) => {
                                let data_str =
                                    serde_json::to_string(&chunk.data).unwrap_or_default();
                                let _ = tx
                                    .send(WorkerMessage {
                                        message: Some(worker_message::Message::Partial(
                                            WorkerPartial {
                                                job_id: job_id.clone(),
                                                data: data_str,
                                            },
                                        )),
                                    })
                                    .await;

                                if chunk.done {
                                    let _ = tx
                                        .send(WorkerMessage {
                                            message: Some(worker_message::Message::Output(
                                                WorkerOutput {
                                                    job_id: job_id.clone(),
                                                    data: serde_json::to_string(&chunk.data)
                                                        .unwrap_or_default(),
                                                },
                                            )),
                                        })
                                        .await;
                                    return;
                                }
                            }
                            Err(e) => {
                                error!("Stream error: {}", e);
                                let _ = tx
                                    .send(WorkerMessage {
                                        message: Some(worker_message::Message::Failure(
                                            WorkerFailure {
                                                job_id: job_id.clone(),
                                                error_type: error_type::ErrorType::RuntimeError
                                                    as i32,
                                                error_message: format!("Stream error: {}", e),
                                                retryable: false,
                                            },
                                        )),
                                    })
                                    .await;
                                return;
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("Inference stream failed: {}", e);
                    let _ = tx
                        .send(WorkerMessage {
                            message: Some(worker_message::Message::Failure(WorkerFailure {
                                job_id: job_id.clone(),
                                error_type: error_type::ErrorType::RuntimeError as i32,
                                error_message: format!("Inference failed: {}", e),
                                retryable: is_retryable(&e),
                            })),
                        })
                        .await;
                }
            }
        } else {
            // Non-streaming
            match provider.infer(request).await {
                Ok(response) => {
                    // Record cost if available
                    if let Some(cost_usd) = response.metadata.cost {
                        cost_tracker.record_cost(&tenant_id, ApiType::Other, cost_usd);
                        debug!(
                            tenant = %tenant_id,
                            cost_usd = %cost_usd,
                            model = %response.metadata.model,
                            "Cost recorded for inference"
                        );
                    }

                    let output_str = serde_json::to_string(&response.output).unwrap_or_default();
                    let _ = tx
                        .send(WorkerMessage {
                            message: Some(worker_message::Message::Output(WorkerOutput {
                                job_id: job_id.clone(),
                                data: output_str,
                            })),
                        })
                        .await;
                }
                Err(e) => {
                    error!("Inference failed: {}", e);
                    let _ = tx
                        .send(WorkerMessage {
                            message: Some(worker_message::Message::Failure(WorkerFailure {
                                job_id: job_id.clone(),
                                error_type: error_type::ErrorType::RuntimeError as i32,
                                error_message: format!("Inference failed: {}", e),
                                retryable: is_retryable(&e),
                            })),
                        })
                        .await;
                }
            }
        }
    });
}

/// Extract tenant ID from assignment parameters
/// Priority: tenant_id > scope > agent_id > "default"
fn extract_tenant_id(params: &std::collections::HashMap<String, String>) -> String {
    params
        .get("tenant_id")
        .or_else(|| params.get("scope"))
        .or_else(|| params.get("agent_id"))
        .map(|s| s.to_string())
        .unwrap_or_else(|| "default".to_string())
}

/// Determine if error is retryable
fn is_retryable(error: &tool_inference_remote::types::InferenceError) -> bool {
    use tool_inference_remote::types::InferenceError;
    matches!(
        error,
        InferenceError::Timeout(_)
            | InferenceError::RequestFailed(_)
            | InferenceError::RateLimitExceeded(_)
            | InferenceError::CircuitBreakerOpen
    )
}
