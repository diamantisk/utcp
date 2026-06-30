// Orchestrator Tool Worker - Exposes flow operations as UTCP tools
//
// This worker registers orchestrator operations with the UTCP gateway,
// making flow execution and resumption available to any tool across the platform.
//
// Registered tools:
// - orchestrator.execute_flow.v1: Start a new flow
// - orchestrator.resume_flow.v1: Resume a suspended flow

use flow_orchestrator::resumable::{
    InMemoryResumableBackend, PostgresResumableBackend, RedisResumableBackend, StateStore,
};
use flow_orchestrator::{FlowExecutor, FlowRegistry, PromptRepository, ResumableBackend};
use std::collections::{BTreeMap, HashMap};
use std::env;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;
use utcp_core::utcp::v1::parameter;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::*;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    info!("🚀 Starting Orchestrator Tool Worker");

    // Configuration
    let gateway_url =
        env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = env::var("UTCP_INSTANCE_ID")
        .unwrap_or_else(|_| format!("orchestrator-tool-{}", Uuid::new_v4()));

    let flows_dir = PathBuf::from(env::var("FLOWS_DIR").unwrap_or_else(|_| "./flows".to_string()));
    let prompt_repo_dir =
        PathBuf::from(env::var("PROMPTS_DIR").unwrap_or_else(|_| "./prompt_repo".to_string()));

    info!("Configuration:");
    info!("  Gateway URL: {}", gateway_url);
    info!("  Instance ID: {}", instance_id);
    info!("  Flows directory: {:?}", flows_dir);
    info!("  Prompt repository: {:?}", prompt_repo_dir);

    // Initialize components
    let registry = Arc::new(FlowRegistry::new(&flows_dir)?);
    info!("Loaded {} flows", registry.list_flows().len());

    let prompt_repo = Arc::new(PromptRepository::new(&prompt_repo_dir)?);
    info!("Loaded {} prompts", prompt_repo.list_prompts().len());

    // Initialize resumable backend
    let backend_type = env::var("RESUMABLE_BACKEND").unwrap_or_else(|_| "memory".to_string());

    let resumable_backend: Arc<dyn ResumableBackend> = match backend_type.as_str() {
        "redis" => {
            let redis_url =
                env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
            info!("Using Redis resumable backend: {}", redis_url);

            match RedisResumableBackend::new(&redis_url).await {
                Ok(backend) => Arc::new(backend),
                Err(e) => {
                    error!("Failed to connect to Redis: {}", e);
                    error!("Falling back to in-memory backend");
                    Arc::new(InMemoryResumableBackend::new())
                }
            }
        }
        "postgres" => {
            let postgres_url = env::var("POSTGRES_URL")
                .unwrap_or_else(|_| "postgres://utcp:utcp@localhost:5432/utcp".to_string());
            info!("Using PostgreSQL resumable backend: {}", postgres_url);

            match PostgresResumableBackend::new(&postgres_url).await {
                Ok(backend) => Arc::new(backend),
                Err(e) => {
                    error!("Failed to connect to PostgreSQL: {}", e);
                    error!("Falling back to in-memory backend");
                    Arc::new(InMemoryResumableBackend::new())
                }
            }
        }
        "statestore" => {
            let redis_url =
                env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
            let postgres_url = env::var("POSTGRES_URL")
                .unwrap_or_else(|_| "postgres://utcp:utcp@localhost:5432/utcp".to_string());
            info!("Using StateStore (Redis + PostgreSQL) backend");

            match StateStore::new(&redis_url, &postgres_url).await {
                Ok(store) => {
                    let store_arc = Arc::new(store);
                    Arc::clone(&store_arc).start_migration_task();
                    store_arc
                }
                Err(e) => {
                    error!("Failed to initialize StateStore: {}", e);
                    error!("Falling back to in-memory backend");
                    Arc::new(InMemoryResumableBackend::new())
                }
            }
        }
        _ => {
            info!("Using in-memory resumable backend");
            Arc::new(InMemoryResumableBackend::new())
        }
    };

    let executor = Arc::new(FlowExecutor::new(
        registry.clone(),
        prompt_repo.clone(),
        resumable_backend.clone(),
        gateway_url.clone(),
    ));

    // Register execute_flow and resume_flow tools
    info!("Registering tools with gateway...");

    tokio::select! {
        res = register_tool(&gateway_url, &instance_id, "execute_flow", executor.clone()) => {
            if let Err(e) = res {
                error!("execute_flow worker failed: {}", e);
            }
        }
        res = register_tool(&gateway_url, &instance_id, "resume_flow", executor.clone()) => {
            if let Err(e) = res {
                error!("resume_flow worker failed: {}", e);
            }
        }
    }

    Ok(())
}

async fn register_tool(
    gateway_url: &str,
    instance_id: &str,
    tool_name: &str,
    executor: Arc<FlowExecutor>,
) -> Result<(), Box<dyn std::error::Error>> {
    let full_tool_name = format!("orchestrator.{}.v1", tool_name);
    info!("Registering tool: {}", full_tool_name);

    loop {
        match ToolRuntimeV1Client::connect(gateway_url.to_string()).await {
            Ok(mut client) => {
                let (tx, rx) = mpsc::channel(100);

                let tool_info = if tool_name == "execute_flow" {
                    create_execute_flow_tool_info(&full_tool_name, instance_id)
                } else {
                    create_resume_flow_tool_info(&full_tool_name, instance_id)
                };

                // Send hello
                let hello = WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
                        tool: Some(tool_info),
                        instance_id: instance_id.to_string(),
                        max_concurrency: 10,
                        lease_seconds: 300,
                        endpoint_hint: "worker".to_string(),
                    })),
                };

                if let Err(e) = tx.send(hello).await {
                    error!("Failed to send hello: {}", e);
                    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                    continue;
                }

                // Start work stream
                let outbound = ReceiverStream::new(rx);
                match client.work(outbound).await {
                    Ok(response) => {
                        info!("Connected to gateway for tool: {}", full_tool_name);
                        let mut inbound = response.into_inner();

                        // Process assignments
                        while let Some(msg) = inbound.message().await? {
                            if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
                                let executor_clone = executor.clone();
                                let tx_clone = tx.clone();
                                let tool_name_clone = tool_name.to_string();

                                tokio::spawn(async move {
                                    handle_assignment(
                                        assign,
                                        executor_clone,
                                        tx_clone,
                                        &tool_name_clone,
                                    )
                                    .await;
                                });
                            }
                        }

                        warn!("Connection closed for tool: {}", full_tool_name);
                    }
                    Err(e) => {
                        error!("Work stream failed: {}", e);
                    }
                }
            }
            Err(e) => {
                error!("Failed to connect to gateway: {}", e);
            }
        }

        // Reconnect with backoff
        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
        info!("Reconnecting tool: {}...", full_tool_name);
    }
}

async fn handle_assignment(
    assign: WorkerAssign,
    executor: Arc<FlowExecutor>,
    tx: mpsc::Sender<WorkerClientMsg>,
    tool_name: &str,
) {
    let invocation_id = assign.invocation_id.clone();
    let start = assign.start.unwrap_or_default();
    let session_id = start.session_id.clone();

    debug!(
        "Handling assignment for tool: {}, session: {}",
        tool_name, session_id
    );

    // Send Started
    let _ = tx
        .send(WorkerClientMsg {
            msg: Some(worker_client_msg::Msg::Started(Started {
                invocation_id: invocation_id.clone(),
                session_id: session_id.clone(),
            })),
        })
        .await;

    // Handle based on tool type
    if tool_name == "execute_flow" {
        handle_execute_flow(start, executor, tx).await;
    } else {
        handle_resume_flow(start, executor, tx).await;
    }
}

async fn handle_execute_flow(
    start: StartInvocation,
    executor: Arc<FlowExecutor>,
    tx: mpsc::Sender<WorkerClientMsg>,
) {
    let session_id = start.session_id.clone();

    // Extract parameters
    let flow_name = get_string_param(&start.parameters, "flow_name");
    let inputs = get_map_param(&start.parameters, "inputs");
    let scope = get_string_param(&start.parameters, "scope");

    if flow_name.is_empty() {
        send_failure(&tx, &session_id, "Missing required parameter: flow_name").await;
        return;
    }

    debug!("Executing flow: {}", flow_name);

    // Execute flow
    let request = flow_orchestrator::executor::ExecutionRequest {
        flow_name: flow_name.clone(),
        session_id: Some(session_id.clone()),
        inputs,
        scope: if scope.is_empty() { None } else { Some(scope) },
        trace_id: Some(start.trace_id.clone()),
        stream_partials: true,
    };

    match executor.execute(request) {
        Ok(mut channels) => {
            // Forward partials, logs, and output
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        Some(partial) = channels.partial_rx.recv() => {
                            // Convert FlowPartial to UTCP Partial
                            let mut fields = BTreeMap::new();
                            for (k, v) in partial.data {
                                fields.insert(k, v);
                            }
                            fields.insert("stage".to_string(), prost_types::Value {
                                kind: Some(prost_types::value::Kind::StringValue(partial.stage)),
                            });

                            let _ = tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Partial(Partial {
                                    payload: Some(partial::Payload::Delta(prost_types::Struct { fields })),
                                    progress: 0.0,
                                })),
                            }).await;
                        }
                        Some(log) = channels.log_rx.recv() => {
                            // Convert metadata from HashMap<String, Value> to HashMap<String, String>
                            let mut fields: HashMap<String, String> = log.metadata
                                .into_iter()
                                .map(|(k, v)| {
                                    let v_str = match v.kind {
                                        Some(prost_types::value::Kind::StringValue(s)) => s,
                                        Some(prost_types::value::Kind::NumberValue(n)) => n.to_string(),
                                        Some(prost_types::value::Kind::BoolValue(b)) => b.to_string(),
                                        _ => format!("{:?}", v),
                                    };
                                    (k, v_str)
                                })
                                .collect();

                            // Preserve timestamp as a field
                            if let Some(ts) = log.timestamp {
                                fields.insert("timestamp".to_string(), format!("{}.{:09}", ts.seconds, ts.nanos));
                            }

                            let _ = tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Log(Log {
                                    level: log.level,
                                    message: log.message,
                                    fields,
                                })),
                            }).await;
                        }
                        Some(result) = channels.output_rx.recv() => {
                            match result {
                                Ok(output) => {
                                    let _ = tx.send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Output(Output {
                                            data: output.data,
                                        })),
                                    }).await;
                                }
                                Err(e) => {
                                    send_failure(&tx, &session_id, &format!("Flow execution failed: {}", e)).await;
                                }
                            }
                            break;
                        }
                    }
                }
            });
        }
        Err(e) => {
            send_failure(&tx, &session_id, &format!("Failed to start flow: {}", e)).await;
        }
    }
}

async fn handle_resume_flow(
    start: StartInvocation,
    executor: Arc<FlowExecutor>,
    tx: mpsc::Sender<WorkerClientMsg>,
) {
    let session_id = start.session_id.clone();

    // Extract parameters
    let resume_token = get_string_param(&start.parameters, "resume_token");
    let resume_data = get_map_param(&start.parameters, "resume_data");

    if resume_token.is_empty() {
        send_failure(&tx, &session_id, "Missing required parameter: resume_token").await;
        return;
    }

    debug!("Resuming flow with token: {}", resume_token);

    // Resume flow
    match executor.resume(resume_token.clone(), resume_data).await {
        Ok(mut channels) => {
            // Forward partials, logs, and output (same as execute_flow)
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        Some(partial) = channels.partial_rx.recv() => {
                            let mut fields = BTreeMap::new();
                            for (k, v) in partial.data {
                                fields.insert(k, v);
                            }
                            fields.insert("stage".to_string(), prost_types::Value {
                                kind: Some(prost_types::value::Kind::StringValue(partial.stage)),
                            });

                            let _ = tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Partial(Partial {
                                    payload: Some(partial::Payload::Delta(prost_types::Struct { fields })),
                                    progress: 0.0,
                                })),
                            }).await;
                        }
                        Some(log) = channels.log_rx.recv() => {
                            // Convert metadata from HashMap<String, Value> to HashMap<String, String>
                            let mut fields: HashMap<String, String> = log.metadata
                                .into_iter()
                                .map(|(k, v)| {
                                    let v_str = match v.kind {
                                        Some(prost_types::value::Kind::StringValue(s)) => s,
                                        Some(prost_types::value::Kind::NumberValue(n)) => n.to_string(),
                                        Some(prost_types::value::Kind::BoolValue(b)) => b.to_string(),
                                        _ => format!("{:?}", v),
                                    };
                                    (k, v_str)
                                })
                                .collect();

                            // Preserve timestamp as a field
                            if let Some(ts) = log.timestamp {
                                fields.insert("timestamp".to_string(), format!("{}.{:09}", ts.seconds, ts.nanos));
                            }

                            let _ = tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Log(Log {
                                    level: log.level,
                                    message: log.message,
                                    fields,
                                })),
                            }).await;
                        }
                        Some(result) = channels.output_rx.recv() => {
                            match result {
                                Ok(output) => {
                                    let _ = tx.send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Output(Output {
                                            data: output.data,
                                        })),
                                    }).await;
                                }
                                Err(e) => {
                                    send_failure(&tx, &session_id, &format!("Flow resume failed: {}", e)).await;
                                }
                            }
                            break;
                        }
                    }
                }
            });
        }
        Err(e) => {
            send_failure(&tx, &session_id, &format!("Failed to resume flow: {}", e)).await;
        }
    }
}

fn create_execute_flow_tool_info(tool_name: &str, _instance_id: &str) -> ToolInfo {
    ToolInfo {
        name: tool_name.to_string(),
        version: "1.0.0".to_string(),
        tags: vec![
            "orchestrator".to_string(),
            "flow".to_string(),
            "execute".to_string(),
        ],
        interface: Some(ToolInterface {
            description: "Execute a UTCP flow. Starts a new flow execution with the given inputs."
                .to_string(),
            input_params: vec![
                Parameter {
                    name: "flow_name".to_string(),
                    r#type: parameter::Type::String as i32,
                    description: "Name of the flow to execute (e.g., 'customer_support_intake.v1')"
                        .to_string(),
                    required: true,
                    ..Default::default()
                },
                Parameter {
                    name: "inputs".to_string(),
                    r#type: parameter::Type::Object as i32,
                    description: "Input parameters for the flow (key-value map)".to_string(),
                    required: false,
                    ..Default::default()
                },
                Parameter {
                    name: "scope".to_string(),
                    r#type: parameter::Type::String as i32,
                    description: "Tenant/scope for multi-tenant isolation".to_string(),
                    required: false,
                    ..Default::default()
                },
            ],
            output_params: vec![Parameter {
                name: "result".to_string(),
                r#type: parameter::Type::Object as i32,
                description: "Flow execution result".to_string(),
                required: true,
                ..Default::default()
            }],
            examples: vec![],
            error_guides: vec![],
        }),
        capabilities: Some(ToolCapabilities {
            max_concurrency: 10,
            queue_capacity: 100,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["orchestration".to_string(), "workflow".to_string()],
            keywords: vec![
                "flow".to_string(),
                "execute".to_string(),
                "workflow".to_string(),
            ],
            use_cases: vec!["Start a new workflow execution".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn create_resume_flow_tool_info(tool_name: &str, _instance_id: &str) -> ToolInfo {
    ToolInfo {
        name: tool_name.to_string(),
        version: "1.0.0".to_string(),
        tags: vec!["orchestrator".to_string(), "flow".to_string(), "resume".to_string()],
        interface: Some(ToolInterface {
            description: "Resume a suspended UTCP flow. Used for human-in-the-loop workflows and long-running tasks.".to_string(),
            input_params: vec![
                Parameter {
                    name: "resume_token".to_string(),
                    r#type: parameter::Type::String as i32,
                    description: "Resume token from suspended flow (e.g., 'resume_abc123')".to_string(),
                    required: true,
                    ..Default::default()
                },
                Parameter {
                    name: "resume_data".to_string(),
                    r#type: parameter::Type::Object as i32,
                    description: "Resume data (webhook payload, approval decision, etc.)".to_string(),
                    required: false,
                    ..Default::default()
                },
            ],
            output_params: vec![
                Parameter {
                    name: "result".to_string(),
                    r#type: parameter::Type::Object as i32,
                    description: "Flow execution result".to_string(),
                    required: true,
                    ..Default::default()
                },
            ],
            examples: vec![],
            error_guides: vec![],
        }),
        capabilities: Some(ToolCapabilities {
            max_concurrency: 10,
            queue_capacity: 100,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["orchestration".to_string(), "workflow".to_string()],
            keywords: vec!["flow".to_string(), "resume".to_string(), "webhook".to_string()],
            use_cases: vec!["Resume a suspended workflow after external event".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    }
}

// Helper functions
fn get_string_param(params: &HashMap<String, prost_types::Value>, key: &str) -> String {
    params
        .get(key)
        .and_then(|v| v.kind.as_ref())
        .and_then(|k| {
            if let prost_types::value::Kind::StringValue(s) = k {
                Some(s.clone())
            } else {
                None
            }
        })
        .unwrap_or_default()
}

fn get_map_param(
    params: &HashMap<String, prost_types::Value>,
    key: &str,
) -> HashMap<String, prost_types::Value> {
    params
        .get(key)
        .and_then(|v| v.kind.as_ref())
        .and_then(|k| {
            if let prost_types::value::Kind::StructValue(s) = k {
                // Convert BTreeMap to HashMap
                Some(s.fields.clone().into_iter().collect())
            } else {
                None
            }
        })
        .unwrap_or_default()
}

async fn send_failure(tx: &mpsc::Sender<WorkerClientMsg>, _session_id: &str, message: &str) {
    error!("Failure: {}", message);
    let _ = tx
        .send(WorkerClientMsg {
            msg: Some(worker_client_msg::Msg::Failure(Failure {
                error: Some(Error {
                    r#type: error::ErrorType::ToolFailure as i32,
                    message: message.to_string(),
                    details: vec![],
                    code: "EXECUTION_FAILED".to_string(),
                }),
            })),
        })
        .await;
}
