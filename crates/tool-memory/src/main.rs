/// Memory Management Worker
///
/// Provides long-term memory capabilities for AI agents:
/// - Store conversation history and actions
/// - Retrieve relevant memories via semantic search
/// - Automatic summarization for compaction
/// - Extract key bullet points for quick recall
///
/// Uses Context Manager for storage with hierarchical structure:
/// memory:{agent_id}:{session_id}
///   ├── full_history (raw conversation)
///   ├── summary (periodic summarization)
///   └── bullets (key points)
use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use utcp_core::context_manager::{
    create_context_manager_from_env, ContextManagerTrait, DynamicContextManager,
};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg,
    worker_server_msg::Msg as ServerMsg, AccessPolicy, Heartbeat, Output, Parameter, Started,
    ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg, WorkerHello,
};

mod memory_bullets;
mod memory_retrieve;
mod memory_store;
mod memory_summarize;

use memory_bullets::MemoryBullets;
use memory_retrieve::MemoryRetrieve;
use memory_store::MemoryStore;
use memory_summarize::MemorySummarize;

#[derive(Clone, Debug)]
enum MemoryToolType {
    Store,
    Retrieve,
    Summarize,
    Bullets,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    info!("tool-memory starting");

    // Initialize context manager based on environment variables
    // CONTEXT_BACKEND: "inmemory" | "postgres" | "qdrant" (default: "inmemory")
    // QDRANT_URL: Qdrant URL (default: "http://localhost:6333")
    // POSTGRES_URL: PostgreSQL connection string (required if backend=postgres)
    let ctx_manager = Arc::new(
        create_context_manager_from_env()
            .await
            .expect("Failed to create context manager from environment"),
    );

    info!("Context manager initialized with backend from CONTEXT_BACKEND env var");

    // Spawn workers for each memory tool type
    let mut handles = vec![];

    let tools = vec![
        MemoryToolType::Store,
        MemoryToolType::Retrieve,
        MemoryToolType::Summarize,
        MemoryToolType::Bullets,
    ];

    for tool_type in tools {
        let ctx = Arc::clone(&ctx_manager);
        let handle = tokio::spawn(async move {
            let mut attempt = 0u32;
            loop {
                if let Err(e) = run_worker(tool_type.clone(), ctx.clone()).await {
                    attempt = attempt.saturating_add(1);
                    let backoff_ms = (1u64 << attempt.min(6)) * 500;
                    warn!(
                        tool_type = ?tool_type,
                        error = ?e,
                        backoff_ms = backoff_ms,
                        "Worker failed, retrying..."
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                }
            }
        });
        handles.push(handle);
    }

    info!("{} memory worker slots spawned", handles.len());

    tokio::signal::ctrl_c().await?;
    info!("Shutdown signal received");

    Ok(())
}

async fn run_worker(
    tool_type: MemoryToolType,
    ctx_manager: Arc<DynamicContextManager>,
) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();

    let tool_info = create_tool_info(&tool_type);

    info!(tool = %tool_info.name, gateway = %gateway, "Connecting worker...");

    let channel = Channel::from_shared(gateway.clone())?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);

    tx.send(WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id,
            ..Default::default()
        })),
    })
    .await?;

    // Heartbeat task
    let hb_tx = tx.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(20));
        loop {
            ticker.tick().await;
            if hb_tx
                .send(WorkerClientMsg {
                    msg: Some(ClientMsg::Hb(Heartbeat::default())),
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut inbound = runtime_client.work(outbound).await?.into_inner();

    info!(tool = %tool_info.name, "Work stream established");

    while let Some(msg) = inbound.message().await? {
        if let Some(ServerMsg::Assign(assign)) = msg.msg {
            let start = assign
                .start
                .ok_or_else(|| anyhow!("Missing StartInvocation"))?;
            info!(tool = %tool_info.name, invocation_id = %assign.invocation_id, "Received assignment");

            tx.send(WorkerClientMsg {
                msg: Some(ClientMsg::Started(Started {
                    invocation_id: assign.invocation_id.clone(),
                    session_id: start.session_id.clone(),
                })),
            })
            .await?;

            let tx_clone = tx.clone();
            let params = start.parameters.clone();
            let ctx = ctx_manager.clone();
            let tt = tool_type.clone();

            tokio::spawn(async move {
                let result = match tt {
                    MemoryToolType::Store => {
                        MemoryStore::handle(params, ctx, tx_clone.clone()).await
                    }
                    MemoryToolType::Retrieve => {
                        MemoryRetrieve::handle(params, ctx, tx_clone.clone()).await
                    }
                    MemoryToolType::Summarize => {
                        MemorySummarize::handle(params, ctx, tx_clone.clone()).await
                    }
                    MemoryToolType::Bullets => {
                        MemoryBullets::handle(params, ctx, tx_clone.clone()).await
                    }
                };

                if let Err(e) = result {
                    error!(error = %e, "Memory operation failed");
                    let _ = tx_clone
                        .send(WorkerClientMsg {
                            msg: Some(ClientMsg::Failure(utcp_core::utcp::v1::Failure {
                                error: Some(utcp_core::utcp::v1::Error {
                                    r#type: utcp_core::utcp::v1::error::ErrorType::ToolFailure
                                        as i32,
                                    message: e.to_string(),
                                    ..Default::default()
                                }),
                            })),
                        })
                        .await;
                }
            });
        }
    }

    Ok(())
}

fn create_tool_info(tool_type: &MemoryToolType) -> ToolInfo {
    match tool_type {
        MemoryToolType::Store => create_store_tool_info(),
        MemoryToolType::Retrieve => create_retrieve_tool_info(),
        MemoryToolType::Summarize => create_summarize_tool_info(),
        MemoryToolType::Bullets => create_bullets_tool_info(),
    }
}

fn create_store_tool_info() -> ToolInfo {
    ToolInfo {
        name: "memory.store.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 20,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description: "Store conversation or action memory for an agent".into(),
            input_params: vec![
                Parameter {
                    name: "agent_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Unique agent identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "session_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Session identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "content".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Memory content to store (conversation, action, etc.)".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "memory_type".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Type: conversational | action | entity | episodic (default: conversational)".into(),
                    ..Default::default()
                },
            ],
            output_params: vec![
                Parameter {
                    name: "status".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Storage status".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "memory_count".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Total memories stored for this session".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        tags: vec!["memory".into(), "agent".into(), "storage".into()],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["memory".into(), "agent".into()],
            keywords: vec!["memory".into(), "store".into(), "agent".into(), "conversation".into()],
            use_cases: vec![
                "Store agent conversation history".into(),
                "Record agent actions and results".into(),
                "Build long-term memory for agents".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}

fn create_retrieve_tool_info() -> ToolInfo {
    ToolInfo {
        name: "memory.retrieve.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 20,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description: "Retrieve relevant memories for an agent (with optional semantic search)"
                .into(),
            input_params: vec![
                Parameter {
                    name: "agent_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Unique agent identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "session_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Session identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "query".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Optional query for semantic search".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "max_results".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Maximum number of memories to return (default: 10)".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "memory_type".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Filter by type: conversational | action | entity | episodic"
                        .into(),
                    ..Default::default()
                },
            ],
            output_params: vec![
                Parameter {
                    name: "memories".into(),
                    r#type: parameter::Type::Array as i32,
                    required: true,
                    description: "Array of relevant memories".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "bullets".into(),
                    r#type: parameter::Type::Array as i32,
                    required: false,
                    description: "Key bullet points from memories".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "summary".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Summary of retrieved memories".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        tags: vec!["memory".into(), "agent".into(), "retrieval".into()],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["memory".into(), "agent".into()],
            keywords: vec![
                "memory".into(),
                "retrieve".into(),
                "agent".into(),
                "search".into(),
            ],
            use_cases: vec![
                "Recall relevant conversation history".into(),
                "Find previous agent actions".into(),
                "Semantic search over agent memory".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}

fn create_summarize_tool_info() -> ToolInfo {
    ToolInfo {
        name: "memory.summarize.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 10,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description: "Summarize agent memory for compaction (using LLM)".into(),
            input_params: vec![
                Parameter {
                    name: "agent_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Unique agent identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "session_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Session identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "strategy".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description:
                        "Summarization strategy: hierarchical | rolling (default: hierarchical)"
                            .into(),
                    ..Default::default()
                },
            ],
            output_params: vec![
                Parameter {
                    name: "summary".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Generated summary".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "compression_ratio".into(),
                    r#type: parameter::Type::Float as i32,
                    required: false,
                    description: "Compression ratio (original_size / summary_size)".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        tags: vec!["memory".into(), "agent".into(), "summarization".into()],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["memory".into(), "agent".into()],
            keywords: vec![
                "memory".into(),
                "summarize".into(),
                "agent".into(),
                "compaction".into(),
            ],
            use_cases: vec![
                "Compress long conversation history".into(),
                "Create compact memory representation".into(),
                "Reduce token usage for context".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}

fn create_bullets_tool_info() -> ToolInfo {
    ToolInfo {
        name: "memory.bullets.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 10,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description:
                "Extract key bullet points from agent memory (for quick recall triggering)".into(),
            input_params: vec![
                Parameter {
                    name: "agent_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Unique agent identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "session_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Session identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "max_bullets".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Maximum number of bullets (default: 10)".into(),
                    ..Default::default()
                },
            ],
            output_params: vec![Parameter {
                name: "bullets".into(),
                r#type: parameter::Type::Array as i32,
                required: true,
                description: "Array of key bullet points".into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
        tags: vec!["memory".into(), "agent".into(), "extraction".into()],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["memory".into(), "agent".into()],
            keywords: vec![
                "memory".into(),
                "bullets".into(),
                "agent".into(),
                "extraction".into(),
            ],
            use_cases: vec![
                "Get quick overview of agent memory".into(),
                "Extract key facts for triggering full recall".into(),
                "Create compact bullet-point summary".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}
