/// Knowledge Base Worker
///
/// Provides persistent knowledge management for AI agents:
/// - Store domain facts, personality traits, instructions
/// - Query knowledge with semantic search
/// - Update knowledge entries
///
/// Uses Context Manager for storage with categorized structure:
/// knowledge:{agent_id}:{category}
///   ├── domain_facts (what the agent knows about the domain)
///   ├── personality (character, tone, preferences)
///   ├── instructions (system instructions, rules)
///   └── general (miscellaneous knowledge)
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

mod knowledge_query;
mod knowledge_update;

use knowledge_query::KnowledgeQuery;
use knowledge_update::KnowledgeUpdate;

#[derive(Clone, Debug)]
enum KnowledgeToolType {
    Query,
    Update,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    info!("tool-knowledge starting");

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

    // Spawn workers for each knowledge tool type
    let mut handles = vec![];

    let tools = vec![KnowledgeToolType::Query, KnowledgeToolType::Update];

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

    info!("{} knowledge worker slots spawned", handles.len());

    tokio::signal::ctrl_c().await?;
    info!("Shutdown signal received");

    Ok(())
}

async fn run_worker(
    tool_type: KnowledgeToolType,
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
                    KnowledgeToolType::Query => {
                        KnowledgeQuery::handle(params, ctx, tx_clone.clone()).await
                    }
                    KnowledgeToolType::Update => {
                        KnowledgeUpdate::handle(params, ctx, tx_clone.clone()).await
                    }
                };

                if let Err(e) = result {
                    error!(error = %e, "Knowledge operation failed");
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

fn create_tool_info(tool_type: &KnowledgeToolType) -> ToolInfo {
    match tool_type {
        KnowledgeToolType::Query => create_query_tool_info(),
        KnowledgeToolType::Update => create_update_tool_info(),
    }
}

fn create_query_tool_info() -> ToolInfo {
    ToolInfo {
        name: "knowledge.query.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 20,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description: "Query agent knowledge base with optional semantic search".into(),
            input_params: vec![
                Parameter {
                    name: "agent_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Unique agent identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "query".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Natural language query for semantic search".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "category".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description:
                        "Filter by category: domain_facts | personality | instructions | general"
                            .into(),
                    ..Default::default()
                },
                Parameter {
                    name: "max_results".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Maximum number of results (default: 10)".into(),
                    ..Default::default()
                },
            ],
            output_params: vec![
                Parameter {
                    name: "results".into(),
                    r#type: parameter::Type::Array as i32,
                    required: true,
                    description: "Array of knowledge entries".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "categories".into(),
                    r#type: parameter::Type::Array as i32,
                    required: false,
                    description: "Available categories".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        tags: vec!["knowledge".into(), "agent".into(), "query".into()],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["knowledge".into(), "agent".into()],
            keywords: vec![
                "knowledge".into(),
                "query".into(),
                "agent".into(),
                "facts".into(),
            ],
            use_cases: vec![
                "Query agent's domain knowledge".into(),
                "Retrieve personality traits".into(),
                "Find relevant instructions or rules".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}

fn create_update_tool_info() -> ToolInfo {
    ToolInfo {
        name: "knowledge.update.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 10,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description: "Update agent knowledge base entries".into(),
            input_params: vec![
                Parameter {
                    name: "agent_id".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Unique agent identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "category".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Category: domain_facts | personality | instructions | general"
                        .into(),
                    ..Default::default()
                },
                Parameter {
                    name: "key".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Knowledge entry key/identifier".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "value".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Knowledge entry content".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "operation".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Operation: set | append | delete (default: set)".into(),
                    ..Default::default()
                },
            ],
            output_params: vec![
                Parameter {
                    name: "status".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Operation status".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "entry_count".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Total entries in this category".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }),
        tags: vec!["knowledge".into(), "agent".into(), "update".into()],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["knowledge".into(), "agent".into()],
            keywords: vec![
                "knowledge".into(),
                "update".into(),
                "agent".into(),
                "facts".into(),
            ],
            use_cases: vec![
                "Add domain facts to agent knowledge".into(),
                "Update agent personality traits".into(),
                "Store instructions or rules".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}
