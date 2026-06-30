use anyhow::Result;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::sleep;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::{
    worker_client_msg::Msg as ClientMsg, worker_server_msg::Msg as ServerMsg, Heartbeat, Started,
    WorkerClientMsg, WorkerHello,
};

mod config;
mod cost_tracker;
mod embeddings;
mod tool;
mod whisper;

use config::ToolEntry;
use embeddings::EmbeddingsTool;
use tool::OpenAITool;
use whisper::WhisperTool;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config_path = std::env::var("OPENAI_CONFIG_PATH")
        .unwrap_or_else(|_| "crates/tool-openai/openai_models.yaml".to_string());

    info!(config_path = %config_path, "tool-openai starting");

    let app_config = match config::load_config(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            error!("Failed to load configuration: {}", e);
            return Err(e.into());
        }
    };

    // Initialize tools based on type
    let chat_tool = match OpenAITool::new(&app_config).await {
        Ok(tool) => tool,
        Err(e) => {
            error!("Failed to initialize OpenAI chat tool: {}", e);
            return Err(e.into());
        }
    };

    let whisper_tool =
        match WhisperTool::new(app_config.api_key.clone(), app_config.api_base.clone()) {
            Ok(tool) => tool,
            Err(e) => {
                error!("Failed to initialize Whisper tool: {}", e);
                return Err(e.into());
            }
        };

    let embeddings_tool =
        match EmbeddingsTool::new(app_config.api_key.clone(), app_config.api_base.clone()) {
            Ok(tool) => tool,
            Err(e) => {
                error!("Failed to initialize Embeddings tool: {}", e);
                return Err(e.into());
            }
        };

    let mut handles = Vec::new();

    // Spawn one worker slot per enabled model (multi-tool pattern)
    for (tool_id, entry) in app_config.tools.iter() {
        if !entry.enabled {
            info!(tool = %tool_id, "Tool disabled, skipping.");
            continue;
        }

        // Clone based on tool type
        let entry_clone = entry.clone();

        let h = if entry.is_chat() {
            let chat_tool_clone = chat_tool.clone();
            tokio::spawn(async move {
                let mut attempt: u32 = 0;
                loop {
                    let res = run_chat_slot(chat_tool_clone.clone(), entry_clone.clone()).await;
                    attempt = attempt.saturating_add(1);
                    let backoff_ms = (1u64 << attempt.min(6)) * 500;
                    warn!(
                        tool = %entry_clone.alias,
                        error = ?res.err(),
                        backoff_ms = backoff_ms,
                        "Chat slot failed; will retry..."
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                }
            })
        } else if entry.is_whisper() {
            let whisper_tool_clone = whisper_tool.clone();
            tokio::spawn(async move {
                let mut attempt: u32 = 0;
                loop {
                    let res =
                        run_whisper_slot(whisper_tool_clone.clone(), entry_clone.clone()).await;
                    attempt = attempt.saturating_add(1);
                    let backoff_ms = (1u64 << attempt.min(6)) * 500;
                    warn!(
                        tool = %entry_clone.alias,
                        error = ?res.err(),
                        backoff_ms = backoff_ms,
                        "Whisper slot failed; will retry..."
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                }
            })
        } else if entry.is_embeddings() {
            let embeddings_tool_clone = embeddings_tool.clone();
            tokio::spawn(async move {
                let mut attempt: u32 = 0;
                loop {
                    let res =
                        run_embeddings_slot(embeddings_tool_clone.clone(), entry_clone.clone())
                            .await;
                    attempt = attempt.saturating_add(1);
                    let backoff_ms = (1u64 << attempt.min(6)) * 500;
                    warn!(
                        tool = %entry_clone.alias,
                        error = ?res.err(),
                        backoff_ms = backoff_ms,
                        "Embeddings slot failed; will retry..."
                    );
                    sleep(Duration::from_millis(backoff_ms)).await;
                }
            })
        } else {
            warn!(tool = %tool_id, "Unsupported tool type, skipping.");
            continue;
        };

        handles.push(h);
    }

    info!("{} worker slots spawned.", handles.len());
    if handles.is_empty() {
        error!("No enabled models found in configuration. Exiting.");
        return Ok(());
    }

    tokio::signal::ctrl_c().await?;
    info!("Shutdown signal received. Exiting.");

    Ok(())
}

// Chat slot runner
async fn run_chat_slot(tool: OpenAITool, entry: ToolEntry) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();
    let tool_info = OpenAITool::create_tool_info(&entry);

    info!(tool = %tool_info.name, gateway = %gateway, "Connecting chat worker slot...");

    let channel = Channel::from_shared(gateway.clone())?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);

    let hello_msg = WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id,
            ..Default::default()
        })),
    };
    tx.send(hello_msg).await?;

    spawn_heartbeat(tx.clone());

    let outbound = ReceiverStream::new(rx);
    let mut inbound = runtime_client.work(outbound).await?.into_inner();

    info!(tool = %tool_info.name, "Chat work stream established.");

    let mut cancel_tx: Option<watch::Sender<bool>> = None;

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign
                    .start
                    .ok_or_else(|| anyhow::anyhow!("Assign message missing StartInvocation"))?;
                info!(tool = %tool_info.name, invocation_id = %assign.invocation_id, "Chat assignment received.");

                let (cancel_tx_new, cancel_rx) = watch::channel(false);
                cancel_tx = Some(cancel_tx_new);

                tx.send(WorkerClientMsg {
                    msg: Some(ClientMsg::Started(Started {
                        invocation_id: assign.invocation_id.clone(),
                        session_id: start.session_id.clone(),
                    })),
                })
                .await?;

                let tool_clone = tool.clone();
                let entry_clone = entry.clone();
                let tx_clone = tx.clone();
                let tenant = start.tenant.clone();

                tokio::spawn(async move {
                    if let Err(e) = tool_clone
                        .handle_assignment(
                            &entry_clone,
                            &start.parameters,
                            tenant.as_deref(),
                            tx_clone.clone(),
                            cancel_rx,
                        )
                        .await
                    {
                        error!(error = %e, "Chat assignment failed.");
                        send_failure(tx_clone, e.to_string()).await;
                    }
                });
            }
            Some(ServerMsg::Cancel(c)) => {
                warn!(reason = %c.reason, "Cancel received.");
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(true);
                }
            }
            _ => {}
        }
    }

    Ok(())
}

// Whisper slot runner
async fn run_whisper_slot(tool: WhisperTool, entry: ToolEntry) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();
    let tool_info = WhisperTool::create_tool_info(entry.scope.as_deref());

    info!(tool = %tool_info.name, gateway = %gateway, "Connecting Whisper worker slot...");

    let channel = Channel::from_shared(gateway.clone())?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);

    let hello_msg = WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id,
            ..Default::default()
        })),
    };
    tx.send(hello_msg).await?;

    spawn_heartbeat(tx.clone());

    let outbound = ReceiverStream::new(rx);
    let mut inbound = runtime_client.work(outbound).await?.into_inner();

    info!(tool = %tool_info.name, "Whisper work stream established.");

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign
                    .start
                    .ok_or_else(|| anyhow::anyhow!("Assign message missing StartInvocation"))?;
                info!(tool = %tool_info.name, invocation_id = %assign.invocation_id, "Whisper assignment received.");

                tx.send(WorkerClientMsg {
                    msg: Some(ClientMsg::Started(Started {
                        invocation_id: assign.invocation_id.clone(),
                        session_id: start.session_id.clone(),
                    })),
                })
                .await?;

                let tool_clone = tool.clone();
                let tx_clone = tx.clone();
                let tenant = start.tenant.clone();

                tokio::spawn(async move {
                    if let Err(e) = tool_clone
                        .handle_assignment(&start.parameters, tenant.as_deref(), tx_clone.clone())
                        .await
                    {
                        error!(error = %e, "Whisper assignment failed.");
                        send_failure(tx_clone, e.to_string()).await;
                    }
                });
            }
            Some(ServerMsg::Cancel(_c)) => {
                warn!("Cancel received (Whisper doesn't support cancellation).");
            }
            _ => {}
        }
    }

    Ok(())
}

// Helper: spawn heartbeat task
fn spawn_heartbeat(tx: mpsc::Sender<WorkerClientMsg>) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(20));
        loop {
            ticker.tick().await;
            if tx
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
}

// Embeddings slot runner
async fn run_embeddings_slot(tool: EmbeddingsTool, entry: ToolEntry) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();
    let model = entry.model();
    let tool_info = EmbeddingsTool::create_tool_info(model, entry.scope.as_deref());

    info!(tool = %tool_info.name, gateway = %gateway, "Connecting Embeddings worker slot...");

    let channel = Channel::from_shared(gateway.clone())?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);

    let hello_msg = WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id,
            ..Default::default()
        })),
    };
    tx.send(hello_msg).await?;

    spawn_heartbeat(tx.clone());

    let outbound = ReceiverStream::new(rx);
    let mut inbound = runtime_client.work(outbound).await?.into_inner();

    info!(tool = %tool_info.name, "Embeddings work stream established.");

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign
                    .start
                    .ok_or_else(|| anyhow::anyhow!("Assign message missing StartInvocation"))?;
                info!(tool = %tool_info.name, invocation_id = %assign.invocation_id, "Embeddings assignment received.");

                tx.send(WorkerClientMsg {
                    msg: Some(ClientMsg::Started(Started {
                        invocation_id: assign.invocation_id.clone(),
                        session_id: start.session_id.clone(),
                    })),
                })
                .await?;

                let tool_clone = tool.clone();
                let model_clone = model.to_string();
                let tx_clone = tx.clone();
                let tenant = start.tenant.clone();

                tokio::spawn(async move {
                    if let Err(e) = tool_clone
                        .handle_assignment(
                            &model_clone,
                            &start.parameters,
                            tenant.as_deref(),
                            tx_clone.clone(),
                        )
                        .await
                    {
                        error!(error = %e, "Embeddings assignment failed.");
                        send_failure(tx_clone, e.to_string()).await;
                    }
                });
            }
            Some(ServerMsg::Cancel(_c)) => {
                warn!("Cancel received (Embeddings doesn't support cancellation).");
            }
            _ => {}
        }
    }

    Ok(())
}

// Helper: send failure message
async fn send_failure(tx: mpsc::Sender<WorkerClientMsg>, message: String) {
    let _ = tx
        .send(WorkerClientMsg {
            msg: Some(ClientMsg::Failure(utcp_core::utcp::v1::Failure {
                error: Some(utcp_core::utcp::v1::Error {
                    r#type: utcp_core::utcp::v1::error::ErrorType::ToolFailure as i32,
                    message,
                    ..Default::default()
                }),
            })),
        })
        .await;
}
