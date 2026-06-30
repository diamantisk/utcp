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
mod tool;

use tool::AnthropicTool;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config_path = std::env::var("ANTHROPIC_CONFIG_PATH")
        .unwrap_or_else(|_| "crates/tool-anthropic/anthropic_models.yaml".to_string());

    info!(config_path = %config_path, "tool-anthropic starting");

    let app_config = match config::load_config(&config_path) {
        Ok(cfg) => cfg,
        Err(e) => {
            error!("Failed to load configuration: {}", e);
            return Err(e.into());
        }
    };

    let anthropic_tool = match AnthropicTool::new(&app_config).await {
        Ok(tool) => tool,
        Err(e) => {
            error!("Failed to initialize Anthropic tool: {}", e);
            return Err(e.into());
        }
    };

    let mut handles = Vec::new();

    // Spawn one worker slot per enabled model (multi-tool pattern)
    for (tool_id, entry) in app_config.tools.iter() {
        if !entry.enabled {
            info!(tool = %tool_id, "Model disabled, skipping.");
            continue;
        }

        let tool_instance = anthropic_tool.clone();
        let tool_entry = entry.clone();
        let h = tokio::spawn(async move {
            let mut attempt: u32 = 0;
            loop {
                let res = run_slot(tool_instance.clone(), tool_entry.clone()).await;

                attempt = attempt.saturating_add(1);
                let backoff_ms = (1u64 << attempt.min(6)) * 500;
                warn!(
                    tool = %tool_entry.alias,
                    error = ?res.err(),
                    backoff_ms = backoff_ms,
                    "Slot failed; will retry..."
                );
                sleep(Duration::from_millis(backoff_ms)).await;
            }
        });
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

async fn run_slot(tool: AnthropicTool, entry: config::ToolEntry) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();
    let tool_info = AnthropicTool::create_tool_info(&entry);

    info!(tool = %tool_info.name, gateway = %gateway, "Connecting worker slot...");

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

    let outbound = ReceiverStream::new(rx);
    let mut inbound = runtime_client.work(outbound).await?.into_inner();

    info!(tool = %tool_info.name, "Work stream established. Waiting for assignments.");

    let mut cancel_tx: Option<watch::Sender<bool>> = None;

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign
                    .start
                    .ok_or_else(|| anyhow::anyhow!("Assign message missing StartInvocation"))?;
                info!(tool = %tool_info.name, invocation_id = %assign.invocation_id, "Received assignment.");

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
                let tenant = start.tenant.clone(); // Multi-tenant support

                tokio::spawn(async move {
                    if let Err(e) = tool_clone
                        .handle_assignment(
                            &entry_clone,
                            &start.parameters,
                            tenant.as_deref(), // Pass tenant for key resolution
                            tx_clone.clone(),
                            cancel_rx,
                        )
                        .await
                    {
                        error!(error = %e, "Assignment handling failed.");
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
