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

use tool::GeminiTool;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config_path = std::env::var("GEMINI_CONFIG_PATH")
        .unwrap_or_else(|_| "crates/tool-google-gemini/gemini_models.yaml".to_string());

    info!(config_path = %config_path, "tool-google-gemini starting");

    let app_config = config::load_config(&config_path)?;
    let gemini_tool = GeminiTool::new(&app_config).await?;

    let mut handles = Vec::new();

    for (_, entry) in app_config.tools.iter() {
        if !entry.enabled {
            continue;
        }

        let tool_instance = gemini_tool.clone();
        let tool_entry = entry.clone();
        handles.push(tokio::spawn(async move {
            let mut attempt: u32 = 0;
            loop {
                if let Err(e) = run_slot(tool_instance.clone(), tool_entry.clone()).await {
                    attempt = attempt.saturating_add(1);
                    let backoff_ms = (1u64 << attempt.min(6)) * 500;
                    warn!(tool = %tool_entry.alias, error = ?e, backoff_ms, "Slot failed; will retry...");
                    sleep(Duration::from_millis(backoff_ms)).await;
                }
            }
        }));
    }

    info!("{} worker slots spawned.", handles.len());
    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn run_slot(tool: GeminiTool, entry: config::ToolEntry) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();
    let tool_info = GeminiTool::create_tool_info(&entry);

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

    let mut cancel_tx: Option<watch::Sender<bool>> = None;

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign
                    .start
                    .ok_or_else(|| anyhow::anyhow!("Missing StartInvocation"))?;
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
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(true);
                }
            }
            _ => {}
        }
    }

    Ok(())
}
