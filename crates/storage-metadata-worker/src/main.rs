use anyhow::Result;
use prost_types::value::Kind as ValueKind;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

#[cfg(unix)]
use tokio::signal::unix::{signal as unix_signal, SignalKind};

use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    worker_client_msg::Msg as ClientMsg, worker_server_msg::Msg as ServerMsg, Heartbeat, Output,
    Partial, RenewLeaseRequest, Started, WorkerClientMsg, WorkerHello,
};

mod tools;

use tools::MetadataTools;

async fn shutdown_signal() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ctrl_c = tokio::signal::ctrl_c();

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id =
        std::env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| Uuid::now_v7().to_string());
    let metadata_service_url = std::env::var("METADATA_SERVICE_URL")
        .unwrap_or_else(|_| "http://localhost:9100".to_string());

    info!(
        gateway = %gateway,
        instance_id = %instance_id,
        metadata_service_url = %metadata_service_url,
        "storage-metadata-worker starting"
    );

    // Initialize tools
    let tools = MetadataTools::new(&metadata_service_url);

    // Get list of all tools to register
    let all_tools = tools.get_all_tool_infos();

    info!("Registering {} tools", all_tools.len());
    for tool in &all_tools {
        info!("  - {}", tool.name);
    }

    // Connect and register each tool as separate worker (multi-tool pattern)
    // For now, we'll register all tools in ONE worker instance (single ToolInfo pattern)
    // We'll use the first tool as the primary and list others in metadata

    let mut attempt: u32 = 0;
    loop {
        tokio::select! {
            res = run_once(&gateway, &instance_id, &tools, &all_tools) => {
                match res {
                    Ok(()) => {
                        attempt = 0;
                        info!("storage-metadata-worker: work stream ended; reconnecting in 1s");
                        if tokio::time::sleep(Duration::from_secs(1)).await; true {
                            info!("storage-metadata-worker: reconnecting...");
                        }
                    }
                    Err(e) => {
                        attempt = attempt.saturating_add(1);
                        let pow = (1u64 << attempt.min(6)) * 500;
                        let backoff_ms = pow.min(30_000);
                        warn!(error=%e.to_string(), backoff_ms=backoff_ms, "storage-metadata-worker: run failed; will retry");
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
            _ = shutdown_signal() => {
                info!("storage-metadata-worker: shutdown signal received");
                break;
            }
        }
    }
    info!("storage-metadata-worker: exiting");
    Ok(())
}

async fn run_once(
    gateway: &str,
    instance_id: &str,
    tools: &MetadataTools,
    all_tools: &[utcp_core::utcp::v1::ToolInfo],
) -> Result<(), Box<dyn std::error::Error>> {
    // Connect to gateway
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

    let mut runtime_client = ToolRuntimeV1Client::new(channel.clone());
    info!(gateway=%gateway, "storage-metadata-worker: opening Work stream to gateway");

    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let tx_out = tx.clone();

    // For now, register ALL tools by registering one worker per tool
    // We'll spawn multiple connections (one per tool)
    // Actually, for simplicity, let's register with a single tool that has intent routing

    // Use create_session tool as primary (we'll route by intent)
    let primary_tool = all_tools.first().ok_or("No tools to register")?;

    // Heartbeat task
    {
        let hb_tx = tx_out.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(20));
            loop {
                interval.tick().await;
                let ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                if hb_tx
                    .send(WorkerClientMsg {
                        msg: Some(ClientMsg::Hb(Heartbeat { at_millis: ms })),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
    }

    // RenewLease task
    {
        let mut admin = UtcpServiceV1Client::new(admin_channel.clone());
        let inst = instance_id.to_string();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(45));
            loop {
                interval.tick().await;
                match admin
                    .renew_lease(RenewLeaseRequest {
                        instance_id: inst.clone(),
                        lease_seconds: 60,
                    })
                    .await
                {
                    Ok(_) => debug!("storage-metadata-worker: lease renewed"),
                    Err(e) => {
                        warn!(error=%e.to_string(), "storage-metadata-worker: renew_lease failed")
                    }
                }
            }
        });
    }

    // Build Hello message
    let hello_msg = WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(primary_tool.clone()),
            instance_id: instance_id.to_string(),
            max_concurrency: 10,
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };

    if tx.send(hello_msg).await.is_err() {
        return Err("failed to enqueue hello".into());
    }

    let outbound = ReceiverStream::new(rx);
    debug!("storage-metadata-worker: awaiting Work stream establishment (hello enqueued)");

    let work_res = match tokio::time::timeout(
        Duration::from_secs(20),
        runtime_client.work(outbound),
    )
    .await
    {
        Ok(r) => r,
        Err(_) => {
            error!(%gateway, "storage-metadata-worker: ToolRuntimeV1.Work timed out waiting for server");
            return Err("work timeout".into());
        }
    };

    let mut inbound = match work_res {
        Ok(resp) => {
            info!("storage-metadata-worker: Work stream established");
            resp.into_inner()
        }
        Err(e) => {
            error!(%gateway, error=%e, "storage-metadata-worker: ToolRuntimeV1.Work failed");
            return Err(Box::new(e));
        }
    };

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign.start.ok_or("missing start in assign")?;
                info!(tool_name=%primary_tool.name, params=?start.parameters, "storage-metadata-worker: received assignment");

                // Extract the operation parameter to decide which API to call
                let operation = start
                    .parameters
                    .get("operation")
                    .and_then(|v| match &v.kind {
                        Some(ValueKind::StringValue(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| "create_session".to_string());

                info!(operation=%operation, "storage-metadata-worker: processing operation");

                // Send Started
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(ClientMsg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await
                    .ok();

                // Send Partial - indicate processing started
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(ClientMsg::Partial(Partial {
                            payload: Some(utcp_core::utcp::v1::partial::Payload::Tokens(format!(
                                "Processing {} operation...",
                                operation
                            ))),
                            progress: 0.1,
                        })),
                    })
                    .await
                    .ok();

                // Execute operation
                match tools.execute(&operation, &start.parameters).await {
                    Ok(output_data) => {
                        // Send output
                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(ClientMsg::Output(Output { data: output_data })),
                            })
                            .await
                            .ok();
                    }
                    Err(e) => {
                        // Send failure
                        let error_msg = format!("Storage metadata operation failed: {}", e);
                        error!(error=%error_msg, "storage-metadata-worker: operation failed");

                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(ClientMsg::Failure(utcp_core::utcp::v1::Failure {
                                    error: Some(utcp_core::utcp::v1::Error {
                                        r#type: utcp_core::utcp::v1::error::ErrorType::ToolFailure
                                            as i32,
                                        message: error_msg,
                                        details: vec![],
                                        code: "METADATA_ERROR".to_string(),
                                    }),
                                })),
                            })
                            .await
                            .ok();
                    }
                }
            }
            Some(ServerMsg::Cancel(c)) => {
                warn!(reason=%c.reason, "storage-metadata-worker: cancel received");
            }
            Some(ServerMsg::Upload(_u)) => {
                debug!("storage-metadata-worker: upload chunk ignored (not implemented yet)");
            }
            Some(ServerMsg::Hb(_)) => { /* keepalive */ }
            None => {}
        }
    }

    info!("storage-metadata-worker disconnected");
    Ok(())
}
