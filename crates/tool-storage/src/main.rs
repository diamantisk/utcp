use anyhow::Result;
use prost_types::value::Kind as ValueKind;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep};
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

mod backend;
mod config;
mod health;
mod router;
mod session;
mod tool;

use tool::StorageTool;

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

async fn sleep_with_shutdown(dur: Duration) -> bool {
    tokio::select! {
        _ = shutdown_signal() => true,  // shutdown requested
        _ = sleep(dur) => false,        // completed backoff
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
    let config_path = std::env::var("STORAGE_WORKER_CONFIG")
        .unwrap_or_else(|_| "config/storage-worker.yaml".to_string());

    info!(gateway=%gateway, instance_id=%instance_id, config_path=%config_path, "storage worker starting");

    // Initialize storage tool
    let storage_tool = StorageTool::new(&config_path).await.map_err(|e| {
        error!("Failed to initialize storage tool: {}", e);
        e
    })?;

    let mut attempt: u32 = 0;
    loop {
        tokio::select! {
            res = run_once(&gateway, &instance_id, &storage_tool) => {
                match res {
                    Ok(()) => {
                        attempt = 0;
                        info!("storage-worker: work stream ended; reconnecting in 1s");
                        if sleep_with_shutdown(Duration::from_secs(1)).await {
                            info!("storage-worker: shutdown during backoff");
                            break;
                        }
                    }
                    Err(e) => {
                        attempt = attempt.saturating_add(1);
                        let pow = (1u64 << attempt.min(6)) * 500; // 0.5s, 1s, 2s, 4s, 8s, 16s, 32s cap
                        let backoff_ms = pow.min(30_000);
                        warn!(error=%e.to_string(), backoff_ms=backoff_ms, "storage-worker: run failed; will retry");
                        if sleep_with_shutdown(Duration::from_millis(backoff_ms)).await {
                            info!("storage-worker: shutdown during backoff");
                            break;
                        }
                    }
                }
            }
            _ = shutdown_signal() => {
                info!("storage-worker: shutdown signal received");
                break;
            }
        }
    }
    info!("storage-worker: exiting");
    Ok(())
}

async fn run_once(
    gateway: &str,
    instance_id: &str,
    storage_tool: &StorageTool,
) -> Result<(), Box<dyn std::error::Error>> {
    // Connect to gateway with explicit logging and timeouts and HTTP/2 keepalives
    let channel = match Channel::from_shared(gateway.to_string()) {
        Ok(ep) => match ep
            .connect_timeout(Duration::from_secs(5))
            .tcp_keepalive(Some(Duration::from_secs(30)))
            .http2_keep_alive_interval(Duration::from_secs(20))
            .keep_alive_while_idle(true)
            .keep_alive_timeout(Duration::from_secs(10))
            .connect()
            .await
        {
            Ok(ch) => ch,
            Err(e) => {
                error!(%gateway, error=%e, "storage-worker: failed to connect to gateway");
                return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
            }
        },
        Err(e) => {
            error!(%gateway, error=%e, "storage-worker: invalid gateway URI");
            return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
        }
    };

    // Create a separate admin channel for renew_lease
    let admin_channel = Channel::from_shared(gateway.to_string())
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel.clone());
    info!(gateway=%gateway, "storage-worker: opening Work stream to gateway");

    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let tx_out = tx.clone();

    // Prepare ToolInfo using the storage tool's creation method
    let tool_info = StorageTool::create_tool_info();

    // cancellation token for background tasks
    let (stop_tx, stop_rx) = watch::channel(false);

    // Heartbeat task (tool -> server) every 20s
    {
        let mut hb_stop = stop_rx.clone();
        let hb_tx = tx_out.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(20));
            loop {
                tokio::select! {
                    _ = hb_stop.changed() => { if *hb_stop.borrow() { break; } }
                    _ = ticker.tick() => {
                        let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
                        if hb_tx.send(WorkerClientMsg{ msg: Some(ClientMsg::Hb(Heartbeat { at_millis: ms })) }).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }

    // RenewLease task every 45s on a separate admin channel
    {
        let mut renew_stop = stop_rx.clone();
        let mut admin = UtcpServiceV1Client::new(admin_channel.clone());
        let inst = instance_id.to_string();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(45));
            loop {
                tokio::select! {
                    _ = renew_stop.changed() => { if *renew_stop.borrow() { break; } }
                    _ = ticker.tick() => {
                        match admin.renew_lease(RenewLeaseRequest{ instance_id: inst.clone(), lease_seconds: 60 }).await {
                            Ok(_) => debug!("storage-worker: lease renewed"),
                            Err(e) => warn!(error=%e.to_string(), "storage-worker: renew_lease failed"),
                        }
                    }
                }
            }
        });
    }

    // Build outbound stream that yields Hello FIRST, then forwards frames from the mpsc receiver.
    let hello_msg = WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id: instance_id.to_string(),
            max_concurrency: 10, // Can handle multiple concurrent requests
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };

    // Enqueue Hello immediately
    if tx.send(hello_msg).await.is_err() {
        return Err("failed to enqueue hello".into());
    }
    let outbound = ReceiverStream::new(rx);
    debug!("storage-worker: awaiting Work stream establishment (hello enqueued)");

    // Start Work stream with timeout wrapper
    let work_fut = runtime_client.work(outbound);
    let work_res = match tokio::time::timeout(Duration::from_secs(20), work_fut).await {
        Ok(r) => r,
        Err(_) => {
            error!(%gateway, "storage-worker: ToolRuntimeV1.Work timed out waiting for server");
            return Err("work timeout".into());
        }
    };
    let mut inbound = match work_res {
        Ok(resp) => {
            info!("storage-worker: Work stream established (server->tool)");
            resp.into_inner()
        }
        Err(e) => {
            error!(%gateway, error=%e, "storage-worker: ToolRuntimeV1.Work failed");
            return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
        }
    };

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign.start.ok_or("missing start in assign")?;
                info!(params=?start.parameters, "storage-worker: received parameters");

                // Extract the intent parameter to decide how to process
                let intent = start
                    .parameters
                    .get("intent")
                    .and_then(|v| match &v.kind {
                        Some(ValueKind::StringValue(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| "upload".to_string());

                info!(intent=%intent, "storage-worker: processing intent");

                // Started
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(ClientMsg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await
                    .ok();

                // Partial - indicate processing started
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(ClientMsg::Partial(Partial {
                            payload: Some(utcp_core::utcp::v1::partial::Payload::Tokens(format!(
                                "Processing {} intent...",
                                intent
                            ))),
                            progress: 0.1,
                        })),
                    })
                    .await
                    .ok();

                // Execute the storage tool's logic
                match storage_tool.execute(&start.parameters).await {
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
                        let error_msg = format!("Storage operation failed: {}", e);
                        error!(error=%error_msg, "storage-worker: operation failed");

                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(utcp_core::utcp::v1::worker_client_msg::Msg::Failure(
                                    utcp_core::utcp::v1::Failure {
                                        error: Some(utcp_core::utcp::v1::Error {
                                            r#type:
                                                utcp_core::utcp::v1::error::ErrorType::ToolFailure
                                                    as i32,
                                            message: error_msg,
                                            details: vec![],
                                            code: "STORAGE_ERROR".to_string(),
                                        }),
                                    },
                                )),
                            })
                            .await
                            .ok();
                    }
                }
            }
            Some(ServerMsg::Cancel(c)) => {
                warn!(reason=%c.reason, "storage-worker: cancel received");
            }
            Some(ServerMsg::Upload(_u)) => {
                debug!("storage-worker: upload chunk ignored (not implemented yet)");
            }
            Some(ServerMsg::Hb(_)) => { /* keepalive */ }
            None => {}
        }
    }

    // signal background tasks to stop
    let _ = stop_tx.send(true);
    info!("storage-worker disconnected");
    Ok(())
}
