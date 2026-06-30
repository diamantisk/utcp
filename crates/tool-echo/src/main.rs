use std::collections::HashMap;
use std::time::Duration;

// use tokio::signal; // not needed; using fully-qualified tokio::signal::ctrl_c()
#[cfg(unix)]
use tokio::signal::unix::{signal as unix_signal, SignalKind};
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use prost_types::{value::Kind as ValueKind, Value};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    access_policy, parameter, partial, tool_capabilities, worker_client_msg, worker_server_msg,
    AccessPolicy, Heartbeat, Output, Parameter, Partial, RenewLeaseRequest, Started,
    ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg, WorkerHello,
};

async fn shutdown_signal() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Always listen for Ctrl+C
    let ctrl_c = tokio::signal::ctrl_c();

    #[cfg(unix)]
    {
        let mut sigint = unix_signal(SignalKind::interrupt())?; // SIGINT
        let mut sigterm = unix_signal(SignalKind::terminate())?; // SIGTERM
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

    let mut attempt: u32 = 0;
    loop {
        tokio::select! {
            res = run_once(&gateway, &instance_id) => {
                match res {
                    Ok(()) => {
                        attempt = 0;
                        info!("echo: work stream ended; reconnecting in 1s");
                        if sleep_with_shutdown(Duration::from_secs(1)).await {
                            info!("echo: shutdown during backoff");
                            break;
                        }
                    }
                    Err(e) => {
                        attempt = attempt.saturating_add(1);
                        let pow = (1u64 << attempt.min(6)) * 500; // 0.5s, 1s, 2s, 4s, 8s, 16s, 32s cap
                        let backoff_ms = pow.min(30_000);
                        warn!(error=%e.to_string(), backoff_ms=backoff_ms, "echo: run failed; will retry");
                        if sleep_with_shutdown(Duration::from_millis(backoff_ms)).await {
                            info!("echo: shutdown during backoff");
                            break;
                        }
                    }
                }
            }
            _ = shutdown_signal() => {
                info!("echo: shutdown signal received");
                break;
            }
        }
    }
    info!("echo: exiting");
    Ok(())
}

async fn run_once(gateway: &str, instance_id: &str) -> Result<(), Box<dyn std::error::Error>> {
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
                error!(%gateway, error=%e, "echo: failed to connect to gateway");
                return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
            }
        },
        Err(e) => {
            error!(%gateway, error=%e, "echo: invalid gateway URI");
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
    info!(gateway=%gateway, "echo: opening Work stream to gateway");
    info!("echo.v1 preparing Hello");

    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let tx_out = tx.clone();

    // Prepare ToolInfo for echo.v1
    let tool_info = ToolInfo {
        name: "echo.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: true,
            supports_cancellation: true,
            supports_batch: false,
            stateful: false,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: 1,
            // new v1 fields
            queue_capacity: 32,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: true,
        }),
        interface: Some(ToolInterface {
            input_params: vec![
                Parameter {
                    name: "text".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Text to echo".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "hello".into(),
                },
                Parameter {
                    name: "times".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Repeat count".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "1".into(),
                },
            ],
            output_params: vec![Parameter {
                name: "echo".into(),
                r#type: parameter::Type::String as i32,
                required: true,
                description: "Echoed text".into(),
                constraints: vec![],
                default_value: None,
                example: "hello".into(),
            }],
            examples: vec![],
            error_guides: vec![],
            description: "Simple echo tool".into(),
        }),
        metadata: Default::default(),
        tags: vec!["demo".into(), "echo".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "demo".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["demo".into(), "utilities".into()],
            keywords: vec!["echo".into(), "repeat".into(), "test".into()],
            use_cases: vec!["Echo text for testing".into(), "Repeat a message".into()],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
    };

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
                        if hb_tx.send(WorkerClientMsg{ msg: Some(worker_client_msg::Msg::Hb(Heartbeat { at_millis: ms })) }).await.is_err() {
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
                            Ok(_) => debug!("echo: lease renewed"),
                            Err(e) => warn!(error=%e.to_string(), "echo: renew_lease failed"),
                        }
                    }
                }
            }
        });
    }

    // Build outbound stream that yields Hello FIRST, then forwards frames from the mpsc receiver.
    let hello_msg = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id: instance_id.to_string(),
            max_concurrency: 1,
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };

    // Enqueue Hello immediately ώστε να φύγει όντως πρώτο
    if tx.send(hello_msg).await.is_err() {
        return Err("failed to enqueue hello".into());
    }
    let outbound = ReceiverStream::new(rx);
    debug!("echo: awaiting Work stream establishment (hello enqueued)");

    // Start Work stream with timeout wrapper
    let work_fut = runtime_client.work(outbound);
    let work_res = match tokio::time::timeout(Duration::from_secs(20), work_fut).await {
        Ok(r) => r,
        Err(_) => {
            error!(%gateway, "echo: ToolRuntimeV1.Work timed out waiting for server");
            return Err("work timeout".into());
        }
    };
    let mut inbound = match work_res {
        Ok(resp) => {
            info!("echo: Work stream established (server->tool)");
            resp.into_inner()
        }
        Err(e) => {
            error!(%gateway, error=%e, "echo: ToolRuntimeV1.Work failed");
            return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
        }
    };

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(worker_server_msg::Msg::Assign(assign)) => {
                let start = assign.start.ok_or("missing start in assign")?;
                info!(params=?start.parameters, "echo: received parameters");
                let text = start
                    .parameters
                    .get("text")
                    .and_then(|v| match &v.kind {
                        Some(ValueKind::StringValue(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| "".into());
                let times = start
                    .parameters
                    .get("times")
                    .and_then(|v| match &v.kind {
                        Some(ValueKind::NumberValue(n)) => Some(*n as i64 as usize),
                        _ => None,
                    })
                    .unwrap_or(1);
                info!(text=%text, times=%times, "echo: parsed parameters");

                // Started
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await
                    .ok();
                // Partial
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Partial(Partial {
                            payload: Some(partial::Payload::Tokens("echoing...".into())),
                            progress: 0.3,
                        })),
                    })
                    .await
                    .ok();

                // Build output
                let echoed = if times <= 1 {
                    text.clone()
                } else {
                    std::iter::repeat_n(text.clone(), times)
                        .collect::<Vec<_>>()
                        .join(" ")
                };
                let mut data: HashMap<String, Value> = HashMap::new();
                data.insert(
                    "echo".into(),
                    Value {
                        kind: Some(ValueKind::StringValue(echoed)),
                    },
                );
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Output(Output { data })),
                    })
                    .await
                    .ok();
            }
            Some(worker_server_msg::Msg::Cancel(c)) => {
                warn!(reason=%c.reason, "echo: cancel received");
            }
            Some(worker_server_msg::Msg::Upload(_u)) => {
                debug!("echo: upload chunk ignored");
            }
            Some(worker_server_msg::Msg::Hb(_)) => { /* keepalive */ }
            None => {}
        }
    }

    // signal background tasks to stop
    let _ = stop_tx.send(true);
    info!("echo.v1 disconnected");
    Ok(())
}
