use std::collections::HashMap;
use std::time::Duration;

// use tokio::signal; // using fully-qualified tokio::signal::ctrl_c()
#[cfg(unix)]
use tokio::signal::unix::{signal as unix_signal, SignalKind};
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use prost_types::{value::Kind as ValueKind, ListValue, Value};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    access_policy, invoke_client_msg, invoke_server_msg, parameter, partial, tool_capabilities,
    worker_client_msg, worker_server_msg, AccessPolicy, Heartbeat, InvokeClientMsg,
    InvokeServerMsg, ListToolsRequest, Output, Parameter, Partial, RenewLeaseRequest,
    StartInvocation, Started, ToolCapabilities, ToolInfo, ToolInterface, WorkerClientMsg,
    WorkerHello,
};

// Helper: sleep for duration, but break early if shutdown signal received.
async fn sleep_with_shutdown(dur: Duration) -> bool {
    tokio::select! {
        _ = shutdown_signal() => true,  // shutdown requested
        _ = sleep(dur) => false,        // completed backoff
    }
}

// Helper: listen for ctrl_c signal (for shutdown)
async fn shutdown_signal() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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
                        info!("inspector: work stream ended; reconnecting in 1s");
                        if sleep_with_shutdown(Duration::from_secs(1)).await {
                            info!("inspector: shutdown during backoff");
                            break;
                        }
                    }
                    Err(e) => {
                        attempt = attempt.saturating_add(1);
                        let pow = (1u64 << attempt.min(6)) * 500; // 0.5s..32s capped
                        let backoff_ms = pow.min(30_000);
                        warn!(error=%e.to_string(), backoff_ms=backoff_ms, "inspector: run failed; will retry");
                        if sleep_with_shutdown(Duration::from_millis(backoff_ms)).await {
                            info!("inspector: shutdown during backoff");
                            break;
                        }
                    }
                }
            }
            _ = shutdown_signal() => {
                info!("inspector: shutdown signal received");
                break;
            }
        }
    }
    info!("inspector: exiting");
    Ok(())
}

async fn run_once(gateway: &str, instance_id: &str) -> Result<(), Box<dyn std::error::Error>> {
    // Connect to gateway with explicit logging and timeout + keepalive + HTTP/2 keepalive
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
                error!(%gateway, error=%e, "inspector: failed to connect to gateway");
                return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
            }
        },
        Err(e) => {
            error!(%gateway, error=%e, "inspector: invalid gateway URI");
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
    info!(gateway=%gateway, "inspector: opening Work stream to gateway");
    info!("inspector.v1 preparing Hello");

    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(256);
    let tx_out = tx.clone();

    // ToolInfo for inspector.v1
    let tool_info = ToolInfo {
        name: "inspector.v1".into(),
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
                    name: "mode".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "'list' or 'call'".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "list".into(),
                },
                Parameter {
                    name: "tool".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Target tool for call".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "echo.v1".into(),
                },
                Parameter {
                    name: "text".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Text to pass when calling echo".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "hello".into(),
                },
                Parameter {
                    name: "priority".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Request priority (0=highest)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "10".into(),
                },
                Parameter {
                    name: "tool_key".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Private tool access key".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "corpA".into(),
                },
            ],
            output_params: vec![], // dynamic depending on mode
            examples: vec![],
            error_guides: vec![],
            description: "Inspect tools or call another tool".into(),
        }),
        metadata: Default::default(),
        tags: vec!["demo".into(), "inspector".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "demo".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: None,
    };

    // cancellation token for background tasks
    let (stop_tx, stop_rx) = watch::channel(false);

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

    // Enqueue Hello immediately ώστε να σταλεί πρώτο στο stream
    if tx.send(hello_msg).await.is_err() {
        return Err("failed to enqueue hello".into());
    }
    let outbound = ReceiverStream::new(rx);
    debug!("inspector: awaiting Work stream establishment (hello enqueued)");

    // Start Work stream and wait for the HTTP/2 stream to be established
    let work_fut = runtime_client.work(outbound);
    let work_res = match tokio::time::timeout(Duration::from_secs(20), work_fut).await {
        Ok(r) => r,
        Err(_) => {
            error!(%gateway, "inspector: ToolRuntimeV1.Work timed out waiting for server");
            return Err("work timeout".into());
        }
    };
    let mut inbound = match work_res {
        Ok(resp) => {
            info!("inspector: Work stream established (server->tool)");
            resp.into_inner()
        }
        Err(e) => {
            error!(%gateway, error=%e, "inspector: ToolRuntimeV1.Work failed");
            return Err(Box::<dyn std::error::Error + Send + Sync>::from(e));
        }
    };

    info!("inspector.v1 connected to gateway");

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

    // RenewLease task every 45s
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
                            Ok(_) => debug!("inspector: lease renewed"),
                            Err(e) => warn!(error=%e.to_string(), "inspector: renew_lease failed"),
                        }
                    }
                }
            }
        });
    }

    // Control handle to downstream invoke
    let mut invoke_tx: Option<mpsc::Sender<InvokeClientMsg>> = None;

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(worker_server_msg::Msg::Assign(assign)) => {
                let start = assign.start.ok_or("missing start in assign")?;
                let mode = start
                    .parameters
                    .get("mode")
                    .and_then(|v| match &v.kind {
                        Some(ValueKind::StringValue(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| "list".into());

                // Send Started & a small partial
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await
                    .ok();
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Partial(Partial {
                            payload: Some(partial::Payload::Tokens(format!(
                                "inspector mode={mode}..."
                            ))),
                            progress: 0.1,
                        })),
                    })
                    .await
                    .ok();

                match mode.as_str() {
                    "list" => {
                        info!("inspector: list -> calling gateway ListTools");
                        let admin_ch = Channel::from_shared(gateway.to_string())
                            .map_err(|e| {
                                error!(error=%e, "inspector: bad gateway URI");
                                e
                            })?
                            .connect_timeout(Duration::from_secs(5))
                            .tcp_keepalive(Some(Duration::from_secs(30)))
                            .http2_keep_alive_interval(Duration::from_secs(20))
                            .keep_alive_while_idle(true)
                            .keep_alive_timeout(Duration::from_secs(10))
                            .connect()
                            .await
                            .map_err(|e| {
                                error!(error=%e, "inspector: connect for list failed");
                                e
                            })?;
                        let mut utcp = UtcpServiceV1Client::new(admin_ch);
                        let resp = tokio::time::timeout(
                            Duration::from_secs(5),
                            utcp.list_tools(ListToolsRequest {
                                query: "".into(),
                                include_tags: vec![],
                                exclude_tags: vec![],
                                semantic_query: "".into(),
                                max_results: 100,
                                ranking: 4, // RELEVANCE_SCORE
                                include_usage_stats: false,
                            }),
                        )
                        .await
                        .map_err(|_| {
                            error!("inspector: list_tools timeout");
                            "timeout"
                        })??;
                        info!("inspector: list -> got response");
                        let tools = resp.into_inner().results;
                        let values: Vec<Value> = tools
                            .into_iter()
                            .map(|t| Value {
                                kind: Some(ValueKind::StringValue(
                                    t.tool.map(|tool| tool.name).unwrap_or_default(),
                                )),
                            })
                            .collect();
                        let mut data: HashMap<String, Value> = HashMap::new();
                        data.insert(
                            "tools".into(),
                            Value {
                                kind: Some(ValueKind::ListValue(ListValue { values })),
                            },
                        );
                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Output(Output { data })),
                            })
                            .await
                            .ok();
                    }
                    "call" => {
                        let target = start
                            .parameters
                            .get("tool")
                            .and_then(|v| match &v.kind {
                                Some(ValueKind::StringValue(s)) => Some(s.clone()),
                                _ => None,
                            })
                            .unwrap_or_else(|| "echo.v1".into());
                        let text = start
                            .parameters
                            .get("text")
                            .and_then(|v| match &v.kind {
                                Some(ValueKind::StringValue(s)) => Some(s.clone()),
                                _ => None,
                            })
                            .unwrap_or_else(|| "hello".into());
                        let priority: u32 = start
                            .parameters
                            .get("priority")
                            .and_then(|v| match &v.kind {
                                Some(ValueKind::NumberValue(n)) => Some(*n as u32),
                                _ => None,
                            })
                            .unwrap_or(10);
                        let tool_key: String = start
                            .parameters
                            .get("tool_key")
                            .and_then(|v| match &v.kind {
                                Some(ValueKind::StringValue(s)) => Some(s.clone()),
                                _ => None,
                            })
                            .unwrap_or_default();

                        let (otx, orx) = mpsc::channel::<InvokeClientMsg>(128);
                        invoke_tx = Some(otx.clone());
                        let admin_ch = Channel::from_shared(gateway.to_string())
                            .map_err(|e| {
                                error!(error=%e, "inspector: bad gateway URI");
                                e
                            })?
                            .connect_timeout(Duration::from_secs(5))
                            .tcp_keepalive(Some(Duration::from_secs(30)))
                            .http2_keep_alive_interval(Duration::from_secs(20))
                            .keep_alive_while_idle(true)
                            .keep_alive_timeout(Duration::from_secs(10))
                            .connect()
                            .await
                            .map_err(|e| {
                                error!(error=%e, "inspector: connect for invoke failed");
                                e
                            })?;
                        let mut utcp = UtcpServiceV1Client::new(admin_ch);
                        let mut stream = utcp.invoke(ReceiverStream::new(orx)).await?.into_inner();

                        // Send Start to target tool
                        let mut params = HashMap::new();
                        params.insert(
                            "text".into(),
                            Value {
                                kind: Some(ValueKind::StringValue(text)),
                            },
                        );
                        otx.send(InvokeClientMsg {
                            msg: Some(invoke_client_msg::Msg::Start(StartInvocation {
                                tool_name: target.clone(),
                                session_id: String::new(),
                                parameters: params,
                                idempotency_key: String::new(),
                                trace_id: String::new(),
                                tenant: String::new(),
                                timeout_ms: 0,
                                priority,
                                tool_key,
                            })),
                        })
                        .await
                        .ok();

                        // Pump responses → up to gateway/client
                        let up = tx_out.clone();
                        tokio::spawn(async move {
                            loop {
                                match stream.message().await {
                                    Ok(Some(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Started(s)),
                                    })) => {
                                        let _ = up
                                            .send(WorkerClientMsg {
                                                msg: Some(worker_client_msg::Msg::Started(s)),
                                            })
                                            .await;
                                    }
                                    Ok(Some(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Partial(p)),
                                    })) => {
                                        let _ = up
                                            .send(WorkerClientMsg {
                                                msg: Some(worker_client_msg::Msg::Partial(p)),
                                            })
                                            .await;
                                    }
                                    Ok(Some(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Log(l)),
                                    })) => {
                                        let _ = up
                                            .send(WorkerClientMsg {
                                                msg: Some(worker_client_msg::Msg::Log(l)),
                                            })
                                            .await;
                                    }
                                    Ok(Some(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Metrics(m)),
                                    })) => {
                                        let _ = up
                                            .send(WorkerClientMsg {
                                                msg: Some(worker_client_msg::Msg::Metrics(m)),
                                            })
                                            .await;
                                    }
                                    Ok(Some(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Output(o)),
                                    })) => {
                                        let _ = up
                                            .send(WorkerClientMsg {
                                                msg: Some(worker_client_msg::Msg::Output(o)),
                                            })
                                            .await;
                                        break;
                                    }
                                    Ok(Some(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Failure(f)),
                                    })) => {
                                        let _ = up
                                            .send(WorkerClientMsg {
                                                msg: Some(worker_client_msg::Msg::Failure(f)),
                                            })
                                            .await;
                                        break;
                                    }
                                    Ok(Some(_)) => {}
                                    Ok(None) => break,
                                    Err(e) => {
                                        error!(error=%e.to_string(), "downstream invoke error");
                                        break;
                                    }
                                }
                            }
                        });
                    }
                    _ => {
                        warn!("unknown mode; defaulting to list");
                        info!("inspector: list -> calling gateway ListTools");
                        let admin_ch = Channel::from_shared(gateway.to_string())
                            .map_err(|e| {
                                error!(error=%e, "inspector: bad gateway URI");
                                e
                            })?
                            .connect_timeout(Duration::from_secs(5))
                            .tcp_keepalive(Some(Duration::from_secs(30)))
                            .http2_keep_alive_interval(Duration::from_secs(20))
                            .keep_alive_while_idle(true)
                            .keep_alive_timeout(Duration::from_secs(10))
                            .connect()
                            .await
                            .map_err(|e| {
                                error!(error=%e, "inspector: connect for list failed");
                                e
                            })?;
                        let mut utcp = UtcpServiceV1Client::new(admin_ch);
                        let resp = tokio::time::timeout(
                            Duration::from_secs(5),
                            utcp.list_tools(ListToolsRequest {
                                query: "".into(),
                                include_tags: vec![],
                                exclude_tags: vec![],
                                semantic_query: "".into(),
                                max_results: 100,
                                ranking: 4, // RELEVANCE_SCORE
                                include_usage_stats: false,
                            }),
                        )
                        .await
                        .map_err(|_| {
                            error!("inspector: list_tools timeout");
                            "timeout"
                        })??;
                        info!("inspector: list -> got response");
                        let tools = resp.into_inner().results;
                        let values: Vec<Value> = tools
                            .into_iter()
                            .map(|t| Value {
                                kind: Some(ValueKind::StringValue(
                                    t.tool.map(|tool| tool.name).unwrap_or_default(),
                                )),
                            })
                            .collect();
                        let mut data: HashMap<String, Value> = HashMap::new();
                        data.insert(
                            "tools".into(),
                            Value {
                                kind: Some(ValueKind::ListValue(ListValue { values })),
                            },
                        );
                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Output(Output { data })),
                            })
                            .await
                            .ok();
                    }
                }
            }
            Some(worker_server_msg::Msg::Cancel(c)) => {
                if let Some(tx) = &invoke_tx {
                    let _ = tx
                        .send(InvokeClientMsg {
                            msg: Some(invoke_client_msg::Msg::Cancel(c)),
                        })
                        .await;
                }
            }
            Some(worker_server_msg::Msg::Upload(u)) => {
                if let Some(tx) = &invoke_tx {
                    let _ = tx
                        .send(InvokeClientMsg {
                            msg: Some(invoke_client_msg::Msg::Upload(u)),
                        })
                        .await;
                }
            }
            Some(worker_server_msg::Msg::Hb(_)) => { /* keepalive */ }
            None => {}
        }
    }

    // signal background tasks to stop
    let _ = stop_tx.send(true);
    info!("inspector.v1 disconnected");
    Ok(())
}
