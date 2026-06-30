use bytes::BytesMut;
use lazy_static::lazy_static;
use regex::Regex;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, info, warn};
use uuid::Uuid;

use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::*;

// Constants
const MAX_OUTPUT_BYTES: usize = 10 * 1024 * 1024; // 10MB limit for stdout accumulation

lazy_static! {
    static ref FRAMED_RE: Regex = Regex::new(r"^UTCP:(partial|log|output)\s+(.*)$").unwrap();
}

#[derive(Debug, Clone)]
struct RunnerConfig {
    tool_name: String,
    instance_id: String,
    gateway: String,
    max_concurrency: usize,
    lease_seconds: u32,
    graceful_kill_ms: u64,

    // Command safety & templates
    allow_any_cmd: bool,
    cmd_template: Option<String>,
    args_template: Option<String>,
    allowlist_path: Option<PathBuf>,

    // Modes
    stdout_mode: StdoutMode,
    param_mode: ParamMode,
    stdin_mode: StdinMode,

    // Execution mode
    execution_mode: ExecutionMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdoutMode {
    Text,
    Bytes,
    Framed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParamMode {
    Env,
    Argv,
    StdinNdjson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdinMode {
    Binary,
    Ndjson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionMode {
    Continuous, // Default: maintains worker slots that wait for work
    Oneshot,    // Spawns a new worker process for each invocation
}

#[derive(Debug, Default, Deserialize)]
struct AllowList {
    commands: Vec<String>,
    scripts: Vec<String>,
}

fn parse_args() -> RunnerConfig {
    // Minimal parser (no clap) to keep deps small
    let mut cfg = RunnerConfig {
        tool_name: std::env::var("TOOL_NAME").unwrap_or_else(|_| "script.runner.v1".into()),
        instance_id: std::env::var("UTCP_INSTANCE_ID")
            .unwrap_or_else(|_| Uuid::now_v7().to_string()),
        gateway: std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".into()),
        max_concurrency: std::env::var("SCRIPT_RUNNER_CONCURRENCY")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1),
        lease_seconds: std::env::var("SCRIPT_RUNNER_LEASE_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(60),
        graceful_kill_ms: std::env::var("SCRIPT_RUNNER_GRACEFUL_KILL_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(500),
        allow_any_cmd: std::env::var("SCRIPT_RUNNER_ALLOW_ANY_CMD")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false),
        cmd_template: std::env::var("SCRIPT_RUNNER_CMD").ok(),
        args_template: std::env::var("SCRIPT_RUNNER_ARGS").ok(),
        allowlist_path: std::env::var("SCRIPT_RUNNER_ALLOWLIST")
            .ok()
            .map(PathBuf::from),
        stdout_mode: match std::env::var("SCRIPT_RUNNER_STDOUT_MODE").ok().as_deref() {
            Some("bytes") => StdoutMode::Bytes,
            Some("framed") => StdoutMode::Framed,
            _ => StdoutMode::Text,
        },
        param_mode: match std::env::var("SCRIPT_RUNNER_PARAM_MODE").ok().as_deref() {
            Some("argv") => ParamMode::Argv,
            Some("stdin") => ParamMode::StdinNdjson,
            _ => ParamMode::Env,
        },
        stdin_mode: match std::env::var("SCRIPT_RUNNER_STDIN_MODE").ok().as_deref() {
            Some("ndjson") => StdinMode::Ndjson,
            _ => StdinMode::Binary,
        },
        execution_mode: match std::env::var("SCRIPT_RUNNER_EXECUTION_MODE")
            .ok()
            .as_deref()
        {
            Some("oneshot") => ExecutionMode::Oneshot,
            _ => ExecutionMode::Continuous,
        },
    };

    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--tool-name" => cfg.tool_name = args.next().unwrap_or(cfg.tool_name.clone()),
            "--instance-id" => cfg.instance_id = args.next().unwrap_or(cfg.instance_id.clone()),
            "--gateway" => cfg.gateway = args.next().unwrap_or(cfg.gateway.clone()),
            "--max-concurrency" => {
                cfg.max_concurrency = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(cfg.max_concurrency)
            }
            "--lease-seconds" => {
                cfg.lease_seconds = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(cfg.lease_seconds)
            }
            "--graceful-kill-ms" => {
                cfg.graceful_kill_ms = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(cfg.graceful_kill_ms)
            }
            "--allow-any-cmd" => cfg.allow_any_cmd = true,
            "--cmd" => cfg.cmd_template = args.next(),
            "--args" => cfg.args_template = args.next(),
            "--allowlist" => cfg.allowlist_path = args.next().map(PathBuf::from),
            "--stdout-mode" => match args.next().as_deref() {
                Some("bytes") => cfg.stdout_mode = StdoutMode::Bytes,
                Some("framed") => cfg.stdout_mode = StdoutMode::Framed,
                _ => cfg.stdout_mode = StdoutMode::Text,
            },
            "--param-mode" => match args.next().as_deref() {
                Some("argv") => cfg.param_mode = ParamMode::Argv,
                Some("stdin") => cfg.param_mode = ParamMode::StdinNdjson,
                _ => cfg.param_mode = ParamMode::Env,
            },
            "--stdin-mode" => match args.next().as_deref() {
                Some("ndjson") => cfg.stdin_mode = StdinMode::Ndjson,
                _ => cfg.stdin_mode = StdinMode::Binary,
            },
            "--execution-mode" => match args.next().as_deref() {
                Some("oneshot") => cfg.execution_mode = ExecutionMode::Oneshot,
                _ => cfg.execution_mode = ExecutionMode::Continuous,
            },
            _ => {}
        }
    }
    cfg
}

async fn shutdown_signal() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal as unix_signal, SignalKind};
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

    let cfg = parse_args();
    info!(tool=%cfg.tool_name, gateway=%cfg.gateway, slots=%cfg.max_concurrency, "script-runner starting");

    let (stop_tx, stop_rx) = watch::channel(false);

    // Spawn lease renewer client (separate channel)
    let admin_gateway = cfg.gateway.clone();
    let admin_instance = cfg.instance_id.clone();
    let lease_seconds = cfg.lease_seconds;
    {
        let mut renew_stop = stop_rx.clone();
        tokio::spawn(async move {
            // Create admin channel lazily (retry on failure)
            loop {
                let ch = match Channel::from_shared(admin_gateway.clone()) {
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
                            warn!(error=%e.to_string(), "lease: connect failed; retrying in 2s");
                            if sleep_with_shutdown(&mut renew_stop, Duration::from_secs(2)).await {
                                break;
                            }
                            continue;
                        }
                    },
                    Err(e) => {
                        warn!(error=%e.to_string(), "lease: bad endpoint");
                        if sleep_with_shutdown(&mut renew_stop, Duration::from_secs(2)).await {
                            break;
                        }
                        continue;
                    }
                };
                let mut admin = UtcpServiceV1Client::new(ch);
                let mut ticker = interval(Duration::from_secs(45));
                loop {
                    tokio::select! {
                        _ = renew_stop.changed() => { if *renew_stop.borrow() { return; } }
                        _ = ticker.tick() => {
                            match admin.renew_lease(RenewLeaseRequest{ instance_id: admin_instance.clone(), lease_seconds }).await {
                                Ok(_) => debug!("lease: renewed"),
                                Err(e) => { warn!(error=%e.to_string(), "lease: renew failed"); break; }
                            }
                        }
                    }
                }
            }
        });
    }

    // Spawn workers based on execution mode
    let mut handles = Vec::new();
    match cfg.execution_mode {
        ExecutionMode::Continuous => {
            // Spawn K worker slots that stay connected and wait for work
            for slot in 0..cfg.max_concurrency {
                let cfg_slot = cfg.clone();
                let mut stop_rx_slot = stop_rx.clone();
                let h = tokio::spawn(async move {
                    loop {
                        let res = run_slot(&cfg_slot, slot).await;
                        match res {
                            Ok(()) => info!(slot, "work stream ended; reconnecting in 1s"),
                            Err(e) => {
                                let msg = e.to_string();
                                warn!(slot, error=%msg, "work stream failed; retrying in 1s");
                            }
                        }
                        if sleep_with_shutdown(&mut stop_rx_slot, Duration::from_secs(1)).await {
                            break;
                        }
                    }
                });
                handles.push(h);
            }
        }
        ExecutionMode::Oneshot => {
            // In oneshot mode, spawn a single connection that handles one job at a time
            // with a new process for each invocation
            for slot in 0..cfg.max_concurrency {
                let cfg_slot = cfg.clone();
                let mut stop_rx_slot = stop_rx.clone();
                let h = tokio::spawn(async move {
                    loop {
                        let res = run_slot_oneshot(&cfg_slot, slot).await;
                        match res {
                            Ok(()) => info!(slot, "work stream ended; reconnecting in 1s"),
                            Err(e) => {
                                let msg = e.to_string();
                                warn!(slot, error=%msg, "work stream failed; retrying in 1s");
                            }
                        }
                        if sleep_with_shutdown(&mut stop_rx_slot, Duration::from_secs(1)).await {
                            break;
                        }
                    }
                });
                handles.push(h);
            }
        }
    }

    // Wait for shutdown
    let _ = shutdown_signal().await;
    let _ = stop_tx.send(true);
    info!("script-runner: shutting down");
    Ok(())
}

async fn sleep_with_shutdown(stop: &mut watch::Receiver<bool>, dur: Duration) -> bool {
    tokio::select! {
        _ = stop.changed() => *stop.borrow(),
        _ = sleep(dur) => false,
    }
}

async fn run_slot(
    cfg: &RunnerConfig,
    _slot: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Connect channel for Work
    let channel = Channel::from_shared(cfg.gateway.clone())
        .map_err(|e| format!("bad gateway {}: {e}", cfg.gateway))?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let mut client = ToolRuntimeV1Client::new(channel);

    // Outbound stream (tool -> server)
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(256);
    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info(cfg)),
            instance_id: cfg.instance_id.clone(),
            max_concurrency: cfg.max_concurrency as u32,
            lease_seconds: cfg.lease_seconds,
            endpoint_hint: String::new(),
        })),
    };
    tx.send(hello).await.map_err(|_| "failed to send hello")?;

    // Heartbeat task (tool -> server)
    {
        let tx_hb = tx.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(20));
            loop {
                ticker.tick().await;
                let ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                if tx_hb
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Hb(Heartbeat { at_millis: ms })),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
    }

    let outgoing = ReceiverStream::new(rx);
    let response = client.work(outgoing).await?;
    let mut inbound = response.into_inner();

    // Per-invocation mutable state
    let mut child_stdin: Option<tokio::process::ChildStdin> = None;
    let mut kill_tx: Option<watch::Sender<bool>> = None;

    // Receive server -> tool frames for this slot
    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(worker_server_msg::Msg::Assign(assign)) => {
                let inv = assign.invocation_id.clone();
                let start = match assign.start.clone() {
                    Some(s) => s,
                    None => {
                        let _ = tx
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: error::ErrorType::ToolFailure as i32,
                                        message: "missing StartInvocation".into(),
                                        details: vec![],
                                        code: "BAD_ASSIGN".into(),
                                    }),
                                })),
                            })
                            .await;
                        continue;
                    }
                };
                // Announce started
                let _ = tx
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: inv.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await;

                let (stdin, cancel_tx) = spawn_subprocess(cfg, &assign, &tx).await?;
                child_stdin = stdin;
                kill_tx = Some(cancel_tx);

                // Schedule timeout watchdog if provided
                if start.timeout_ms > 0 {
                    let ms = start.timeout_ms as u64;
                    let tx_to = tx.clone();
                    let _inv_id = inv.clone();
                    let mut rx_to = kill_tx.as_ref().unwrap().subscribe();
                    tokio::spawn(async move {
                        let mut fired = false;
                        tokio::select! {
                            _ = sleep(Duration::from_millis(ms)) => { fired = true; }
                            _ = rx_to.changed() => { /* child exited/cancelled */ }
                        }
                        if fired {
                            let _ = tx_to
                                .send(WorkerClientMsg {
                                    msg: Some(worker_client_msg::Msg::Failure(Failure {
                                        error: Some(Error {
                                            r#type: error::ErrorType::Timeout as i32,
                                            message: "timeout".into(),
                                            details: vec![],
                                            code: "TIMEOUT".into(),
                                        }),
                                    })),
                                })
                                .await;
                        }
                    });
                }
            }
            Some(worker_server_msg::Msg::Upload(u)) => {
                if let Some(stdin) = child_stdin.as_mut() {
                    let _ = stdin.write_all(&u.data).await;
                    let _ = stdin.flush().await;
                    if u.eof {
                        let _ = stdin.shutdown().await;
                    }
                } else {
                    // No active process; ignore
                }
            }
            Some(worker_server_msg::Msg::Cancel(_)) => {
                if let Some(tx_kill) = kill_tx.take() {
                    let _ = tx_kill.send(true);
                }
            }
            Some(worker_server_msg::Msg::Hb(_)) => {}
            _ => {}
        }
    }

    Ok(())
}

async fn run_slot_oneshot(
    cfg: &RunnerConfig,
    _slot: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Connect channel for Work
    let channel = Channel::from_shared(cfg.gateway.clone())
        .map_err(|e| format!("bad gateway {}: {e}", cfg.gateway))?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let mut client = ToolRuntimeV1Client::new(channel);

    // Outbound stream (tool -> server)
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(256);
    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info(cfg)),
            instance_id: cfg.instance_id.clone(),
            max_concurrency: cfg.max_concurrency as u32, // Report actual max concurrency
            lease_seconds: cfg.lease_seconds,
            endpoint_hint: String::new(),
        })),
    };
    tx.send(hello).await.map_err(|_| "failed to send hello")?;

    let outgoing = ReceiverStream::new(rx);
    let response = client.work(outgoing).await?;
    let mut inbound = response.into_inner();

    // Per-invocation mutable state
    // Note: In oneshot mode, we only process one job then disconnect
    // The variables may be assigned but not used depending on workflow
    #[allow(unused_assignments)]
    let mut child_stdin: Option<tokio::process::ChildStdin> = None;
    #[allow(unused_assignments)]
    let mut kill_tx: Option<watch::Sender<bool>> = None;

    // Receive server -> tool frames for this slot
    // In oneshot mode, we process exactly one job then return to reconnect
    if let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(worker_server_msg::Msg::Assign(assign)) => {
                let inv = assign.invocation_id.clone();
                let start = match assign.start.clone() {
                    Some(s) => s,
                    None => {
                        let _ = tx
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: error::ErrorType::ToolFailure as i32,
                                        message: "missing StartInvocation".into(),
                                        details: vec![],
                                        code: "BAD_ASSIGN".into(),
                                    }),
                                })),
                            })
                            .await;
                        return Ok(()); // Exit after single job
                    }
                };
                // Announce started
                let _ = tx
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: inv.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await;

                let (stdin, cancel_tx) = spawn_subprocess(cfg, &assign, &tx).await?;
                child_stdin = stdin;
                kill_tx = Some(cancel_tx);

                // Schedule timeout watchdog if provided
                if start.timeout_ms > 0 {
                    let ms = start.timeout_ms as u64;
                    let tx_to = tx.clone();
                    let _inv_id = inv.clone();
                    let mut rx_to = kill_tx.as_ref().unwrap().subscribe();
                    tokio::spawn(async move {
                        let mut fired = false;
                        tokio::select! {
                            _ = sleep(Duration::from_millis(ms)) => { fired = true; }
                            _ = rx_to.changed() => { /* child exited/cancelled */ }
                        }
                        if fired {
                            let _ = tx_to
                                .send(WorkerClientMsg {
                                    msg: Some(worker_client_msg::Msg::Failure(Failure {
                                        error: Some(Error {
                                            r#type: error::ErrorType::Timeout as i32,
                                            message: "timeout".into(),
                                            details: vec![],
                                            code: "TIMEOUT".into(),
                                        }),
                                    })),
                                })
                                .await;
                        }
                    });
                }

                // In oneshot mode, we return after processing one job
                // The subprocess completion is handled in spawn_subprocess
            }
            Some(_) => {
                // Any other message types we don't expect in oneshot mode
                // Just return to reconnect
            }
            None => {
                // No message received, just return
            }
        }
    }

    // Connection closes and we return, which causes the outer loop to reconnect
    Ok(())
}

fn tool_info(cfg: &RunnerConfig) -> ToolInfo {
    ToolInfo {
        name: cfg.tool_name.clone(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: true,
            supports_cancellation: true,
            supports_batch: false,
            stateful: false,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: cfg.max_concurrency as u32,
            queue_capacity: 64,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: true,
        }),
        interface: Some(ToolInterface {
            input_params: vec![
                Parameter {
                    name: "script".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Script path".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "/tmp/test.sh".into(),
                },
                Parameter {
                    name: "interp".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Interpreter (e.g., php, python)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "php".into(),
                },
                Parameter {
                    name: "args".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Argument line".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "--foo=bar".into(),
                },
                Parameter {
                    name: "execution_mode".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Execution mode: 'continuous' (default) or 'oneshot'".into(),
                    constraints: vec![],
                    default_value: Some(prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue("continuous".into())),
                    }),
                    example: "oneshot".into(),
                },
            ],
            output_params: vec![Parameter {
                name: "exit_code".into(),
                r#type: parameter::Type::Integer as i32,
                required: true,
                description: "Process exit code".into(),
                constraints: vec![],
                default_value: None,
                example: "0".into(),
            }],
            examples: vec![],
            error_guides: vec![],
            description: "Run arbitrary scripts via subprocess with streaming. Supports both continuous (persistent connections) and oneshot (one process per invocation) execution modes.".into(),
        }),
        metadata: Default::default(),
        tags: vec!["script".into(), "runner".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "demo".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["automation".into(), "execution".into(), "scripting".into()],
            keywords: vec!["script".into(), "runner".into(), "execute".into(), "subprocess".into()],
            use_cases: vec![
                "Execute shell scripts".into(),
                "Run Python/PHP scripts".into(),
                "Automate command execution".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
    }
}

async fn spawn_subprocess(
    cfg: &RunnerConfig,
    assign: &WorkerAssign,
    tx: &mpsc::Sender<WorkerClientMsg>,
) -> Result<
    (Option<tokio::process::ChildStdin>, watch::Sender<bool>),
    Box<dyn std::error::Error + Send + Sync>,
> {
    let start = assign.start.clone().ok_or("missing start")?;
    let params = &start.parameters;

    // Resolve command and args
    let (cmd, argv) = build_command(cfg, params)?;
    info!(?cmd, ?argv, "spawn subprocess");

    // Build child
    let mut command = Command::new(&cmd);
    command.args(&argv);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    // Effective modes (allow per-invocation overrides)
    let stdout_mode = match params.get("stdout_mode").and_then(|v| value_to_string(v)) {
        Some(ref s) if s.eq_ignore_ascii_case("bytes") => StdoutMode::Bytes,
        Some(ref s) if s.eq_ignore_ascii_case("framed") => StdoutMode::Framed,
        _ => cfg.stdout_mode,
    };
    let param_mode_eff = match params.get("param_mode").and_then(|v| value_to_string(v)) {
        Some(ref s) if s.eq_ignore_ascii_case("argv") => ParamMode::Argv,
        Some(ref s) if s.eq_ignore_ascii_case("stdin") => ParamMode::StdinNdjson,
        Some(ref s) if s.eq_ignore_ascii_case("env") => ParamMode::Env,
        _ => cfg.param_mode,
    };
    let stdin_mode_eff = match params.get("stdin_mode").and_then(|v| value_to_string(v)) {
        Some(ref s) if s.eq_ignore_ascii_case("ndjson") => StdinMode::Ndjson,
        _ => cfg.stdin_mode,
    };

    // Apply env mapping if configured (effective)
    if matches!(param_mode_eff, ParamMode::Env) {
        for (k, v) in params.iter() {
            if let Some(val) = value_to_string(v) {
                let key = format!(
                    "UTCP_PARAM_{}",
                    k.to_ascii_uppercase().replace('-', "_").replace('.', "_")
                );
                command.env(key, val);
            }
        }
    }

    let mut child = command.spawn()?;
    let mut child_stdout = child.stdout.take();
    let mut child_stderr = child.stderr.take();
    let mut child_stdin = child.stdin.take();

    // Cancellation channel: send true to cancel/kill
    let (cancel_tx, cancel_rx) = watch::channel(false);

    // STDERR -> Log
    if let Some(stderr) = child_stderr.take() {
        let tx_log = tx.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                let _ = tx_log
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Log(Log {
                            level: "info".into(),
                            message: line,
                            fields: Default::default(),
                        })),
                    })
                    .await;
            }
        });
    }

    // If configured, write initial NDJSON with parameters to child's STDIN
    if matches!(stdin_mode_eff, StdinMode::Ndjson) {
        if let Some(stdin) = child_stdin.as_mut() {
            let mut json_map: serde_json::Map<String, serde_json::Value> = serde_json::Map::new();
            for (k, v) in params.iter() {
                json_map.insert(k.clone(), prost_to_json_value(v));
            }
            let line =
                serde_json::json!({"parameters": serde_json::Value::Object(json_map) }).to_string();
            stdin.write_all(line.as_bytes()).await.ok();
            stdin.write_all(b"\n").await.ok();
            stdin.flush().await.ok();
        }
    }

    // STDOUT -> Partial/Output accumulation (bounded)
    let tx_out = tx.clone();
    let (done_tx, mut done_rx) = watch::channel(false);
    let out_accum =
        std::sync::Arc::new(tokio::sync::Mutex::new(BytesMut::with_capacity(64 * 1024)));
    if let Some(stdout) = child_stdout.take() {
        let tx_out2 = tx_out.clone();
        let out_accum_cl = out_accum.clone();
        tokio::spawn(async move {
            match stdout_mode {
                StdoutMode::Text => {
                    let mut reader = BufReader::new(stdout).lines();
                    while let Ok(Some(line)) = reader.next_line().await {
                        let _ = tx_out2
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Partial(Partial {
                                    payload: Some(partial::Payload::Tokens(line.clone())),
                                    progress: 0.0,
                                })),
                            })
                            .await;
                        let mut acc = out_accum_cl.lock().await;
                        if acc.len() + line.len() + 1 <= MAX_OUTPUT_BYTES {
                            acc.extend_from_slice(line.as_bytes());
                            acc.extend_from_slice(b"\n");
                        }
                    }
                }
                StdoutMode::Bytes => {
                    let mut reader = BufReader::new(stdout);
                    let mut buf = [0u8; 8192];
                    loop {
                        match reader.read(&mut buf).await {
                            Ok(0) => break,
                            Ok(n) => {
                                let _ = tx_out2
                                    .send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Partial(Partial {
                                            payload: Some(partial::Payload::Chunk(
                                                buf[..n].to_vec(),
                                            )),
                                            progress: 0.0,
                                        })),
                                    })
                                    .await;
                                let mut acc = out_accum_cl.lock().await;
                                if acc.len() + n <= MAX_OUTPUT_BYTES {
                                    acc.extend_from_slice(&buf[..n]);
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
                StdoutMode::Framed => {
                    let mut reader = BufReader::new(stdout).lines();
                    while let Ok(Some(line)) = reader.next_line().await {
                        match parse_framed_line(&line) {
                            Some(FramedEvent::PartialTokens { tokens, progress }) => {
                                let _ = tx_out2
                                    .send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Partial(Partial {
                                            payload: Some(partial::Payload::Tokens(tokens)),
                                            progress,
                                        })),
                                    })
                                    .await;
                            }
                            Some(FramedEvent::Log { level, message }) => {
                                let _ = tx_out2
                                    .send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Log(Log {
                                            level,
                                            message,
                                            fields: Default::default(),
                                        })),
                                    })
                                    .await;
                            }
                            Some(FramedEvent::Output(val)) => {
                                let mut map: HashMap<String, prost_types::Value> = HashMap::new();
                                map.insert("json".into(), json_value_to_prost(&val));
                                let _ = tx_out2
                                    .send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Output(Output {
                                            data: map,
                                        })),
                                    })
                                    .await;
                            }
                            None => {
                                // Unframed: treat as log and also append to accum
                                let _ = tx_out2
                                    .send(WorkerClientMsg {
                                        msg: Some(worker_client_msg::Msg::Log(Log {
                                            level: "info".into(),
                                            message: line.clone(),
                                            fields: Default::default(),
                                        })),
                                    })
                                    .await;
                                let mut acc = out_accum_cl.lock().await;
                                if acc.len() + line.len() + 1 <= MAX_OUTPUT_BYTES {
                                    acc.extend_from_slice(line.as_bytes());
                                    acc.extend_from_slice(b"\n");
                                }
                            }
                        }
                    }
                }
            }
            let _ = done_tx.send(true);
        });
    }

    // Wait for child to exit OR cancellation
    // Wait via oneshot in a separate task to avoid borrowing conflicts
    let (wait_tx, mut wait_rx) =
        tokio::sync::oneshot::channel::<std::io::Result<std::process::ExitStatus>>();
    let pid_opt = child.id();
    tokio::spawn(async move {
        let res = child.wait().await;
        let _ = wait_tx.send(res);
    });
    // Separate kill watcher responding to Cancel (SIGTERM then SIGKILL on Unix)
    if let Some(pid) = pid_opt {
        let mut rx_kill = cancel_rx.clone();
        let grace = cfg.graceful_kill_ms;
        tokio::spawn(async move {
            if rx_kill.changed().await.is_ok() && *rx_kill.borrow() {
                #[cfg(unix)]
                {
                    let _ = unsafe_kill_by_pid(pid as i32, SIGTERM);
                }
                let _ = sleep(Duration::from_millis(grace)).await;
                #[cfg(unix)]
                {
                    let _ = unsafe_kill_by_pid(pid as i32, SIGKILL);
                }
            }
        });
    }
    let mut cancel_rx2 = cancel_rx.clone();
    tokio::select! {
        res = &mut wait_rx => {
            match res {
                Ok(Ok(status)) => {
                    let code = status.code().unwrap_or(-1);
                    if code == 0 {
                        // Successful completion → send Output
                        let mut data: HashMap<String, prost_types::Value> = HashMap::new();
                        data.insert("exit_code".into(), prost_value_i64(0));
                        {
                            let acc = out_accum.lock().await;
                            if !acc.is_empty() { data.insert("text".into(), prost_value_string(String::from_utf8_lossy(&acc).to_string())); }
                        }
                        let _ = tx.send(WorkerClientMsg{ msg: Some(worker_client_msg::Msg::Output(Output { data }))}).await;
                    } else {
                        let _ = tx.send(WorkerClientMsg { msg: Some(worker_client_msg::Msg::Failure(Failure{ error: Some(Error{ r#type: error::ErrorType::ToolFailure as i32, message: format!("exit code {code}"), details: vec![], code: format!("EXIT_{code}") }) })) }).await;
                    }
                }
                Ok(Err(e)) => {
                    let _ = tx.send(WorkerClientMsg { msg: Some(worker_client_msg::Msg::Failure(Failure{ error: Some(Error{ r#type: error::ErrorType::ToolFailure as i32, message: format!("spawn/wait error: {e}"), details: vec![], code: "SPAWN_ERROR".into() }) })) }).await;
                }
                Err(_) => { /* ignore */ }
            }
        }
        _ = cancel_rx2.changed() => {
            // Cancellation requested: try graceful then kill
            if *cancel_rx2.borrow() {
                // Best-effort OS signal on Unix using pid
                let _ = tx.send(WorkerClientMsg { msg: Some(worker_client_msg::Msg::Failure(Failure{ error: Some(Error{ r#type: error::ErrorType::Cancelled as i32, message: "cancelled".into(), details: vec![], code: "CANCELLED".into() }) })) }).await;
            }
        }
    }

    // Let stdout reader finish
    let _ = done_rx.changed().await;

    Ok((None, cancel_tx))
}

fn prost_value_string(s: String) -> prost_types::Value {
    prost_types::Value {
        kind: Some(prost_types::value::Kind::StringValue(s)),
    }
}
fn prost_value_i64(n: i64) -> prost_types::Value {
    prost_types::Value {
        kind: Some(prost_types::value::Kind::NumberValue(n as f64)),
    }
}

fn json_value_to_prost(v: &serde_json::Value) -> prost_types::Value {
    match v {
        serde_json::Value::Null => prost_types::Value { kind: None },
        serde_json::Value::Bool(b) => prost_types::Value {
            kind: Some(prost_types::value::Kind::BoolValue(*b)),
        },
        serde_json::Value::Number(n) => prost_types::Value {
            kind: Some(prost_types::value::Kind::NumberValue(
                n.as_f64().unwrap_or(0.0),
            )),
        },
        serde_json::Value::String(s) => prost_value_string(s.clone()),
        serde_json::Value::Array(arr) => prost_types::Value {
            kind: Some(prost_types::value::Kind::ListValue(
                prost_types::ListValue {
                    values: arr.iter().map(json_value_to_prost).collect(),
                },
            )),
        },
        serde_json::Value::Object(map) => {
            let fields = map
                .iter()
                .map(|(k, v)| (k.clone(), json_value_to_prost(v)))
                .collect();
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StructValue(prost_types::Struct {
                    fields,
                })),
            }
        }
    }
}

fn value_to_string(v: &prost_types::Value) -> Option<String> {
    match &v.kind {
        Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
        Some(prost_types::value::Kind::NumberValue(n)) => Some(n.to_string()),
        Some(prost_types::value::Kind::BoolValue(b)) => Some(b.to_string()),
        _ => None,
    }
}

#[cfg(unix)]
const SIGTERM: i32 = 15;
#[cfg(unix)]
const SIGKILL: i32 = 9;
#[cfg(unix)]
extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

#[cfg(unix)]
fn unsafe_kill_by_pid(pid: i32, sig: i32) -> std::io::Result<()> {
    unsafe {
        let _ = kill(pid, sig);
    }
    Ok(())
}

#[cfg(not(unix))]
fn unsafe_kill_by_pid(_pid: i32, _sig: i32) -> std::io::Result<()> {
    Ok(())
}

fn prost_to_json_value(v: &prost_types::Value) -> serde_json::Value {
    match &v.kind {
        Some(prost_types::value::Kind::StringValue(s)) => serde_json::Value::String(s.clone()),
        Some(prost_types::value::Kind::NumberValue(n)) => serde_json::json!(n),
        Some(prost_types::value::Kind::BoolValue(b)) => serde_json::json!(b),
        Some(prost_types::value::Kind::ListValue(lst)) => {
            serde_json::Value::Array(lst.values.iter().map(prost_to_json_value).collect())
        }
        Some(prost_types::value::Kind::StructValue(obj)) => {
            let mut map = serde_json::Map::new();
            for (k, vv) in obj.fields.iter() {
                map.insert(k.clone(), prost_to_json_value(vv));
            }
            serde_json::Value::Object(map)
        }
        _ => serde_json::Value::Null,
    }
}

fn build_command(
    cfg: &RunnerConfig,
    params: &HashMap<String, prost_types::Value>,
) -> Result<(String, Vec<String>), Box<dyn std::error::Error + Send + Sync>> {
    // Derive script/interpreter if present
    let p = |k: &str| {
        params.get(k).and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
    };
    let script = p("script");
    let interp = p("interp");
    let args_line = p("args").unwrap_or_default();

    // Allowlist
    if let Some(path) = cfg.allowlist_path.as_ref() {
        match std::fs::read_to_string(path) {
            Ok(s) => {
                if let Ok(allow) = serde_json::from_str::<AllowList>(&s) {
                    if let Some(sc) = script.as_ref() {
                        if !allow.scripts.is_empty() && !allow.scripts.iter().any(|v| v == sc) {
                            return Err("script not allowed".into());
                        }
                    }
                    if let Some(ip) = interp.as_ref() {
                        if !allow.commands.is_empty() && !allow.commands.iter().any(|v| v == ip) {
                            return Err("interpreter not allowed".into());
                        }
                    }
                }
            }
            Err(_) => {}
        }
    }

    // Template resolution with injection protection
    let expand = |tpl: &str| -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let mut s = tpl.to_string();
        for (k, v) in params.iter() {
            if let Some(val) = value_to_string(v) {
                // Reject dangerous shell metacharacters
                if val.chars().any(|c| "&|;<>$`\\\"'".contains(c)) {
                    return Err(format!("parameter '{}' contains dangerous characters", k).into());
                }
                let key = format!("{{{{{}}}}}", k);
                s = s.replace(&key, &val);
            }
        }
        Ok(s)
    };

    let cmd: String;
    let mut argv: Vec<String> = vec![];

    if let Some(tpl) = cfg.cmd_template.as_ref() {
        cmd = expand(tpl)?;
        if let Some(arg_tpl) = cfg.args_template.as_ref() {
            let expanded = expand(arg_tpl)?;
            argv.extend(shell_words(&expanded));
        }
    } else if cfg.allow_any_cmd {
        // Unsafe: take from params
        if let Some(ip) = interp.as_ref() {
            cmd = ip.clone();
        } else if let Some(sc) = script.as_ref() {
            cmd = sc.clone();
        } else {
            return Err("missing command".into());
        }
        if interp.is_some() {
            if let Some(sc) = script {
                argv.push(sc);
            }
        }
        if !args_line.is_empty() {
            argv.extend(shell_words(&args_line));
        }
    } else {
        // Safe default: require configured command template
        return Err("no command template configured (set --cmd/--args or allow_any_cmd)".into());
    }

    Ok((cmd, argv))
}

fn shell_words(s: &str) -> Vec<String> {
    // Use shell-words crate for proper quote handling
    shell_words::split(s).unwrap_or_else(|_| vec![s.to_string()])
}

// Parse a framed line: "UTCP:partial|log|output {json}"
#[derive(Debug, PartialEq)]
enum FramedEvent {
    PartialTokens { tokens: String, progress: f32 },
    Log { level: String, message: String },
    Output(serde_json::Value),
}

fn parse_framed_line(line: &str) -> Option<FramedEvent> {
    let caps = FRAMED_RE.captures(line)?;
    let kind = caps.get(1)?.as_str();
    let json = caps.get(2)?.as_str();
    match kind {
        "partial" => {
            let v: serde_json::Value = serde_json::from_str(json).ok()?;
            let tokens = v.get("tokens").and_then(|t| t.as_str())?.to_string();
            let progress = v.get("progress").and_then(|p| p.as_f64()).unwrap_or(0.0) as f32;
            Some(FramedEvent::PartialTokens { tokens, progress })
        }
        "log" => {
            let v: serde_json::Value = serde_json::from_str(json).ok()?;
            let level = v
                .get("level")
                .and_then(|t| t.as_str())
                .unwrap_or("info")
                .to_string();
            let message = v
                .get("message")
                .and_then(|t| t.as_str())
                .unwrap_or("")
                .to_string();
            Some(FramedEvent::Log { level, message })
        }
        "output" => {
            let v: serde_json::Value = serde_json::from_str(json).ok()?;
            Some(FramedEvent::Output(v))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sv(s: &str) -> prost_types::Value {
        prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue(s.to_string())),
        }
    }

    #[test]
    fn test_build_command_template() {
        let cfg = RunnerConfig {
            tool_name: "script.runner.v1".into(),
            instance_id: "inst".into(),
            gateway: "http://127.0.0.1:50051".into(),
            max_concurrency: 1,
            lease_seconds: 60,
            graceful_kill_ms: 500,
            allow_any_cmd: false,
            cmd_template: Some("/usr/bin/php".into()),
            args_template: Some("{{script}} --flag={{flag}}".into()),
            allowlist_path: None,
            stdout_mode: StdoutMode::Text,
            param_mode: ParamMode::Env,
            stdin_mode: StdinMode::Binary,
            execution_mode: ExecutionMode::Continuous,
        };

        let mut params = HashMap::new();
        params.insert("script".into(), sv("/tmp/test.php"));
        params.insert("flag".into(), sv("1"));
        let (cmd, argv) = build_command(&cfg, &params).expect("cmd");
        assert_eq!(cmd, "/usr/bin/php");
        assert_eq!(argv, vec!["/tmp/test.php", "--flag=1"]);
    }

    #[test]
    fn test_build_command_allow_any_cmd() {
        let cfg = RunnerConfig {
            tool_name: "script.runner.v1".into(),
            instance_id: "inst".into(),
            gateway: "http://127.0.0.1:50051".into(),
            max_concurrency: 1,
            lease_seconds: 60,
            graceful_kill_ms: 500,
            allow_any_cmd: true,
            cmd_template: None,
            args_template: None,
            allowlist_path: None,
            stdout_mode: StdoutMode::Text,
            param_mode: ParamMode::Argv,
            stdin_mode: StdinMode::Binary,
            execution_mode: ExecutionMode::Continuous,
        };

        let mut params = HashMap::new();
        params.insert("interp".into(), sv("/usr/bin/python3"));
        params.insert("script".into(), sv("/tmp/test.py"));
        params.insert("args".into(), sv("--foo 1 --bar=baz"));
        let (cmd, argv) = build_command(&cfg, &params).expect("cmd");
        assert_eq!(cmd, "/usr/bin/python3");
        assert_eq!(argv, vec!["/tmp/test.py", "--foo", "1", "--bar=baz"]);
    }

    #[test]
    fn test_parse_framed_partial() {
        let line = "UTCP:partial {\"tokens\":\"hello\",\"progress\":0.5}";
        let ev = parse_framed_line(line).expect("parse");
        assert_eq!(
            ev,
            FramedEvent::PartialTokens {
                tokens: "hello".into(),
                progress: 0.5
            }
        );
    }

    #[test]
    fn test_parse_framed_log() {
        let line = "UTCP:log {\"level\":\"warn\",\"message\":\"oops\"}";
        let ev = parse_framed_line(line).expect("parse");
        assert_eq!(
            ev,
            FramedEvent::Log {
                level: "warn".into(),
                message: "oops".into()
            }
        );
    }

    #[test]
    fn test_parse_framed_output() {
        let line = "UTCP:output {\"res\":42}";
        let ev = parse_framed_line(line).expect("parse");
        match ev {
            FramedEvent::Output(v) => assert_eq!(v["res"], 42),
            _ => panic!("expected output"),
        }
    }
}
