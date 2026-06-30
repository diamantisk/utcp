//! UTCP MCP Client Wrapper
//!
//! Connects to MCP servers via stdio and exposes their tools as UTCP workers.
//!
//! Usage:
//!   MCP_COMMAND="npx" MCP_ARGS="-y,@modelcontextprotocol/server-everything" cargo run --bin utcp_mcp_wrapper

use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::interval;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use prost_types::{value::Kind as ValueKind, Value};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{
    access_policy, error::ErrorType, parameter, tool_capabilities, worker_client_msg,
    worker_server_msg, AccessPolicy, Error, Failure, Heartbeat, Output, Parameter,
    RenewLeaseRequest, Started, ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2,
    WorkerClientMsg, WorkerHello,
};

use futures_util::{SinkExt, StreamExt};
use reqwest::Client as HttpClient;
use rmcp::{
    model::CallToolRequestParam,
    transport::{ConfigureCommandExt, TokioChildProcess},
    ServiceExt,
};
use tokio::process::Command;
// use tokio_stream::StreamExt as _; // not used
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http as ws_http;
use tokio_tungstenite::tungstenite::protocol::Message;
use url::Url;

async fn shutdown_signal() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::signal::ctrl_c().await?;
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
        std::env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| format!("mcp-{}", Uuid::now_v7()));

    // MCP connection configuration
    let mcp_mode = std::env::var("MCP_MODE").unwrap_or_else(|_| "child".to_string()); // child|ws|http|sse
    let mcp_url = std::env::var("MCP_URL").ok();
    let mcp_api_key = std::env::var("MCP_API_KEY").ok();
    let mcp_session_id = std::env::var("MCP_SESSION_ID").ok();
    let mcp_cmd = std::env::var("MCP_COMMAND").unwrap_or_else(|_| "npx".to_string());
    let mcp_args_str = std::env::var("MCP_ARGS")
        .unwrap_or_else(|_| "-y,@modelcontextprotocol/server-everything".to_string());
    let mcp_args: Vec<&str> = mcp_args_str.split(',').map(|s| s.trim()).collect();

    // UTCP worker configuration
    let lease_seconds: u32 = std::env::var("MCP_LEASE_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);
    let max_concurrency: u32 = std::env::var("MCP_MAX_CONCURRENCY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let queue_capacity: u32 = std::env::var("MCP_QUEUE_CAPACITY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(32);

    info!("Starting UTCP MCP Wrapper");
    info!("Gateway: {}", gateway);
    match mcp_mode.as_str() {
        "ws" => {
            if let Some(url) = &mcp_url {
                info!("MCP remote (ws): {}", url);
            } else {
                error!("MCP_MODE=ws but MCP_URL is missing");
                return Err("missing MCP_URL".into());
            }
        }
        _ => info!("MCP child: {} {:?}", mcp_cmd, mcp_args),
    }

    loop {
        info!("Connecting to MCP server and UTCP gateway");
        match run_once(
            &gateway,
            &instance_id,
            &mcp_mode,
            mcp_url.as_deref(),
            mcp_api_key.as_deref(),
            mcp_session_id.as_deref(),
            &mcp_cmd,
            &mcp_args,
            lease_seconds,
            max_concurrency,
            queue_capacity,
        )
        .await
        {
            Ok(()) => {
                info!("Clean shutdown");
                break;
            }
            Err(e) => {
                error!(error=%e, "Failed, retrying in 5s");
            }
        }

        tokio::select! {
            _ = shutdown_signal() => {
                info!("Shutdown signal during retry backoff");
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_once(
    gateway: &str,
    instance_id: &str,
    mcp_mode: &str,
    mcp_url: Option<&str>,
    mcp_api_key: Option<&str>,
    mcp_session_id: Option<&str>,
    mcp_cmd: &str,
    mcp_args: &[&str],
    lease_seconds: u32,
    max_concurrency: u32,
    queue_capacity: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    // 1. Connect to MCP server (child process or remote WS)
    let mcp_service = match mcp_mode {
        // Streamable HTTP (single endpoint: POST JSON; server may respond JSON or text/event-stream)
        "http" | "http-stream" => {
            let base_raw = mcp_url.ok_or("MCP_URL required for http mode")?;
            // Append session_id if provided
            let base = if let Some(sid) = &mcp_session_id {
                if let Ok(mut u) = Url::parse(base_raw) {
                    u.query_pairs_mut().append_pair("session_id", sid);
                    let s: String = u.into();
                    s
                } else if base_raw.contains('?') {
                    format!("{base_raw}&session_id={sid}")
                } else {
                    format!("{base_raw}?session_id={sid}")
                }
            } else {
                base_raw.to_string()
            };
            let http = HttpClient::builder().build()?;

            // Default headers
            let mut default_headers = reqwest::header::HeaderMap::new();
            default_headers.insert(
                reqwest::header::CONTENT_TYPE,
                reqwest::header::HeaderValue::from_static("application/json"),
            );
            default_headers.insert(
                reqwest::header::ACCEPT,
                reqwest::header::HeaderValue::from_static("application/json, text/event-stream"),
            );
            if let Some(key) = mcp_api_key {
                default_headers.insert(
                    reqwest::header::AUTHORIZATION,
                    reqwest::header::HeaderValue::from_str(&format!("Bearer {key}"))?,
                );
            }
            for (k, v) in std::env::vars() {
                if let Some(rest) = k.strip_prefix("MCP_EXTRA_HEADER_") {
                    if !rest.is_empty() {
                        let name = rest.replace('_', "-");
                        default_headers.insert(
                            reqwest::header::HeaderName::from_bytes(name.as_bytes())
                                .unwrap_or(reqwest::header::HeaderName::from_static("x-extra")),
                            reqwest::header::HeaderValue::from_str(&v)
                                .unwrap_or(reqwest::header::HeaderValue::from_static("")),
                        );
                    }
                }
            }

            // HTTP RPC that handles JSON or SSE response bodies
            let base_for_rpc = base.clone();
            let http_rpc = move |id: i64, method: String, params: serde_json::Value| {
                let http = http.clone();
                let url = base_for_rpc.clone();
                let headers = default_headers.clone();
                async move {
                    let body = serde_json::json!({"jsonrpc":"2.0","id": id, "method": method, "params": params});
                    let resp = http.post(&url).headers(headers).json(&body).send().await?;
                    let ctype = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|h| h.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    if ctype.contains("text/event-stream") {
                        // Stream SSE until we receive the matching id result
                        let mut stream = resp.bytes_stream();
                        let mut buf = Vec::new();
                        while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
                            let chunk = chunk?;
                            for b in chunk {
                                if b == b'\n' {
                                    if buf.starts_with(b"data:") {
                                        let data = &buf[5..];
                                        match std::str::from_utf8(data) {
                                            Ok(txt) => {
                                                match serde_json::from_str::<serde_json::Value>(
                                                    txt.trim(),
                                                ) {
                                                    Ok(val) => {
                                                        if val.get("id").and_then(|v| v.as_i64())
                                                            == Some(id)
                                                        {
                                                            if let Some(err) = val.get("error") {
                                                                return Err(format!(
                                                                    "remote MCP error: {err}"
                                                                )
                                                                .into());
                                                            }
                                                            if let Some(res) = val.get("result") {
                                                                return Ok::<
                                                                    serde_json::Value,
                                                                    Box<dyn std::error::Error>,
                                                                >(
                                                                    res.clone()
                                                                );
                                                            }
                                                            return Ok(val);
                                                        }
                                                    }
                                                    Err(e) => {
                                                        warn!(error=%e, payload=%txt, "SSE JSON parse failed")
                                                    }
                                                }
                                            }
                                            Err(e) => warn!(error=%e, "SSE UTF-8 decode failed"),
                                        }
                                    }
                                    buf.clear();
                                } else {
                                    buf.push(b);
                                }
                            }
                        }
                        Err("SSE stream ended without result".into())
                    } else {
                        // Expect JSON body with result/error
                        let val: serde_json::Value = resp.json().await?;
                        if let Some(err) = val.get("error") {
                            return Err(format!("remote MCP error: {err}").into());
                        }
                        if let Some(res) = val.get("result") {
                            return Ok(res.clone());
                        }
                        Ok(val)
                    }
                }
            };

            // Initialize + list tools
            let _ = http_rpc(1, "initialize".to_string(), serde_json::json!({
                "protocolVersion": "2025-03-26",
                "clientInfo": { "name": "utcp-mcp-wrapper", "version": env!("CARGO_PKG_VERSION") },
                "capabilities": {}
            })).await?;
            let tools_val = http_rpc(2, "tools/list".to_string(), serde_json::json!({})).await?;
            let tools = tools_val
                .get("tools")
                .and_then(|t| t.as_array())
                .cloned()
                .unwrap_or_default();

            // Connect to UTCP and register single tool (name+args) with host-derived name
            let channel = Channel::from_shared(gateway.to_string())?
                .connect_timeout(Duration::from_secs(5))
                .tcp_keepalive(Some(Duration::from_secs(30)))
                .http2_keep_alive_interval(Duration::from_secs(20))
                .keep_alive_while_idle(true)
                .keep_alive_timeout(Duration::from_secs(10))
                .connect()
                .await?;
            let mut runtime_client = ToolRuntimeV1Client::new(channel);
            let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
            // Heartbeat
            {
                let tx_hb = tx.clone();
                tokio::spawn(async move {
                    let mut ticker = tokio::time::interval(Duration::from_secs(20));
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

            let mut tool_names: Vec<String> = Vec::new();
            for t in &tools {
                if let Some(n) = t.get("name").and_then(|v| v.as_str()) {
                    tool_names.push(n.to_string());
                }
            }
            let host_label = url::Url::parse(&base)
                .ok()
                .and_then(|u| u.host_str().map(|s| s.to_string()))
                .unwrap_or_else(|| "remote".into());
            let base_host = host_label
                .trim_start_matches("mcp.")
                .trim_start_matches("www.");
            let short = base_host.split('.').next().unwrap_or(base_host).to_string();
            let utcp_tool_name = format!("mcp_{short}");

            let interface = ToolInterface {
                input_params: vec![
                    Parameter {
                        name: "name".into(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "MCP function name".into(),
                        constraints: vec![],
                        default_value: None,
                        example: tool_names.first().cloned().unwrap_or_default(),
                    },
                    Parameter {
                        name: "args".into(),
                        r#type: parameter::Type::Object as i32,
                        required: false,
                        description: "Arguments object for the MCP function".into(),
                        constraints: vec![],
                        default_value: None,
                        example: String::new(),
                    },
                ],
                output_params: vec![],
                examples: vec![],
                error_guides: vec![],
                description: format!("MCP client for {host_label}"),
            };
            let mut metadata = HashMap::new();
            metadata.insert(
                "mcp_functions".into(),
                serde_json::to_string(&tool_names).unwrap_or_default(),
            );
            let tool_info = ToolInfo {
                name: utcp_tool_name,
                version: "1.0.0".into(),
                capabilities: Some(ToolCapabilities {
                    supports_streaming: false,
                    supports_cancellation: true,
                    supports_batch: false,
                    stateful: false,
                    requires_auth: false,
                    max_batch_size: 0,
                    max_concurrency,
                    queue_capacity,
                    drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                    priority_support: false,
                }),
                interface: Some(interface),
                metadata,
                tags: vec!["mcp".into(), "transport:http".into()],
                safety_tags: vec![],
                cost_model: None,
                provider: "mcp".into(),
                access: Some(AccessPolicy {
                    visibility: access_policy::Visibility::Public as i32,
                    allow_tenants: vec![],
                    required_keys: vec![],
                }),
                metadata_v2: Some(ToolMetadataV2 {
                    categories: vec!["mcp".into(), "integration".into()],
                    keywords: vec!["mcp".into(), "http".into(), "tool".into()],
                    use_cases: vec!["Access MCP tools via HTTP".into()],
                    invocation_count: 0,
                    avg_success_rate: 0.0,
                    last_used: None,
                }),
            };
            let hello = WorkerClientMsg {
                msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
                    tool: Some(tool_info),
                    instance_id: instance_id.to_string(),
                    max_concurrency,
                    lease_seconds,
                    endpoint_hint: String::new(),
                })),
            };
            tx.send(hello).await.ok();

            // Start Work stream and serve Assign by calling http_rpc("tools/call")
            let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
            let mut inbound = runtime_client.work(outbound).await?.into_inner();
            let next_id = std::sync::Arc::new(tokio::sync::Mutex::new(3i64));
            while let Some(msg) = inbound.message().await? {
                if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
                    let start = assign.start.ok_or("missing start")?;
                    let mcp_tool = start
                        .parameters
                        .get("name")
                        .and_then(|v| match &v.kind {
                            Some(ValueKind::StringValue(s)) => Some(s.as_str()),
                            _ => None,
                        })
                        .ok_or("missing 'name'")?;
                    // Started
                    tx.send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await
                    .ok();
                    // Build args
                    let mut args = serde_json::Map::new();
                    if let Some(arg_val) = start.parameters.get("args") {
                        if let Some(prost_types::value::Kind::StructValue(st)) = &arg_val.kind {
                            for (k, v) in &st.fields {
                                let json_val = match v.kind.as_ref() {
                                    Some(ValueKind::StringValue(s)) => {
                                        serde_json::Value::String(s.clone())
                                    }
                                    Some(ValueKind::NumberValue(n)) => serde_json::json!(n),
                                    Some(ValueKind::BoolValue(b)) => serde_json::Value::Bool(*b),
                                    _ => serde_json::Value::Null,
                                };
                                args.insert(k.clone(), json_val);
                            }
                        }
                    }
                    // Call over HTTP streamable transport
                    let id = {
                        let mut g = next_id.lock().await;
                        let id = *g;
                        *g += 1;
                        id
                    };
                    let res = http_rpc(id, "tools/call".to_string(), serde_json::json!({"name": mcp_tool, "arguments": if args.is_empty() { serde_json::Value::Null } else { serde_json::Value::Object(args) }})).await;
                    match res {
                        Ok(val) => {
                            let mut out_text = String::new();
                            if let Some(arr) = val.get("content").and_then(|v| v.as_array()) {
                                for c in arr {
                                    if let Some(t) = c.get("text").and_then(|t| t.as_str()) {
                                        out_text.push_str(t);
                                        out_text.push('\n');
                                    }
                                }
                            }
                            if out_text.is_empty() {
                                out_text = val.to_string();
                            }
                            let mut data = HashMap::new();
                            data.insert(
                                "result".into(),
                                Value {
                                    kind: Some(ValueKind::StringValue(
                                        out_text.trim_end().to_string(),
                                    )),
                                },
                            );
                            tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Output(Output { data })),
                            })
                            .await
                            .ok();
                        }
                        Err(e) => {
                            tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: ErrorType::ToolFailure as i32,
                                        message: format!("MCP error: {e}"),
                                        details: vec![],
                                        code: String::new(),
                                    }),
                                })),
                            })
                            .await
                            .ok();
                        }
                    }
                }
            }
            return Ok(());
        }
        "sse" => {
            let base = mcp_url.ok_or("MCP_URL required for sse mode")?;
            let sse_url = format!("{}/sse", base.trim_end_matches('/'));
            let msg_url = format!("{}/messages", base.trim_end_matches('/'));
            let http = HttpClient::builder().build()?;

            // Build auth headers for POST
            let mut default_headers = reqwest::header::HeaderMap::new();
            if let Some(key) = mcp_api_key {
                default_headers.insert(
                    reqwest::header::AUTHORIZATION,
                    reqwest::header::HeaderValue::from_str(&format!("Bearer {key}"))?,
                );
            }
            for (k, v) in std::env::vars() {
                if let Some(rest) = k.strip_prefix("MCP_EXTRA_HEADER_") {
                    if !rest.is_empty() {
                        let name = rest.replace('_', "-");
                        default_headers.insert(
                            reqwest::header::HeaderName::from_bytes(name.as_bytes())
                                .unwrap_or(reqwest::header::HeaderName::from_static("x-extra")),
                            reqwest::header::HeaderValue::from_str(&v)
                                .unwrap_or(reqwest::header::HeaderValue::from_static("")),
                        );
                    }
                }
            }

            // Pending map for matching responses by id
            let pending: std::sync::Arc<
                tokio::sync::Mutex<
                    std::collections::HashMap<i64, tokio::sync::oneshot::Sender<serde_json::Value>>,
                >,
            > = Default::default();

            // Spawn SSE reader
            let http_clone = http.clone();
            let headers_clone = default_headers.clone();
            let pending_clone = pending.clone();
            tokio::spawn(async move {
                let res = http_clone
                    .get(&sse_url)
                    .headers(headers_clone)
                    .header(reqwest::header::ACCEPT, "text/event-stream")
                    .send()
                    .await;
                let Ok(resp) = res else {
                    error!("SSE connection failed");
                    return;
                };
                let mut stream = resp.bytes_stream();
                let mut buf = Vec::new();
                while let Some(item) = futures_util::StreamExt::next(&mut stream).await {
                    if let Ok(chunk) = item {
                        for b in chunk {
                            if b == b'\n' {
                                // end of line
                                if buf.is_empty() {
                                    continue;
                                }
                                if buf.starts_with(b"data:") {
                                    let data = &buf[5..].to_vec();
                                    match String::from_utf8(data.clone()) {
                                        Ok(txt) => {
                                            match serde_json::from_str::<serde_json::Value>(
                                                txt.trim(),
                                            ) {
                                                Ok(val) => {
                                                    if let Some(id) =
                                                        val.get("id").and_then(|v| v.as_i64())
                                                    {
                                                        if let Some(tx) =
                                                            pending_clone.lock().await.remove(&id)
                                                        {
                                                            let _ = tx.send(
                                                                val.get("result")
                                                                    .cloned()
                                                                    .unwrap_or(val.clone()),
                                                            );
                                                        }
                                                    }
                                                }
                                                Err(e) => {
                                                    warn!(error=%e, payload=%txt, "SSE mode: JSON parse failed")
                                                }
                                            }
                                        }
                                        Err(e) => warn!(error=%e, "SSE mode: UTF-8 decode failed"),
                                    }
                                }
                                buf.clear();
                            } else {
                                buf.push(b);
                            }
                        }
                    } else {
                        break;
                    }
                }
            });

            // RPC function via POST + waiting on SSE
            let rpc = move |id: i64, method: String, params: serde_json::Value| {
                let http = http.clone();
                let msg_url = msg_url.clone();
                let headers = default_headers.clone();
                let pending = pending.clone();
                async move {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    pending.lock().await.insert(id, tx);
                    let body = serde_json::json!({"jsonrpc":"2.0","id": id, "method": method, "params": params});
                    let res = http
                        .post(&msg_url)
                        .headers(headers)
                        .json(&body)
                        .send()
                        .await?;
                    if !res.status().is_success() {
                        return Err(format!("HTTP error: {}", res.status()).into());
                    }
                    let val = rx.await.map_err(|_| "SSE channel closed")?;
                    Ok::<serde_json::Value, Box<dyn std::error::Error>>(val)
                }
            };

            // Initialize
            let mut next_id: i64 = 1;
            let _ = rpc(
                next_id,
                "initialize".to_string(),
                serde_json::json!({"capabilities": {}}),
            )
            .await?;
            next_id += 1;

            // List tools
            let tools_val = rpc(next_id, "tools/list".to_string(), serde_json::json!({})).await?;
            next_id += 1;
            let tools = tools_val
                .get("tools")
                .and_then(|t| t.as_array())
                .cloned()
                .unwrap_or_default();

            // Connect to UTCP and register a single tool (name+args)
            let channel = Channel::from_shared(gateway.to_string())?
                .connect_timeout(Duration::from_secs(5))
                .tcp_keepalive(Some(Duration::from_secs(30)))
                .http2_keep_alive_interval(Duration::from_secs(20))
                .keep_alive_while_idle(true)
                .keep_alive_timeout(Duration::from_secs(10))
                .connect()
                .await?;
            let mut runtime_client = ToolRuntimeV1Client::new(channel.clone());
            let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
            let mut tool_names: Vec<String> = Vec::new();
            for t in &tools {
                if let Some(n) = t.get("name").and_then(|v| v.as_str()) {
                    tool_names.push(n.to_string());
                }
            }
            let host = url::Url::parse(base)
                .ok()
                .and_then(|u| u.host_str().map(|s| s.to_string()))
                .unwrap_or_else(|| "remote".into());
            let base = host.trim_start_matches("mcp.").trim_start_matches("www.");
            let short = base.split('.').next().unwrap_or(base).to_string();
            let utcp_tool_name = format!("mcp_{short}");
            let interface = ToolInterface {
                input_params: vec![
                    Parameter {
                        name: "name".into(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "MCP function name".into(),
                        constraints: vec![],
                        default_value: None,
                        example: tool_names.first().cloned().unwrap_or_default(),
                    },
                    Parameter {
                        name: "args".into(),
                        r#type: parameter::Type::Object as i32,
                        required: false,
                        description: "Arguments object for the MCP function".into(),
                        constraints: vec![],
                        default_value: None,
                        example: String::new(),
                    },
                ],
                output_params: vec![],
                examples: vec![],
                error_guides: vec![],
                description: format!("MCP client for {host}"),
            };
            let mut metadata = HashMap::new();
            metadata.insert(
                "mcp_functions".into(),
                serde_json::to_string(&tool_names).unwrap_or_default(),
            );
            let tool_info = ToolInfo {
                name: utcp_tool_name,
                version: "1.0.0".into(),
                capabilities: Some(ToolCapabilities {
                    supports_streaming: false,
                    supports_cancellation: true,
                    supports_batch: false,
                    stateful: false,
                    requires_auth: false,
                    max_batch_size: 0,
                    max_concurrency,
                    queue_capacity,
                    drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                    priority_support: false,
                }),
                interface: Some(interface),
                metadata,
                tags: vec!["mcp".into(), "transport:sse".into()],
                safety_tags: vec![],
                cost_model: None,
                provider: "mcp".into(),
                access: Some(AccessPolicy {
                    visibility: access_policy::Visibility::Public as i32,
                    allow_tenants: vec![],
                    required_keys: vec![],
                }),
                metadata_v2: Some(ToolMetadataV2 {
                    categories: vec!["mcp".into(), "integration".into()],
                    keywords: vec!["mcp".into(), "sse".into(), "tool".into()],
                    use_cases: vec!["Access MCP tools via SSE".into()],
                    invocation_count: 0,
                    avg_success_rate: 0.0,
                    last_used: None,
                }),
            };
            let hello = WorkerClientMsg {
                msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
                    tool: Some(tool_info),
                    instance_id: instance_id.to_string(),
                    max_concurrency,
                    lease_seconds,
                    endpoint_hint: String::new(),
                })),
            };
            tx.send(hello).await.ok();
            // Start Work stream
            let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
            let mut inbound = runtime_client.work(outbound).await?.into_inner();
            while let Some(msg) = inbound.message().await? {
                if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
                    let start = assign.start.ok_or("missing start")?;
                    // Extract name + args
                    let mcp_tool = start
                        .parameters
                        .get("name")
                        .and_then(|v| match &v.kind {
                            Some(ValueKind::StringValue(s)) => Some(s.as_str()),
                            _ => None,
                        })
                        .ok_or("missing 'name'")?;
                    let mut args = serde_json::Map::new();
                    if let Some(arg_val) = start.parameters.get("args") {
                        if let Some(prost_types::value::Kind::StructValue(st)) = &arg_val.kind {
                            for (k, v) in &st.fields {
                                let json_val = match v.kind.as_ref() {
                                    Some(ValueKind::StringValue(s)) => {
                                        serde_json::Value::String(s.clone())
                                    }
                                    Some(ValueKind::NumberValue(n)) => serde_json::json!(n),
                                    Some(ValueKind::BoolValue(b)) => serde_json::Value::Bool(*b),
                                    _ => serde_json::Value::Null,
                                };
                                args.insert(k.clone(), json_val);
                            }
                        }
                    }
                    // Start
                    tx.send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await
                    .ok();
                    // Call
                    let res = rpc(next_id, "tools/call".to_string(), serde_json::json!({"name": mcp_tool, "arguments": if args.is_empty() { serde_json::Value::Null } else { serde_json::Value::Object(args) }})).await;
                    next_id += 1;
                    match res {
                        Ok(val) => {
                            let mut out_text = String::new();
                            if let Some(arr) = val.get("content").and_then(|v| v.as_array()) {
                                for c in arr {
                                    if let Some(t) = c.get("text").and_then(|t| t.as_str()) {
                                        out_text.push_str(t);
                                        out_text.push('\n');
                                    }
                                }
                            }
                            if out_text.is_empty() {
                                out_text = val.to_string();
                            }
                            let mut data = HashMap::new();
                            data.insert(
                                "result".into(),
                                Value {
                                    kind: Some(ValueKind::StringValue(
                                        out_text.trim_end().to_string(),
                                    )),
                                },
                            );
                            tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Output(Output { data })),
                            })
                            .await
                            .ok();
                        }
                        Err(e) => {
                            tx.send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: ErrorType::ToolFailure as i32,
                                        message: format!("MCP error: {e}"),
                                        details: vec![],
                                        code: String::new(),
                                    }),
                                })),
                            })
                            .await
                            .ok();
                        }
                    }
                }
            }
            return Ok(());
        }
        "ws" => {
            let url_raw = mcp_url.ok_or("MCP_URL required for ws mode")?;
            let url = if let Some(sid) = &mcp_session_id {
                if let Ok(mut u) = Url::parse(url_raw) {
                    u.query_pairs_mut().append_pair("session_id", sid);
                    let s: String = u.into();
                    s
                } else if url_raw.contains('?') {
                    format!("{url_raw}&session_id={sid}")
                } else {
                    format!("{url_raw}?session_id={sid}")
                }
            } else {
                url_raw.to_string()
            };
            // Build WS request with headers
            let mut req = url.into_client_request()?;
            if let Some(key) = mcp_api_key {
                req.headers_mut().insert(
                    ws_http::header::AUTHORIZATION,
                    ws_http::HeaderValue::from_str(&format!("Bearer {key}"))?,
                );
            }
            for (k, v) in std::env::vars() {
                if let Some(rest) = k.strip_prefix("MCP_EXTRA_HEADER_") {
                    if !rest.is_empty() {
                        let name = rest.replace('_', "-");
                        let hname = ws_http::HeaderName::from_bytes(name.as_bytes())
                            .unwrap_or(ws_http::header::HeaderName::from_static("x-extra"));
                        let hval = ws_http::HeaderValue::from_str(&v)
                            .unwrap_or(ws_http::HeaderValue::from_static(""));
                        req.headers_mut().insert(hname, hval);
                    }
                }
            }

            // Establish websocket and perform a minimal MCP handshake (initialize)
            let (ws_stream, _resp) = connect_async(req.clone()).await?;
            let (mut ws_write, mut ws_read) = ws_stream.split();

            // initialize
            let mut next_id: i64 = 1;
            let init = serde_json::json!({
                "jsonrpc": "2.0",
                "id": next_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "clientInfo": { "name": "utcp-mcp-wrapper", "version": env!("CARGO_PKG_VERSION") },
                    "capabilities": {}
                }
            });
            next_id += 1;
            ws_write.send(Message::Text(init.to_string())).await?;
            // await initialize result (ignore contents)
            while let Some(msg) = futures_util::StreamExt::next(&mut ws_read).await {
                let msg = msg?;
                if let Message::Text(txt) = msg {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                        if val.get("id").and_then(|v| v.as_i64()) == Some(1) {
                            break;
                        }
                    }
                }
            }

            // Shared writer/reader
            let ws_write = std::sync::Arc::new(tokio::sync::Mutex::new(ws_write));
            let ws_read = std::sync::Arc::new(tokio::sync::Mutex::new(ws_read));

            // Helper to send a JSON-RPC request and await single response by id
            async fn ws_rpc<W, R>(
                ws_write: &std::sync::Arc<tokio::sync::Mutex<W>>,
                ws_read: &std::sync::Arc<tokio::sync::Mutex<R>>,
                id: i64,
                method: &str,
                params: serde_json::Value,
            ) -> Result<serde_json::Value, Box<dyn std::error::Error>>
            where
                W: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
                    + Unpin,
                R: futures_util::Stream<
                        Item = Result<Message, tokio_tungstenite::tungstenite::Error>,
                    > + Unpin,
            {
                let req = serde_json::json!({"jsonrpc":"2.0","id": id, "method": method, "params": params});
                {
                    let mut w = ws_write.lock().await;
                    w.send(Message::Text(req.to_string())).await?;
                }
                loop {
                    let msg_opt = {
                        let mut r = ws_read.lock().await;
                        futures_util::StreamExt::next(&mut *r).await
                    };
                    if let Some(msg) = msg_opt {
                        let msg = msg?;
                        if let Message::Text(txt) = msg {
                            let val: serde_json::Value = serde_json::from_str(&txt)?;
                            if val.get("id").and_then(|v| v.as_i64()) == Some(id) {
                                if let Some(err) = val.get("error") {
                                    return Err(format!("remote MCP error: {err}").into());
                                }
                                if let Some(res) = val.get("result") {
                                    return Ok(res.clone());
                                }
                                return Ok(val);
                            }
                        }
                    } else {
                        return Err("websocket closed".into());
                    }
                }
            }

            // 2. List tools via WS
            let tools_val = ws_rpc(
                &ws_write,
                &ws_read,
                next_id,
                "tools/list",
                serde_json::json!({}),
            )
            .await?;
            let mut next_id = next_id + 1;
            let tools = tools_val
                .get("tools")
                .and_then(|t| t.as_array())
                .cloned()
                .unwrap_or_default();

            // 3. Connect to UTCP gateway and open Work stream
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
            let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
            let tx_out = tx.clone();

            // Heartbeat + RenewLease tasks
            {
                let mut hb_stop = tokio::sync::watch::channel(false).1; // dummy watcher; we won't signal stop here
                let hb_tx = tx_out.clone();
                tokio::spawn(async move {
                    let mut ticker = tokio::time::interval(Duration::from_secs(20));
                    loop {
                        tokio::select! {
                            _ = hb_stop.changed() => { if *hb_stop.borrow() { break; } }
                            _ = ticker.tick() => {
                                let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
                                if hb_tx.send(WorkerClientMsg{ msg: Some(worker_client_msg::Msg::Hb(Heartbeat { at_millis: ms })) }).await.is_err() { break; }
                            }
                        }
                    }
                });
            }
            {
                let mut renew_stop = tokio::sync::watch::channel(false).1;
                let mut admin = UtcpServiceV1Client::new(admin_channel.clone());
                let inst = instance_id.to_string();
                tokio::spawn(async move {
                    let mut ticker = tokio::time::interval(Duration::from_secs(45));
                    loop {
                        tokio::select! {
                            _ = renew_stop.changed() => { if *renew_stop.borrow() { break; } }
                            _ = ticker.tick() => {
                                let _ = admin.renew_lease(RenewLeaseRequest{ instance_id: inst.clone(), lease_seconds }).await;
                            }
                        }
                    }
                });
            }

            // Register single UTCP tool with name+args interface; name derived from host
            let mut tool_names: Vec<String> = Vec::new();
            for t in &tools {
                if let Some(n) = t.get("name").and_then(|v| v.as_str()) {
                    tool_names.push(n.to_string());
                }
            }
            let host = req.uri().host().unwrap_or("remote");
            let base = host.trim_start_matches("mcp.").trim_start_matches("www.");
            let short = base.split('.').next().unwrap_or(base).to_string();
            let utcp_tool_name = format!("mcp_{short}");
            let interface = ToolInterface {
                input_params: vec![
                    Parameter {
                        name: "name".into(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "MCP function name".into(),
                        constraints: vec![],
                        default_value: None,
                        example: tool_names.first().cloned().unwrap_or_default(),
                    },
                    Parameter {
                        name: "args".into(),
                        r#type: parameter::Type::Object as i32,
                        required: false,
                        description: "Arguments object for the MCP function".into(),
                        constraints: vec![],
                        default_value: None,
                        example: String::new(),
                    },
                ],
                output_params: vec![],
                examples: vec![],
                error_guides: vec![],
                description: format!("MCP client for {host}"),
            };
            let mut metadata = HashMap::new();
            metadata.insert(
                "mcp_functions".into(),
                serde_json::to_string(&tool_names).unwrap_or_default(),
            );
            let tool_info = ToolInfo {
                name: utcp_tool_name,
                version: "1.0.0".into(),
                capabilities: Some(ToolCapabilities {
                    supports_streaming: false,
                    supports_cancellation: true,
                    supports_batch: false,
                    stateful: false,
                    requires_auth: false,
                    max_batch_size: 0,
                    max_concurrency,
                    queue_capacity,
                    drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                    priority_support: false,
                }),
                interface: Some(interface),
                metadata,
                tags: vec!["mcp".into(), "transport:ws".into()],
                safety_tags: vec![],
                cost_model: None,
                provider: "mcp".into(),
                access: Some(AccessPolicy {
                    visibility: access_policy::Visibility::Public as i32,
                    allow_tenants: vec![],
                    required_keys: vec![],
                }),
                metadata_v2: Some(ToolMetadataV2 {
                    categories: vec!["mcp".into(), "integration".into()],
                    keywords: vec!["mcp".into(), "websocket".into(), "tool".into()],
                    use_cases: vec!["Access MCP tools via WebSocket".into()],
                    invocation_count: 0,
                    avg_success_rate: 0.0,
                    last_used: None,
                }),
            };
            let hello_msg = WorkerClientMsg {
                msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
                    tool: Some(tool_info),
                    instance_id: instance_id.to_string(),
                    max_concurrency,
                    lease_seconds,
                    endpoint_hint: String::new(),
                })),
            };
            if tx.send(hello_msg).await.is_err() {
                return Err("failed to enqueue hello".into());
            }

            // Start Work stream
            let outbound = ReceiverStream::new(rx);
            let resp = runtime_client.work(outbound).await?;
            let mut inbound = resp.into_inner();

            // Handle assignments: call remote MCP via ws and forward outputs
            while let Some(msg) = inbound.message().await? {
                if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
                    let start = assign.start.ok_or("missing start")?;
                    // Extract name + args
                    let mcp_tool = start
                        .parameters
                        .get("name")
                        .and_then(|v| match &v.kind {
                            Some(ValueKind::StringValue(s)) => Some(s.as_str()),
                            _ => None,
                        })
                        .ok_or("missing 'name'")?;
                    let mut args_map = serde_json::Map::new();
                    if let Some(arg_val) = start.parameters.get("args") {
                        if let Some(prost_types::value::Kind::StructValue(st)) = &arg_val.kind {
                            for (k, v) in &st.fields {
                                let json_val = match v.kind.as_ref() {
                                    Some(ValueKind::StringValue(s)) => {
                                        serde_json::Value::String(s.clone())
                                    }
                                    Some(ValueKind::NumberValue(n)) => serde_json::json!(n),
                                    Some(ValueKind::BoolValue(b)) => serde_json::Value::Bool(*b),
                                    _ => serde_json::Value::Null,
                                };
                                args_map.insert(k.clone(), json_val);
                            }
                        }
                    }

                    // Send Started
                    tx_out
                        .send(WorkerClientMsg {
                            msg: Some(worker_client_msg::Msg::Started(Started {
                                invocation_id: assign.invocation_id.clone(),
                                session_id: start.session_id.clone(),
                            })),
                        })
                        .await
                        .ok();

                    // Call tools/call
                    let params = serde_json::json!({"name": mcp_tool, "arguments": if args_map.is_empty() { serde_json::Value::Null } else { serde_json::Value::Object(args_map) }});
                    let result = ws_rpc(&ws_write, &ws_read, next_id, "tools/call", params).await;
                    next_id += 1;
                    match result {
                        Ok(val) => {
                            let mut out_text = String::new();
                            if let Some(arr) = val.get("content").and_then(|v| v.as_array()) {
                                for c in arr {
                                    if let Some(t) = c.get("text").and_then(|t| t.as_str()) {
                                        out_text.push_str(t);
                                        out_text.push('\n');
                                    }
                                }
                            }
                            if out_text.is_empty() {
                                out_text = val.to_string();
                            }
                            let mut data = HashMap::new();
                            data.insert(
                                "result".into(),
                                Value {
                                    kind: Some(ValueKind::StringValue(
                                        out_text.trim_end().to_string(),
                                    )),
                                },
                            );
                            tx_out
                                .send(WorkerClientMsg {
                                    msg: Some(worker_client_msg::Msg::Output(Output { data })),
                                })
                                .await
                                .ok();
                        }
                        Err(e) => {
                            error!(error=%e.to_string(), "remote mcp call failed");
                            tx_out
                                .send(WorkerClientMsg {
                                    msg: Some(worker_client_msg::Msg::Failure(Failure {
                                        error: Some(Error {
                                            r#type: ErrorType::ToolFailure as i32,
                                            message: format!("MCP error: {e}"),
                                            details: vec![],
                                            code: String::new(),
                                        }),
                                    })),
                                })
                                .await
                                .ok();
                        }
                    }
                }
            }

            return Ok(());
        }
        _ => {
            info!("Spawning MCP server: {} {:?}", mcp_cmd, mcp_args);
            let mut cmd_builder = Command::new(mcp_cmd);
            for arg in mcp_args {
                cmd_builder.arg(arg);
            }
            ().serve(TokioChildProcess::new(cmd_builder.configure(|_cmd| {}))?)
                .await?
        }
    };

    info!("Connected to MCP server");

    // 2. Get server info
    let server_info = mcp_service.peer_info();
    info!("MCP Server: {:?}", server_info);

    // 3. List available tools
    let tools_result = mcp_service.list_tools(Default::default()).await?;
    info!("Found {} MCP tools", tools_result.tools.len());

    if tools_result.tools.is_empty() {
        warn!("No MCP tools found");
        return Ok(());
    }

    // 4. Connect to UTCP gateway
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
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let tx_out = tx.clone();

    // Background tasks cancellation
    let (stop_tx, stop_rx) = watch::channel(false);

    // Heartbeat task
    {
        let mut hb_stop = stop_rx.clone();
        let hb_tx = tx_out.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(20));
            loop {
                tokio::select! {
                    _ = hb_stop.changed() => { if *hb_stop.borrow() { break; } }
                    _ = ticker.tick() => {
                        let ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64;
                        if hb_tx.send(WorkerClientMsg {
                            msg: Some(worker_client_msg::Msg::Hb(Heartbeat { at_millis: ms }))
                        }).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }

    // RenewLease task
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
                        match admin.renew_lease(RenewLeaseRequest {
                            instance_id: inst.clone(),
                            lease_seconds,
                        }).await {
                            Ok(_) => debug!("Lease renewed"),
                            Err(e) => warn!(error=%e, "renew_lease failed"),
                        }
                    }
                }
            }
        });
    }

    // 5. Register a single UTCP tool for the MCP client (functions exposed via parameters)
    let mut tool_names: Vec<String> = Vec::new();
    for t in &tools_result.tools {
        tool_names.push(t.name.to_string());
    }

    let interface = ToolInterface {
        input_params: vec![
            Parameter {
                name: "name".into(),
                r#type: parameter::Type::String as i32,
                required: true,
                description: "MCP function name".into(),
                constraints: vec![],
                default_value: None,
                example: tool_names.first().cloned().unwrap_or_default(),
            },
            Parameter {
                name: "args".into(),
                r#type: parameter::Type::Object as i32,
                required: false,
                description: "Arguments object for the MCP function".into(),
                constraints: vec![],
                default_value: None,
                example: String::new(),
            },
        ],
        output_params: vec![],
        examples: vec![],
        error_guides: vec![],
        description: "Generic MCP client tool; call remote functions via {name, args}".into(),
    };

    let mut metadata = HashMap::new();
    metadata.insert(
        "mcp_functions".into(),
        serde_json::to_string(&tool_names).unwrap_or_default(),
    );

    let tool_info = ToolInfo {
        name: "mcp_local".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: true,
            supports_batch: false,
            stateful: false,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency,
            queue_capacity,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: false,
        }),
        interface: Some(interface),
        metadata,
        tags: vec!["mcp".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "mcp".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["mcp".into(), "integration".into()],
            keywords: vec!["mcp".into(), "stdio".into(), "local".into(), "tool".into()],
            use_cases: vec![
                "Access MCP tools via stdio".into(),
                "Run local MCP servers".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
    };

    let hello_msg = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info),
            instance_id: instance_id.to_string(),
            max_concurrency,
            lease_seconds,
            endpoint_hint: String::new(),
        })),
    };
    tx.send(hello_msg).await?;

    // 6. Start Work stream
    let outbound = ReceiverStream::new(rx);
    let work_fut = runtime_client.work(outbound);
    let work_res = tokio::time::timeout(Duration::from_secs(20), work_fut).await??;
    let mut inbound = work_res.into_inner();

    info!("Work stream established, listening for assignments");

    // 7. Handle assignments
    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(worker_server_msg::Msg::Assign(assign)) => {
                let start = assign.start.ok_or("missing start")?;
                // Expect parameters: name (string), args (object)
                let mcp_tool_name = start
                    .parameters
                    .get("name")
                    .and_then(|v| match &v.kind {
                        Some(ValueKind::StringValue(s)) => Some(s.as_str()),
                        _ => None,
                    })
                    .ok_or("missing 'name' parameter")?;

                info!("Assignment for MCP client tool");

                // Send Started
                tx_out
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: assign.invocation_id.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await?;

                // Extract args object if provided
                let mut args_map = serde_json::Map::new();
                if let Some(arg_val) = start.parameters.get("args") {
                    if let Some(prost_types::value::Kind::StructValue(st)) = &arg_val.kind {
                        for (k, v) in &st.fields {
                            // simple conversion for strings/numbers/bools
                            let json_val = match v.kind.as_ref() {
                                Some(ValueKind::StringValue(s)) => {
                                    serde_json::Value::String(s.clone())
                                }
                                Some(ValueKind::NumberValue(n)) => serde_json::json!(n),
                                Some(ValueKind::BoolValue(b)) => serde_json::Value::Bool(*b),
                                _ => serde_json::Value::Null,
                            };
                            args_map.insert(k.clone(), json_val);
                        }
                    }
                }

                // Call MCP tool
                let call_result = mcp_service
                    .call_tool(CallToolRequestParam {
                        name: mcp_tool_name.to_string().into(),
                        arguments: if args_map.is_empty() {
                            None
                        } else {
                            Some(args_map)
                        },
                    })
                    .await;

                match call_result {
                    Ok(result) => {
                        // Extract text from MCP result
                        let result_text = result
                            .content
                            .iter()
                            .filter_map(|c| c.raw.as_text().map(|text| text.text.clone()))
                            .collect::<Vec<_>>()
                            .join("\n");

                        let mut output_data = HashMap::new();
                        output_data.insert(
                            "result".to_string(),
                            Value {
                                kind: Some(ValueKind::StringValue(result_text)),
                            },
                        );

                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Output(Output {
                                    data: output_data,
                                })),
                            })
                            .await?;
                    }
                    Err(e) => {
                        error!(error=%e, "MCP tool call failed");
                        tx_out
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: ErrorType::ToolFailure as i32,
                                        message: format!("MCP error: {e}"),
                                        details: vec![],
                                        code: String::new(),
                                    }),
                                })),
                            })
                            .await?;
                    }
                }
            }
            Some(worker_server_msg::Msg::Cancel(c)) => {
                warn!(reason=%c.reason, "Cancel received");
            }
            _ => {}
        }
    }

    let _ = stop_tx.send(true);
    info!("Disconnected");
    Ok(())
}
