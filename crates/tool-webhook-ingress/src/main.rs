use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use prost_types::value::Kind as ValueKind;
use prost_types::Value;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use uuid::Uuid;

use lazy_static::lazy_static;
use prometheus::{register_int_counter_vec, IntCounterVec};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::*;

// Security imports
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

fn env_bool(key: &str) -> bool {
    std::env::var(key)
        .map(|s| s == "1" || s.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(default)
}

// no dedup hash at ingress; scripts or downstream should decide

fn json_to_prost_value(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value {
            kind: Some(ValueKind::NullValue(0)),
        },
        serde_json::Value::Bool(b) => Value {
            kind: Some(ValueKind::BoolValue(*b)),
        },
        serde_json::Value::Number(n) => Value {
            kind: Some(ValueKind::NumberValue(n.as_f64().unwrap_or(0.0))),
        },
        serde_json::Value::String(s) => Value {
            kind: Some(ValueKind::StringValue(s.clone())),
        },
        serde_json::Value::Array(arr) => {
            let values = arr.iter().map(json_to_prost_value).collect();
            Value {
                kind: Some(ValueKind::ListValue(prost_types::ListValue { values })),
            }
        }
        serde_json::Value::Object(obj) => {
            let fields = obj
                .iter()
                .map(|(k, v)| (k.clone(), json_to_prost_value(v)))
                .collect();
            Value {
                kind: Some(ValueKind::StructValue(prost_types::Struct { fields })),
            }
        }
    }
}

async fn run_work_stream(
    gateway: String,
    instance_id: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let channel = Channel::from_shared(gateway.clone())?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let mut client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);
    let outbound = ReceiverStream::new(rx);

    // Advertise webhook_ingress.v1
    let tool_info = ToolInfo {
        name: "webhook_ingress.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            supports_batch: false,
            stateful: true,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: 1,
            queue_capacity: 32,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: false,
        }),
        interface: Some(ToolInterface {
            input_params: vec![],
            output_params: vec![],
            examples: vec![],
            error_guides: vec![],
            description: "Ingress tool for inbound webhooks".into(),
        }),
        metadata: Default::default(),
        tags: vec!["ingress".into(), "webhook".into()],
        safety_tags: vec![],
        cost_model: None,
        provider: "builtin".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: None,
    };

    // Enqueue Hello first
    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info),
            instance_id: instance_id.clone(),
            max_concurrency: 1,
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };
    tx.send(hello).await.ok();

    let mut inbound = client.work(outbound).await?.into_inner();

    // Minimal assignment handling: report basic status
    while let Some(msg) = inbound.message().await? {
        if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
            let _start = assign.start.unwrap_or(StartInvocation {
                tool_name: String::new(),
                session_id: String::new(),
                parameters: Default::default(),
                idempotency_key: String::new(),
                trace_id: String::new(),
                tenant: String::new(),
                timeout_ms: 0,
                priority: 0,
                tool_key: String::new(),
            });
            let mut data = HashMap::new();
            data.insert(
                "status".into(),
                Value {
                    kind: Some(ValueKind::StringValue("ok".into())),
                },
            );
            let _ = tx
                .send(WorkerClientMsg {
                    msg: Some(worker_client_msg::Msg::Output(Output { data })),
                })
                .await;
        }
    }
    Ok(())
}

/// Handle resume via orchestrator.resume_flow.v1 UTCP tool
async fn handle_resume(
    mut utcp: UtcpServiceV1Client<Channel>,
    token: String,
    body: Bytes,
    query_params: HashMap<String, String>,
) -> Response<Full<Bytes>> {
    info!("Resume request: token={}", token);

    // Parse JSON body as resume_data
    let json: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) if body.is_empty() => serde_json::json!({}), // Empty body OK
        Err(_) => {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Full::new(Bytes::from_static(
                    b"{\"error\":\"invalid json\"}",
                )))
                .unwrap()
        }
    };

    // Merge JSON body + query parameters into resume_data
    let mut resume_data: HashMap<String, Value> = HashMap::new();

    if let serde_json::Value::Object(map) = &json {
        for (k, v) in map {
            resume_data.insert(k.clone(), json_to_prost_value(v));
        }
    }

    // Add query parameters (e.g., ?approved=true&approver=alice)
    for (k, v) in query_params {
        resume_data.insert(
            k,
            Value {
                kind: Some(ValueKind::StringValue(v)),
            },
        );
    }

    info!(
        "Resume data keys: {:?}",
        resume_data.keys().collect::<Vec<_>>()
    );

    // Call orchestrator.resume_flow.v1 via UTCP
    let mut params: HashMap<String, Value> = HashMap::new();
    params.insert(
        "resume_token".to_string(),
        Value {
            kind: Some(ValueKind::StringValue(token.clone())),
        },
    );

    // Wrap resume_data in a struct
    let fields_bt: BTreeMap<_, _> = resume_data.into_iter().collect();
    params.insert(
        "resume_data".to_string(),
        Value {
            kind: Some(ValueKind::StructValue(prost_types::Struct {
                fields: fields_bt,
            })),
        },
    );

    match invoke_orchestrator_tool(&mut utcp, "orchestrator.resume_flow.v1", params).await {
        Ok(result_json) => {
            info!("Flow resumed successfully: {}", token);
            let txt = serde_json::to_string(&serde_json::json!({
                "success": true,
                "message": "Flow resumed successfully",
                "resume_token": token,
                "result": result_json
            }))
            .unwrap();

            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(txt)))
                .unwrap()
        }
        Err(e) => {
            warn!("Flow resume failed: {}", e);
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(
                    serde_json::json!({
                        "success": false,
                        "error": format!("Resume failed: {}", e)
                    })
                    .to_string(),
                )))
                .unwrap()
        }
    }
}

/// Invoke an orchestrator tool via UTCP and await the result
async fn invoke_orchestrator_tool(
    utcp: &mut UtcpServiceV1Client<Channel>,
    tool_name: &str,
    params: HashMap<String, Value>,
) -> Result<serde_json::Value, String> {
    let (tx, rx) = mpsc::channel::<InvokeClientMsg>(8);
    let mut stream = utcp
        .invoke(ReceiverStream::new(rx))
        .await
        .map_err(|e| e.to_string())?
        .into_inner();

    let start = StartInvocation {
        tool_name: tool_name.to_string(),
        session_id: Uuid::now_v7().to_string(),
        parameters: params,
        idempotency_key: String::new(),
        trace_id: Uuid::now_v7().to_string(),
        tenant: String::new(),
        timeout_ms: 30_000, // 30s timeout
        priority: 0,
        tool_key: String::new(),
    };

    tx.send(InvokeClientMsg {
        msg: Some(invoke_client_msg::Msg::Start(start)),
    })
    .await
    .map_err(|e| e.to_string())?;
    drop(tx);

    // Await result
    let resp = timeout(Duration::from_secs(35), async move {
        loop {
            match stream.message().await {
                Ok(Some(InvokeServerMsg {
                    msg: Some(invoke_server_msg::Msg::Output(o)),
                })) => {
                    let mut out: HashMap<String, serde_json::Value> = HashMap::new();
                    for (k, v) in o.data.iter() {
                        out.insert(k.clone(), prost_to_json_value(v));
                    }
                    let map: serde_json::Map<String, serde_json::Value> = out.into_iter().collect();
                    break Ok(serde_json::Value::Object(map));
                }
                Ok(Some(InvokeServerMsg {
                    msg: Some(invoke_server_msg::Msg::Failure(f)),
                })) => {
                    let txt = f.error.map(|e| e.message).unwrap_or_default();
                    break Err(txt);
                }
                Ok(Some(_)) => continue,
                Ok(None) => break Err("stream closed".to_string()),
                Err(e) => break Err(format!("recv error: {}", e)),
            }
        }
    })
    .await
    .map_err(|_| "timeout".to_string())?;

    resp
}

/// Verify HMAC signature for signed URLs
fn verify_hmac_signature(secret: &str, token: &str, signature: &str) -> bool {
    let mut mac = match HmacSha256::new_from_slice(secret.as_bytes()) {
        Ok(m) => m,
        Err(_) => return false,
    };

    mac.update(token.as_bytes());

    let expected = match hex::decode(signature) {
        Ok(bytes) => bytes,
        Err(_) => return false,
    };

    mac.verify_slice(&expected).is_ok()
}

/// Generate HMAC signature for a token (for creating signed URLs)
fn generate_hmac_signature(secret: &str, token: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC key length error");
    mac.update(token.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

async fn handle_webhook(
    utcp: UtcpServiceV1Client<Channel>,
    source: String,
    headers_kv: HashMap<String, Value>,
    body: Bytes,
) -> Response<Full<Bytes>> {
    lazy_static! {
        static ref WEBHOOK_REQUESTS: IntCounterVec = register_int_counter_vec!(
            "webhook_requests_total",
            "Ingress webhook requests",
            &["source", "result"]
        )
        .unwrap();
    }
    // Enforce body size limit
    let max_size = env_u64("UTCP_WEBHOOK_MAX_BODY_SIZE", 1_048_576) as usize; // 1MB default
    if body.len() > max_size {
        WEBHOOK_REQUESTS
            .with_label_values(&[&source, "payload_too_large"])
            .inc();
        return Response::builder()
            .status(StatusCode::PAYLOAD_TOO_LARGE)
            .body(Full::new(Bytes::from_static(b"body too large")))
            .unwrap();
    }
    // Build parameters for webhook_processor.v1
    let mut params: HashMap<String, Value> = HashMap::new();
    // Keep `source` for metrics labels; clone into params
    params.insert(
        "source".into(),
        Value {
            kind: Some(ValueKind::StringValue(source.clone())),
        },
    );
    // Headers → map
    let mut headers_map: HashMap<String, Value> = HashMap::new();
    for (k, v) in headers_kv.iter() {
        headers_map.insert(k.clone(), v.clone());
    }
    let fields_bt: BTreeMap<_, _> = headers_map.into_iter().collect();
    let headers_struct = Value {
        kind: Some(ValueKind::StructValue(prost_types::Struct {
            fields: fields_bt,
        })),
    };
    params.insert("headers".into(), headers_struct);
    // Body
    let body_str = String::from_utf8_lossy(&body).to_string();
    params.insert(
        "body".into(),
        Value {
            kind: Some(ValueKind::StringValue(body_str)),
        },
    );

    // Async-ack?
    let async_ack = env_bool("UTCP_WEBHOOK_ASYNC_ACK");
    if async_ack {
        let params_clone = params.clone();
        tokio::spawn(async move {
            let _ = invoke_processor(utcp, params_clone).await;
        });
        let rid = format!("req-{}", Uuid::now_v7());
        let txt =
            serde_json::to_string(&serde_json::json!({"status":"accepted","request_id": rid}))
                .unwrap();
        WEBHOOK_REQUESTS
            .with_label_values(&[&source, "accepted"])
            .inc();
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(txt)))
            .unwrap();
    }

    // Sync processing and response
    match invoke_processor(utcp, params).await {
        Ok((status, body_json)) => {
            let txt = serde_json::to_string(&body_json).unwrap_or("{}".into());
            let lbl = if status == StatusCode::OK {
                "ok"
            } else {
                "error"
            };
            WEBHOOK_REQUESTS.with_label_values(&[&source, lbl]).inc();
            Response::builder()
                .status(status)
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(txt)))
                .unwrap()
        }
        Err(e) => {
            WEBHOOK_REQUESTS
                .with_label_values(&[&source, "error"])
                .inc();
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Full::new(Bytes::from(format!("invoke error: {e}"))))
                .unwrap()
        }
    }
}

async fn invoke_processor(
    mut utcp: UtcpServiceV1Client<Channel>,
    params: HashMap<String, Value>,
) -> Result<(StatusCode, serde_json::Value), String> {
    // No deduplication at ingress; handle upstream or in scripts

    // Invoke processor and await output
    let (tx, rx) = mpsc::channel::<InvokeClientMsg>(8);
    let mut stream = utcp
        .invoke(ReceiverStream::new(rx))
        .await
        .map_err(|e| e.to_string())?
        .into_inner();
    let start = StartInvocation {
        tool_name: "webhook_processor.v1".into(),
        session_id: String::new(),
        parameters: params,
        idempotency_key: String::new(),
        trace_id: Uuid::now_v7().to_string(),
        tenant: String::new(),
        timeout_ms: 10_000,
        priority: 0,
        tool_key: String::new(),
    };
    tx.send(InvokeClientMsg {
        msg: Some(invoke_client_msg::Msg::Start(start)),
    })
    .await
    .map_err(|e| e.to_string())?;
    drop(tx);

    let resp = timeout(Duration::from_secs(15), async move {
        loop {
            match stream.message().await {
                Ok(Some(InvokeServerMsg {
                    msg: Some(invoke_server_msg::Msg::Output(o)),
                })) => {
                    let mut out: HashMap<String, serde_json::Value> = HashMap::new();
                    for (k, v) in o.data.iter() {
                        out.insert(k.clone(), prost_to_json_value(v));
                    }
                    // Require signature?
                    if env_bool("UTCP_WEBHOOK_REQUIRE_SIGNATURE") {
                        let verified = out
                            .get("signature_verified")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        if !verified {
                            break Ok((
                                StatusCode::UNAUTHORIZED,
                                serde_json::json!({"error":"signature required"}),
                            ));
                        }
                    }
                    let map: serde_json::Map<String, serde_json::Value> = out.into_iter().collect();
                    break Ok((StatusCode::OK, serde_json::Value::Object(map)));
                }
                Ok(Some(InvokeServerMsg {
                    msg: Some(invoke_server_msg::Msg::Failure(f)),
                })) => {
                    let txt = f.error.map(|e| e.message).unwrap_or_default();
                    break Ok((StatusCode::BAD_GATEWAY, serde_json::json!({"error": txt})));
                }
                Ok(Some(_)) => {
                    continue;
                }
                Ok(None) => {
                    break Ok((
                        StatusCode::BAD_GATEWAY,
                        serde_json::json!({"error":"stream closed"}),
                    ))
                }
                Err(e) => {
                    break Ok((
                        StatusCode::BAD_GATEWAY,
                        serde_json::json!({"error": format!("recv error: {}", e)}),
                    ))
                }
            }
        }
    })
    .await
    .map_err(|_| "timeout".to_string())?;
    resp
}

fn prost_to_json_value(v: &Value) -> serde_json::Value {
    match &v.kind {
        Some(ValueKind::NullValue(_)) => serde_json::Value::Null,
        Some(ValueKind::BoolValue(b)) => serde_json::Value::Bool(*b),
        Some(ValueKind::NumberValue(n)) => serde_json::json!(n),
        Some(ValueKind::StringValue(s)) => serde_json::Value::String(s.clone()),
        Some(ValueKind::StructValue(s)) => {
            let mut map = serde_json::Map::new();
            for (k, val) in s.fields.iter() {
                map.insert(k.clone(), prost_to_json_value(val));
            }
            serde_json::Value::Object(map)
        }
        Some(ValueKind::ListValue(l)) => {
            serde_json::Value::Array(l.values.iter().map(prost_to_json_value).collect())
        }
        None => serde_json::Value::Null,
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
    let listen_addr: SocketAddr = std::env::var("UTCP_WEBHOOK_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:8080".to_string())
        .parse()?;

    // Print example signed URL if HMAC secret is set
    if let Ok(secret) = std::env::var("UTCP_WEBHOOK_HMAC_SECRET") {
        let example_token = "resume_abc123";
        let signature = generate_hmac_signature(&secret, example_token);
        info!("=== Signed URL Example ===");
        info!("  Resume token: {}", example_token);
        info!(
            "  Signed URL: http://{}:/api/resume/{}?signature={}",
            listen_addr, example_token, signature
        );
        info!("  HMAC verification: ENABLED");
    } else {
        info!("HMAC verification: DISABLED (set UTCP_WEBHOOK_HMAC_SECRET to enable)");
    }

    // Spawn tool Work stream (register as webhook_ingress.v1)
    tokio::spawn({
        let gateway = gateway.clone();
        let instance_id = instance_id.clone();
        async move {
            let mut attempt = 0u32;
            loop {
                match run_work_stream(gateway.clone(), instance_id.clone()).await {
                    Ok(_) => {
                        info!("webhook_ingress: work stream ended; retrying in 1s");
                        sleep(Duration::from_secs(1)).await;
                    }
                    Err(e) => {
                        attempt = attempt.saturating_add(1);
                        let backoff_ms = (1u64 << attempt.min(6)) * 500;
                        warn!(error=%e.to_string(), backoff_ms, "webhook_ingress: work stream failed; retrying");
                        if backoff_ms > 30_000 {
                            tokio::time::sleep(Duration::from_millis(30_000)).await;
                        } else {
                            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        }
                    }
                }
            }
        }
    });

    // Start HTTP server for inbound webhooks
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    info!(%listen_addr, "webhook_ingress: HTTP ingress listening");

    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let gateway_url = gateway.clone();

        tokio::spawn(async move {
            let svc = service_fn(move |req: Request<Incoming>| {
                let gateway_url = gateway_url.clone();
                async move {
                    let utcp_client = match Channel::from_shared(gateway_url.clone()).map(|b| {
                        b.connect_timeout(Duration::from_secs(5))
                            .tcp_keepalive(Some(Duration::from_secs(30)))
                            .http2_keep_alive_interval(Duration::from_secs(20))
                            .keep_alive_while_idle(true)
                            .keep_alive_timeout(Duration::from_secs(10))
                    }) {
                        Ok(b) => match b.connect().await {
                            Ok(ch) => UtcpServiceV1Client::new(ch),
                            Err(e) => {
                                let resp = Response::builder()
                                    .status(StatusCode::BAD_GATEWAY)
                                    .body(Full::new(Bytes::from(format!("connect failed: {e}"))))
                                    .unwrap();
                                return Ok::<_, hyper::Error>(resp);
                            }
                        },
                        Err(_) => {
                            let resp = Response::builder()
                                .status(StatusCode::BAD_GATEWAY)
                                .body(Full::new(Bytes::from_static(b"bad gateway url")))
                                .unwrap();
                            return Ok::<_, hyper::Error>(resp);
                        }
                    };

                    // Read body + headers + path + query
                    let (parts, body) = req.into_parts();
                    let path = parts.uri.path().to_string();
                    let query = parts.uri.query().unwrap_or("").to_string();

                    // Parse query parameters
                    let mut query_params: HashMap<String, String> = HashMap::new();
                    for pair in query.split('&') {
                        if let Some((k, v)) = pair.split_once('=') {
                            let key = urlencoding::decode(k).unwrap_or_default().to_string();
                            let value = urlencoding::decode(v).unwrap_or_default().to_string();
                            query_params.insert(key, value);
                        }
                    }

                    let mut hdrs: HashMap<String, Value> = HashMap::new();
                    for (k, v) in parts.headers.iter() {
                        hdrs.insert(
                            k.as_str().to_ascii_lowercase(),
                            Value {
                                kind: Some(ValueKind::StringValue(
                                    v.to_str().unwrap_or("").to_string(),
                                )),
                            },
                        );
                    }

                    let whole = match body.collect().await {
                        Ok(col) => col.to_bytes(),
                        Err(_) => Bytes::new(),
                    };

                    // Route: /api/resume/{token}?signature=XXX
                    if let Some(rest) = path.strip_prefix("/api/resume/") {
                        let token = rest.to_string();

                        // Verify HMAC signature if required
                        if let Ok(secret) = std::env::var("UTCP_WEBHOOK_HMAC_SECRET") {
                            if let Some(signature) = query_params.get("signature") {
                                if !verify_hmac_signature(&secret, &token, signature) {
                                    warn!("Invalid HMAC signature for resume token: {}", token);
                                    let resp = Response::builder()
                                        .status(StatusCode::UNAUTHORIZED)
                                        .header("Content-Type", "application/json")
                                        .body(Full::new(Bytes::from(
                                            b"{\"error\":\"Invalid signature\"}",
                                        )))
                                        .unwrap();
                                    return Ok::<_, hyper::Error>(resp);
                                }
                                info!("HMAC signature verified for resume token: {}", token);
                                query_params.remove("signature"); // Don't pass to flow
                            } else {
                                warn!("Missing HMAC signature for resume token: {}", token);
                                let resp = Response::builder()
                                    .status(StatusCode::UNAUTHORIZED)
                                    .header("Content-Type", "application/json")
                                    .body(Full::new(Bytes::from(
                                        b"{\"error\":\"Missing signature\"}",
                                    )))
                                    .unwrap();
                                return Ok::<_, hyper::Error>(resp);
                            }
                        }

                        let resp = handle_resume(utcp_client, token, whole, query_params).await;
                        return Ok::<_, hyper::Error>(resp);
                    }

                    // Route: /api/webhook/{source}
                    if let Some(rest) = path.strip_prefix("/api/webhook/") {
                        let source = rest.to_string();
                        let resp = handle_webhook(utcp_client, source, hdrs, whole).await;
                        return Ok::<_, hyper::Error>(resp);
                    }

                    Ok::<_, hyper::Error>(
                        Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::from_static(b"not found")))
                            .unwrap(),
                    )
                }
            });

            if let Err(err) = http1::Builder::new().serve_connection(io, svc).await {
                error!(error=%err, "webhook_ingress: http serve error");
            }
        });
    }
}
