use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

use prost_types::value::Kind as ValueKind;
use prost_types::Value;
use tokio::sync::mpsc;
use tokio::time::interval;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::warn;
use uuid::Uuid;

use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::*;

fn get_string(map: &HashMap<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(|v| match &v.kind {
        Some(ValueKind::StringValue(s)) => Some(s.clone()),
        _ => None,
    })
}

fn get_struct(map: &HashMap<String, Value>, key: &str) -> Option<BTreeMap<String, Value>> {
    map.get(key).and_then(|v| match &v.kind {
        Some(ValueKind::StructValue(s)) => Some(s.fields.clone()),
        _ => None,
    })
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

    loop {
        if let Err(e) = run_once(&gateway, &instance_id).await {
            warn!(error=%e.to_string(), "webhook_processor: run failed; retrying in 1s");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

async fn run_once(
    gateway: &str,
    instance_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let channel = Channel::from_shared(gateway.to_string())?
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

    // Advertise webhook_processor.v1
    let tool = ToolInfo {
        name: "webhook_processor.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            supports_batch: false,
            stateful: false,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: 4,
            queue_capacity: 128,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: false,
        }),
        interface: Some(ToolInterface {
            input_params: vec![],
            output_params: vec![],
            examples: vec![],
            error_guides: vec![],
            description: "Normalizes inbound webhook payloads (headers/body)".into(),
        }),
        metadata: Default::default(),
        tags: vec!["webhook".into(), "processor".into()],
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

    // Send Hello
    tx.send(WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool),
            instance_id: instance_id.to_string(),
            max_concurrency: 4,
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    })
    .await
    .ok();

    // Heartbeat task
    let hb_tx = tx.clone();
    tokio::spawn(async move {
        let mut tick = interval(Duration::from_secs(20));
        loop {
            tick.tick().await;
            let ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            if hb_tx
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

    // Work stream
    let mut inbound = client.work(outbound).await?.into_inner();
    while let Some(msg) = inbound.message().await? {
        if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
            let inv_id = assign.invocation_id.clone();
            let start = assign.start.unwrap_or(StartInvocation {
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
            // Announce start immediately
            tx.send(WorkerClientMsg {
                msg: Some(worker_client_msg::Msg::Started(Started {
                    invocation_id: inv_id.clone(),
                    session_id: start.session_id.clone(),
                })),
            })
            .await
            .ok();

            // Parse inputs
            let source = get_string(&start.parameters, "source").unwrap_or_default();
            let headers = get_struct(&start.parameters, "headers").unwrap_or_default();
            let body = get_string(&start.parameters, "body").unwrap_or_default();

            // Normalization: receiver script or error (no hardcoded provider fallback)
            #[cfg(feature = "rhai-adapters")]
            let normalized = match normalize_with_rhai(&source, &headers, &body) {
                Ok(v) => v,
                Err(e) => {
                    warn!(source=%source, error=%e, "receiver script failed; reporting failure");
                    let _ = tx
                        .send(WorkerClientMsg {
                            msg: Some(worker_client_msg::Msg::Failure(Failure {
                                error: Some(Error {
                                    r#type: error::ErrorType::NotFound as i32,
                                    message: format!("adapter error: {}", e),
                                    details: vec![],
                                    code: "ADAPTER_ERROR".into(),
                                }),
                            })),
                        })
                        .await;
                    continue;
                }
            };

            #[cfg(not(feature = "rhai-adapters"))]
            let normalized = normalize_webhook(&source, &headers, &body);
            let mut data: HashMap<String, Value> = HashMap::new();
            for (k, vj) in normalized {
                data.insert(k, value_from_json(&vj));
            }

            // Emit
            tx.send(WorkerClientMsg {
                msg: Some(worker_client_msg::Msg::Output(Output { data })),
            })
            .await
            .ok();
        }
    }

    Ok(())
}

fn value_from_json(j: &serde_json::Value) -> Value {
    match j {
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
            let values = arr.iter().map(value_from_json).collect();
            Value {
                kind: Some(ValueKind::ListValue(prost_types::ListValue { values })),
            }
        }
        serde_json::Value::Object(obj) => {
            let fields = obj
                .iter()
                .map(|(k, v)| (k.clone(), value_from_json(v)))
                .collect();
            Value {
                kind: Some(ValueKind::StructValue(prost_types::Struct { fields })),
            }
        }
    }
}

// In-memory dedup store with TTL
#[allow(dead_code)]
struct Dedup {
    map: dashmap::DashMap<String, u64>,
    ttl_secs: u64,
}

#[allow(dead_code)]
impl Dedup {
    fn new(ttl_secs: u64) -> Self {
        Self {
            map: dashmap::DashMap::new(),
            ttl_secs,
        }
    }
    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
    fn sweep(&self) {
        let now = Self::now();
        self.map
            .retain(|_, ts| now.saturating_sub(*ts) <= self.ttl_secs);
    }
    fn seen_or_insert(&self, key: &str) -> bool {
        let now = Self::now();
        if let Some(ts) = self.map.get(key) {
            let age = now.saturating_sub(*ts.value());
            if age <= self.ttl_secs {
                return true;
            }
        }
        self.map.insert(key.to_string(), now);
        false
    }
}

fn normalize_webhook(
    source: &str,
    headers: &BTreeMap<String, Value>,
    body: &str,
) -> HashMap<String, serde_json::Value> {
    // Build basic envelope
    let received_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut envelope = serde_json::Map::new();
    envelope.insert("version".into(), serde_json::Value::String("v1".into()));
    envelope.insert(
        "source".into(),
        serde_json::Value::String(source.to_string()),
    );

    // Derive content-type
    let content_type = headers
        .get("content-type")
        .and_then(|v| match &v.kind {
            Some(ValueKind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_else(|| "unknown".into());

    // Try parse JSON body
    let payload_json: serde_json::Value = if content_type.contains("application/json") {
        serde_json::from_str(body).unwrap_or_else(|_| serde_json::Value::String(body.to_string()))
    } else {
        serde_json::Value::String(body.to_string())
    };

    // Event id: generic UUID (specific header-based logic should live in Rhai)
    let event_id = Uuid::now_v7().to_string();

    envelope.insert("id".into(), serde_json::Value::String(event_id));
    envelope.insert(
        "received_at".into(),
        serde_json::Value::Number(received_at.into()),
    );
    // Event type: generic raw_webhook (specific detection should live in Rhai)
    envelope.insert(
        "event".into(),
        serde_json::Value::String("raw_webhook".into()),
    );
    envelope.insert(
        "content_type".into(),
        serde_json::Value::String(content_type),
    );
    envelope.insert("data".into(), payload_json);

    let mut out: HashMap<String, serde_json::Value> = HashMap::new();
    for (k, v) in envelope {
        out.insert(k, v);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header_map(pairs: &[(&str, &str)]) -> BTreeMap<String, Value> {
        let mut m = BTreeMap::new();
        for (k, v) in pairs {
            m.insert(
                (*k).to_string(),
                Value {
                    kind: Some(ValueKind::StringValue((*v).to_string())),
                },
            );
        }
        m
    }

    #[test]
    fn test_normalize_github_json_generic() {
        let headers = header_map(&[
            ("content-type", "application/json"),
            ("x-github-event", "pull_request"),
            ("x-github-delivery", "abc-123"),
        ]);
        let body = r#"{ "action": "opened", "number": 42 }"#;
        let out = normalize_webhook("github", &headers, body);
        assert_eq!(out.get("source").and_then(|v| v.as_str()), Some("github"));
        assert_eq!(
            out.get("event").and_then(|v| v.as_str()),
            Some("raw_webhook")
        );
        assert!(out.get("id").and_then(|v| v.as_str()).is_some());
        assert_eq!(
            out.get("content_type").and_then(|v| v.as_str()),
            Some("application/json")
        );
        assert_eq!(
            out.get("data")
                .and_then(|v| v.get("number"))
                .and_then(|n| n.as_i64())
                .unwrap(),
            42
        );
    }

    #[test]
    fn test_normalize_slack_message_generic() {
        let headers = header_map(&[("content-type", "application/json")]);
        let body = r#"{ "type": "message", "text": "hi" }"#;
        let out = normalize_webhook("slack", &headers, body);
        assert_eq!(out.get("source").and_then(|v| v.as_str()), Some("slack"));
        assert_eq!(
            out.get("event").and_then(|v| v.as_str()),
            Some("raw_webhook")
        );
        assert_eq!(
            out.get("content_type").and_then(|v| v.as_str()),
            Some("application/json")
        );
        assert_eq!(
            out.get("data")
                .and_then(|v| v.get("text"))
                .and_then(|v| v.as_str()),
            Some("hi")
        );
    }

    #[test]
    fn test_normalize_text_plain() {
        let headers = header_map(&[("content-type", "text/plain")]);
        let body = "plain payload";
        let out = normalize_webhook("unknown", &headers, body);
        assert_eq!(
            out.get("content_type").and_then(|v| v.as_str()),
            Some("text/plain")
        );
        assert_eq!(
            out.get("event").and_then(|v| v.as_str()),
            Some("raw_webhook")
        );
        assert_eq!(
            out.get("data").and_then(|v| v.as_str()),
            Some("plain payload")
        );
    }
}

#[cfg(all(test, feature = "rhai-adapters"))]
mod rhai_tests {
    use super::*;
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    #[test]
    fn test_verify_hmac_sha256_and_slack_v0() {
        // Build engine with verify_hmac
        let engine = build_rhai_engine();

        // Generic sha256 header
        type HmacSha256 = Hmac<Sha256>;
        let secret = "s3cr3t";
        let body = "hello";
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(body.as_bytes());
        let hex = hex::encode(mac.finalize().into_bytes());

        // verify_hmac(secret, body, "sha256=<hex>") == true
        let script = format!("verify_hmac(\"{secret}\", \"{body}\", \"sha256={hex}\")");
        let ok: bool = engine.eval(&script).unwrap();
        assert!(ok);

        // Slack v0 signature with base string
        let ts = "1700000000";
        let base = format!("v0:{ts}:{body}");
        let mut mac2 = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
        mac2.update(base.as_bytes());
        let hex2 = hex::encode(mac2.finalize().into_bytes());
        let script2 = format!("verify_hmac(\"{secret}\", \"{base}\", \"v0={hex2}\")");
        let ok2: bool = engine.eval(&script2).unwrap();
        assert!(ok2);
    }

    #[test]
    fn test_adapter_script_for_resolves_mapping() {
        // Configure mapping and base dir
        unsafe {
            std::env::set_var("UTCP_WEBHOOK_SCRIPTS_DIR", "scripts/webhooks");
        }
        unsafe {
            std::env::set_var(
                "UTCP_WEBHOOK_ADAPTERS",
                "slack=slack.rhai,github=github.rhai",
            );
        }

        let engine = build_rhai_engine();
        let path_slack: String = engine.eval("adapter_script_for(\"slack\")").unwrap();
        assert!(path_slack.contains("scripts/webhooks"));
        assert!(path_slack.contains("slack.rhai"));

        let path_unknown: String = engine.eval("adapter_script_for(\"unknown\")").unwrap();
        assert!(path_unknown.is_empty());
    }
}

#[cfg(feature = "rhai-adapters")]
fn default_rhai_script_path() -> std::path::PathBuf {
    if let Ok(p) = std::env::var("UTCP_WEBHOOK_DEFAULT_SCRIPT") {
        return std::path::PathBuf::from(p);
    }
    let base = std::env::var("UTCP_WEBHOOK_SCRIPTS_DIR")
        .unwrap_or_else(|_| "scripts/webhooks".to_string());
    let mut path = std::path::PathBuf::from(base);
    path.push("default.rhai");
    path
}

#[cfg(feature = "rhai-adapters")]
fn build_rhai_engine() -> rhai::Engine {
    use rhai::Engine;
    let mut engine = Engine::new();
    // Safety limits (ops-based)
    let ops = std::env::var("UTCP_RHAI_MAX_OPS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(200_000);
    engine.set_max_operations(ops as u64);
    engine.set_max_expr_depths(64, 64);
    engine.set_max_call_levels(32);

    // Register verify_hmac(secret, body_or_base, signature_header)
    // Supports headers like "sha256=<hex>", "v0=<hex>" (Slack), or plain hex
    engine.register_fn(
        "verify_hmac",
        |secret: &str, body: &str, signature: &str| -> bool {
            use hmac::{Hmac, Mac};
            use sha2::Sha256;
            type HmacSha256 = Hmac<Sha256>;
            let mut mac = match HmacSha256::new_from_slice(secret.as_bytes()) {
                Ok(m) => m,
                Err(_) => return false,
            };
            mac.update(body.as_bytes());
            let got = hex::encode(mac.finalize().into_bytes());
            let sig = match signature.find('=') {
                Some(i) => &signature[i + 1..],
                None => signature,
            };
            subtle::ConstantTimeEq::ct_eq(got.as_bytes(), sig.as_bytes()).into()
        },
    );

    // Expose env_var(key) -> string (empty if missing)
    engine.register_fn("env_var", |key: &str| -> String {
        std::env::var(key).unwrap_or_default()
    });

    // run_adapter(path, headers, payload, raw_body, source) -> any
    // Evaluates another Rhai script with the given variables.
    engine.register_fn(
        "run_adapter",
        |path: &str,
         headers: rhai::Dynamic,
         payload: rhai::Dynamic,
         raw_body: &str,
         source: &str|
         -> Result<rhai::Dynamic, Box<rhai::EvalAltResult>> {
            let script = std::fs::read_to_string(path).map_err(|e| {
                Box::new(rhai::EvalAltResult::ErrorRuntime(
                    format!("read script failed: {}", e).into(),
                    rhai::Position::NONE,
                ))
            })?;

            let engine2 = build_rhai_engine();
            let mut scope2 = rhai::Scope::new();
            scope2.push_dynamic("headers", headers);
            scope2.push_dynamic("payload", payload);
            scope2.push("raw_body", raw_body.to_string());
            scope2.push("source", source.to_string());
            let result = engine2.eval_with_scope::<rhai::Dynamic>(&mut scope2, &script)?;
            Ok(result)
        },
    );

    // adapter_script_for(source) -> string path ("" if missing)
    engine.register_fn("adapter_script_for", |source: &str| -> String {
        let base = std::env::var("UTCP_WEBHOOK_SCRIPTS_DIR")
            .unwrap_or_else(|_| "scripts/webhooks".to_string());
        let mapping = std::env::var("UTCP_WEBHOOK_ADAPTERS").unwrap_or_default();
        for pair in mapping.split(',') {
            let mut it = pair.split('=');
            let k = it.next().unwrap_or("").trim();
            let v = it.next().unwrap_or("").trim();
            if !k.is_empty() && !v.is_empty() && k.eq_ignore_ascii_case(source) {
                let mut path = std::path::PathBuf::from(&base);
                path.push(v);
                return path.to_string_lossy().into_owned();
            }
        }
        String::new()
    });
    engine
}

#[cfg(feature = "rhai-adapters")]
fn normalize_with_rhai(
    _source: &str,
    headers: &BTreeMap<String, Value>,
    body: &str,
) -> Result<HashMap<String, serde_json::Value>, String> {
    use rhai::serde::*;
    use rhai::{Dynamic, Scope};

    // Always route through a single Rhai receiver script
    let p = default_rhai_script_path();
    let script = std::fs::read_to_string(&p).map_err(|e| format!("read script failed: {e}"))?;

    let engine = build_rhai_engine();
    let mut scope = Scope::new();

    // Prepare variables
    // Convert headers to JSON-like map
    let mut hmap = serde_json::Map::new();
    for (k, v) in headers.iter() {
        if let Some(s) = v.kind.as_ref().and_then(|k| match k {
            ValueKind::StringValue(s) => Some(s.clone()),
            _ => None,
        }) {
            hmap.insert(k.clone(), serde_json::Value::String(s));
        }
    }
    let headers_json = serde_json::Value::Object(hmap);

    // Try parse payload JSON for convenience
    let payload_json: serde_json::Value =
        serde_json::from_str(body).unwrap_or_else(|_| serde_json::Value::String(body.to_string()));

    scope.push(
        "headers",
        to_dynamic(headers_json).map_err(|e| e.to_string())?,
    );
    scope.push(
        "payload",
        to_dynamic(payload_json).map_err(|e| e.to_string())?,
    );
    scope.push("raw_body", body.to_string());
    scope.push("source", _source.to_string());

    let result = engine
        .eval_with_scope::<Dynamic>(&mut scope, &script)
        .map_err(|e| e.to_string())?;
    let out: serde_json::Value = from_dynamic(&result).map_err(|e| e.to_string())?;

    match out {
        serde_json::Value::Object(obj) => Ok(obj.into_iter().collect()),
        _ => Err("adapter script must return an object".into()),
    }
}

// normalize_with_default_rhai removed: all routing handled by receiver script
