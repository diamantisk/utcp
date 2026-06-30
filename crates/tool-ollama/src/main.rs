use std::{collections::BTreeMap, fs, path::PathBuf};

use http_body_util::Empty;
use hyper::Request;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, Duration};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{info, warn};

use tonic::transport::Channel;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::*;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct OllamaConfig {
    // Tools keyed by display name (tool name)
    tools: BTreeMap<String, ToolEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ToolKind {
    Chat,
    Embed,
}

impl Default for ToolKind {
    fn default() -> Self {
        ToolKind::Chat
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ToolEntry {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    kind: ToolKind,
    // System model name as detected by Ollama, e.g., "llama3.1:8b"
    model: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    tags: Vec<String>,
    // Default call parameters (e.g., {"options": {"temperature": 0.7}, "stream": true})
    #[serde(default)]
    default_params: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TagsResponse {
    models: Vec<TagModel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TagModel {
    name: String,
    #[serde(default)]
    details: Option<ModelDetails>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct ModelDetails {
    #[serde(default)]
    family: Option<String>,
    #[serde(default)]
    parameter_size: Option<String>,
}

fn env_or_flag(name: &str, args: &[String], fallback: &str) -> String {
    if let Ok(v) = std::env::var(name) {
        return v;
    }
    for i in 0..args.len() {
        if args[i] == format!("--{}", name.to_lowercase().replace('_', "-")) {
            return args
                .get(i + 1)
                .cloned()
                .unwrap_or_else(|| fallback.to_string());
        }
    }
    fallback.to_string()
}

fn has_flag(name: &str, args: &[String]) -> bool {
    args.iter().any(|a| a == &format!("--{}", name))
}

fn alias_from_model(model: &str) -> String {
    model.replace(':', "-")
}

fn default_description(name: &str, details: &Option<ModelDetails>) -> String {
    if let Some(d) = details {
        let fam = d.family.clone().unwrap_or_default();
        let sz = d.parameter_size.clone().unwrap_or_default();
        if !fam.is_empty() || !sz.is_empty() {
            return format!("Ollama model {name} ({fam} {sz})");
        }
    }
    format!("Ollama model {name}")
}

fn default_tags(alias: &str, details: &Option<ModelDetails>) -> Vec<String> {
    let mut v = vec!["ollama".to_string(), format!("model:{alias}")];
    if let Some(d) = details {
        if let Some(f) = &d.family {
            if !f.is_empty() {
                v.push(format!("family:{f}"));
            }
        }
        if let Some(s) = &d.parameter_size {
            if !s.is_empty() {
                v.push(format!("size:{s}"));
            }
        }
    }
    v
}

async fn fetch_tags(ollama_url: &str) -> anyhow::Result<TagsResponse> {
    let url = format!("{}/api/tags", ollama_url.trim_end_matches('/'));
    let uri: hyper::Uri = url.parse()?;
    let mut conn = HttpConnector::new();
    conn.enforce_http(false);
    let client: Client<_, Empty<bytes::Bytes>> =
        Client::builder(hyper_util::rt::TokioExecutor::new()).build(conn);
    let req = Request::get(uri).body(Empty::new())?;
    let resp = client.request(req).await?;
    let status = resp.status();
    if !status.is_success() {
        anyhow::bail!("Ollama /api/tags returned status {}", status);
    }
    use http_body_util::BodyExt as _;
    let bytes = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| anyhow::anyhow!(e))?
        .to_bytes();
    let tags: TagsResponse = serde_json::from_slice(&bytes).map_err(|e| anyhow::anyhow!(e))?;
    Ok(tags)
}

fn load_config(path: &PathBuf) -> OllamaConfig {
    if let Ok(data) = fs::read_to_string(path) {
        if let Ok(cfg) = serde_json::from_str::<OllamaConfig>(&data) {
            return cfg;
        }
        warn!("failed to parse config; starting with empty");
    }
    OllamaConfig::default()
}

fn save_config(path: &PathBuf, cfg: &OllamaConfig) -> anyhow::Result<()> {
    let data = serde_json::to_string_pretty(cfg)?;
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    fs::write(path, data)?;
    Ok(())
}

fn update_config_with_models(cfg: &mut OllamaConfig, models: &[TagModel], namespace: &str) {
    for m in models {
        let alias = alias_from_model(&m.name);
        let tool_name = format!("{namespace}.chat.{alias}.v1");
        if cfg.tools.contains_key(&tool_name) {
            continue;
        } // don't override existing
        let entry = ToolEntry {
            enabled: false, // new entries disabled by default
            kind: ToolKind::Chat,
            model: m.name.clone(),
            description: default_description(&m.name, &m.details),
            tags: default_tags(&alias, &m.details),
            default_params: serde_json::json!({
                "stream": true,
                "options": { "temperature": 0.7, "num_ctx": 8192, "num_predict": 512 }
            }),
        };
        cfg.tools.insert(tool_name, entry);
    }
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args: Vec<String> = std::env::args().collect();
    let ollama_url = env_or_flag("OLLAMA_URL", &args, "http://127.0.0.1:11434");
    let config_path = env_or_flag("OLLAMA_MODELS_FILE", &args, "./ollama_models.json");
    let namespace = env_or_flag("OLLAMA_NAMESPACE", &args, "ollama");
    let update = has_flag("update-config", &args);

    if update {
        let rt = Runtime::new()?;
        let tags = rt.block_on(fetch_tags(&ollama_url))?;
        let path = PathBuf::from(config_path);
        let mut cfg = load_config(&path);
        update_config_with_models(&mut cfg, &tags.models, &namespace);
        save_config(&path, &cfg)?;
        info!(
            "config updated with {} models (new entries disabled)",
            tags.models.len()
        );
        return Ok(());
    }

    // Run UTCP workers for enabled tools
    let rt = Runtime::new()?;
    rt.block_on(async move { run_workers(ollama_url, config_path, namespace).await })
}

async fn run_workers(
    ollama_url: String,
    config_path: String,
    _namespace: String,
) -> anyhow::Result<()> {
    let cfg_path = PathBuf::from(config_path);
    let cfg = load_config(&cfg_path);
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id =
        std::env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| uuid::Uuid::now_v7().to_string());
    let slots: usize = std::env::var("OLLAMA_CONCURRENCY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);

    let mut handles = Vec::new();
    for (tool_name, entry) in cfg.tools.iter() {
        if !entry.enabled {
            continue;
        }
        // Only support Chat in this first pass
        if !matches!(entry.kind, ToolKind::Chat) {
            continue;
        }
        for slot in 0..slots {
            let tool_name = tool_name.clone();
            let entry = entry.clone();
            let ollama_url = ollama_url.clone();
            let gateway = gateway.clone();
            let instance_id = instance_id.clone();
            let h = tokio::spawn(async move {
                loop {
                    if let Err(e) =
                        run_slot(&gateway, &instance_id, &tool_name, &entry, &ollama_url).await
                    {
                        warn!(tool=%tool_name, slot, error=%e.to_string(), "slot failed; retrying in 1s");
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            });
            handles.push(h);
        }
    }

    // Wait for Ctrl+C
    let _ = tokio::signal::ctrl_c().await;
    Ok(())
}

fn tool_info_for(entry: &ToolEntry, tool_name: &str) -> ToolInfo {
    let ti = ToolInfo {
        name: tool_name.to_string(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: true,
            supports_cancellation: true,
            supports_batch: false,
            stateful: false,
            requires_auth: false,
            max_batch_size: 0,
            max_concurrency: 1,
            queue_capacity: 64,
            drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
            priority_support: true,
        }),
        interface: Some(ToolInterface {
            input_params: vec![
                Parameter {
                    name: "prompt".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Single prompt (used if messages missing)".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "Hello".into(),
                },
                Parameter {
                    name: "messages".into(),
                    r#type: parameter::Type::Array as i32,
                    required: false,
                    description: "Chat messages [{role,content}]".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "[]".into(),
                },
                Parameter {
                    name: "options".into(),
                    r#type: parameter::Type::Object as i32,
                    required: false,
                    description: "Ollama model options".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "{\"temperature\":0.7}".into(),
                },
                Parameter {
                    name: "stream".into(),
                    r#type: parameter::Type::Boolean as i32,
                    required: false,
                    description: "Stream tokens".into(),
                    constraints: vec![],
                    default_value: None,
                    example: "true".into(),
                },
            ],
            output_params: vec![Parameter {
                name: "text".into(),
                r#type: parameter::Type::String as i32,
                required: true,
                description: "Assistant response".into(),
                constraints: vec![],
                default_value: None,
                example: "...".into(),
            }],
            examples: vec![],
            error_guides: vec![],
            description: if entry.description.is_empty() {
                format!("Ollama model {}", entry.model)
            } else {
                entry.description.clone()
            },
        }),
        metadata: Default::default(),
        tags: entry.tags.clone(),
        safety_tags: vec![],
        cost_model: None,
        provider: "ollama".into(),
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            allow_tenants: vec![],
            required_keys: vec![],
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec!["llm".into(), "chat".into(), "ollama".into()],
            keywords: vec![
                "ollama".into(),
                "llm".into(),
                "chat".into(),
                "ai".into(),
                entry.model.clone(),
            ],
            use_cases: vec![
                format!("Chat with {} model", entry.model),
                "Generate text completions".into(),
                "Answer questions using AI".into(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
    };
    ti
}

async fn run_slot(
    gateway: &str,
    instance_id: &str,
    tool_name: &str,
    entry: &ToolEntry,
    ollama_url: &str,
) -> anyhow::Result<()> {
    let channel = Channel::from_shared(gateway.to_string())
        .map_err(|e| anyhow::anyhow!(e))?
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await
        .map_err(|e| anyhow::anyhow!(e))?;

    let mut client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(256);
    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(tool_info_for(entry, tool_name)),
            instance_id: instance_id.to_string(),
            max_concurrency: 1,
            lease_seconds: 60,
            endpoint_hint: String::new(),
        })),
    };
    tx.send(hello)
        .await
        .map_err(|_| anyhow::anyhow!("send hello"))?;

    // Heartbeats
    {
        let tx_hb = tx.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_secs(20));
            loop {
                t.tick().await;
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
    let response = client
        .work(outgoing)
        .await
        .map_err(|e| anyhow::anyhow!(e))?;
    let mut inbound = response.into_inner();

    // Per-assignment state
    let mut cancel_tx: Option<watch::Sender<bool>> = None;

    while let Some(msg) = inbound.message().await.map_err(|e| anyhow::anyhow!(e))? {
        match msg.msg {
            Some(worker_server_msg::Msg::Assign(assign)) => {
                let inv = assign.invocation_id.clone();
                let start = assign.start.clone().unwrap_or_default();
                let _ = tx
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: inv.clone(),
                            session_id: start.session_id.clone(),
                        })),
                    })
                    .await;

                let (cancel_tx1, cancel_rx1) = watch::channel(false);
                cancel_tx = Some(cancel_tx1.clone());
                let tx2 = tx.clone();
                let _tool_name2 = tool_name.to_string();
                let model = entry.model.clone();
                let default_params = entry.default_params.clone();
                let ollama_url2 = ollama_url.to_string();
                tokio::spawn(async move {
                    let res = chat_stream_invoke(
                        &ollama_url2,
                        &model,
                        &default_params,
                        &start,
                        &tx2,
                        cancel_rx1,
                    )
                    .await;
                    if let Err(e) = res {
                        let _ = tx2
                            .send(WorkerClientMsg {
                                msg: Some(worker_client_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: error::ErrorType::ToolFailure as i32,
                                        message: e.to_string(),
                                        details: vec![],
                                        code: "OLLAMA_ERROR".into(),
                                    }),
                                })),
                            })
                            .await;
                    }
                });
            }
            Some(worker_server_msg::Msg::Upload(_u)) => {
                // Not used for chat; ignore
            }
            Some(worker_server_msg::Msg::Cancel(_c)) => {
                if let Some(txk) = cancel_tx.take() {
                    let _ = txk.send(true);
                }
                let _ = tx
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Failure(Failure {
                            error: Some(Error {
                                r#type: error::ErrorType::Cancelled as i32,
                                message: "cancelled".into(),
                                details: vec![],
                                code: "CANCELLED".into(),
                            }),
                        })),
                    })
                    .await;
            }
            Some(worker_server_msg::Msg::Hb(_)) => {}
            _ => {}
        }
    }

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

fn merge_options(
    defaults: &serde_json::Value,
    override_opts: &serde_json::Value,
) -> serde_json::Value {
    // Shallow merge for options map
    let mut base = defaults.clone();
    if let (Some(b), Some(o)) = (
        base.get_mut("options").and_then(|v| v.as_object_mut()),
        override_opts.get("options").and_then(|v| v.as_object()),
    ) {
        for (k, v) in o.iter() {
            b.insert(k.clone(), v.clone());
        }
    }
    // stream flag override
    if let Some(s) = override_opts.get("stream") {
        let _ = base
            .as_object_mut()
            .map(|m| m.insert("stream".into(), s.clone()));
    }
    base
}

async fn chat_stream_invoke(
    ollama_url: &str,
    model: &str,
    default_params: &serde_json::Value,
    start: &StartInvocation,
    tx: &mpsc::Sender<WorkerClientMsg>,
    mut cancel_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let messages = build_messages(start);

    // Merge options
    let override_opts = start
        .parameters
        .get("options")
        .map(prost_to_json_value)
        .unwrap_or(serde_json::json!({}));
    let merged = merge_options(
        default_params,
        &serde_json::json!({"options": override_opts, "stream": true}),
    );

    // Prepare JSON request
    let body = serde_json::json!({
        "model": model,
        "messages": messages,
        "stream": merged.get("stream").and_then(|v| v.as_bool()).unwrap_or(true),
        "options": merged.get("options").cloned().unwrap_or(serde_json::json!({}))
    });

    // HTTP client
    let mut conn = HttpConnector::new();
    conn.enforce_http(false);
    let client: Client<_, http_body_util::Full<bytes::Bytes>> =
        Client::builder(hyper_util::rt::TokioExecutor::new()).build(conn);
    let url = format!("{}/api/chat", ollama_url.trim_end_matches('/'));
    let uri: hyper::Uri = url.parse()?;
    let data = serde_json::to_vec(&body)?;
    let req = Request::post(uri)
        .header("content-type", "application/json")
        .body(http_body_util::Full::new(bytes::Bytes::from(data)))?;

    // Send and stream response lines
    let resp = client.request(req);
    tokio::pin!(resp);
    let mut agg = String::new();
    tokio::select! {
        res = &mut resp => {
            let res = res?;
            if !res.status().is_success() {
                anyhow::bail!("ollama status {}", res.status());
            }
            use http_body_util::BodyExt as _;
            let mut body = res.into_body();
            let mut buf = Vec::new();
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|e| anyhow::anyhow!(e))?;
                if let Some(chunk) = frame.data_ref() {
                    buf.extend_from_slice(chunk);
                    // split by newlines
                    while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                        let line = buf.drain(..=pos).collect::<Vec<u8>>();
                        let s = String::from_utf8_lossy(&line).trim().to_string();
                        if s.is_empty() { continue; }
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&s) {
                            if let Some(done) = v.get("done").and_then(|x| x.as_bool()) { if done { break; } }
                            if let Some(msg) = v.get("message").and_then(|m| m.get("content")).and_then(|c| c.as_str()) {
                                agg.push_str(msg);
                                let _ = tx.send(WorkerClientMsg{ msg: Some(worker_client_msg::Msg::Partial(Partial{ payload: Some(partial::Payload::Tokens(msg.to_string())), progress: 0.0 })) }).await;
                            }
                        }
                    }
                }
            }
            // Final output
            let mut out = std::collections::HashMap::new();
            out.insert("text".into(), prost_types::Value{ kind: Some(prost_types::value::Kind::StringValue(agg.clone())) });
            let _ = tx.send(WorkerClientMsg{ msg: Some(worker_client_msg::Msg::Output(Output{ data: out })) }).await;
        }
        _ = cancel_rx.changed() => {
            // cancelled
            anyhow::bail!("cancelled");
        }
    }

    Ok(())
}

fn build_messages(start: &StartInvocation) -> Vec<serde_json::Value> {
    let mut messages: Vec<serde_json::Value> = Vec::new();
    if let Some(msgs) = start
        .parameters
        .get("messages")
        .and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::ListValue(lv)) => Some(&lv.values),
            _ => None,
        })
    {
        for v in msgs {
            if let Some(prost_types::value::Kind::StructValue(obj)) = &v.kind {
                let role = obj
                    .fields
                    .get("role")
                    .and_then(|x| {
                        if let Some(prost_types::value::Kind::StringValue(s)) = &x.kind {
                            Some(s.clone())
                        } else {
                            None
                        }
                    })
                    .unwrap_or("user".into());
                let content = obj
                    .fields
                    .get("content")
                    .and_then(|x| {
                        if let Some(prost_types::value::Kind::StringValue(s)) = &x.kind {
                            Some(s.clone())
                        } else {
                            None
                        }
                    })
                    .unwrap_or_default();
                messages.push(serde_json::json!({"role":role, "content":content}));
            }
        }
    } else if let Some(prost_types::value::Kind::StringValue(prompt)) =
        start.parameters.get("prompt").and_then(|v| v.kind.clone())
    {
        messages.push(serde_json::json!({"role":"user","content":prompt}));
    }
    if messages.is_empty() {
        messages.push(serde_json::json!({"role":"user","content":""}));
    }
    messages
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
    fn test_alias_from_model() {
        assert_eq!(alias_from_model("llama3.1:8b"), "llama3.1-8b");
    }

    #[test]
    fn test_merge_options() {
        let d = serde_json::json!({"stream": true, "options": {"temperature":0.7, "num_ctx":8192}});
        let o = serde_json::json!({"options": {"temperature":0.2, "top_p": 0.9}});
        let m = merge_options(&d, &o);
        assert_eq!(m["options"]["temperature"], 0.2);
        assert_eq!(m["options"]["num_ctx"], 8192);
        assert_eq!(m["options"]["top_p"], 0.9);
        assert_eq!(m["stream"], true);
    }

    #[test]
    fn test_build_messages_prompt() {
        let mut start = StartInvocation::default();
        start.parameters.insert("prompt".into(), sv("Hello"));
        let msgs = build_messages(&start);
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0]["role"], "user");
        assert_eq!(msgs[0]["content"], "Hello");
    }

    #[test]
    fn test_build_messages_messages() {
        let mut start = StartInvocation::default();
        let mut m1 = std::collections::BTreeMap::new();
        m1.insert("role".into(), sv("system"));
        m1.insert("content".into(), sv("You are helpful"));
        let mut m2 = std::collections::BTreeMap::new();
        m2.insert("role".into(), sv("user"));
        m2.insert("content".into(), sv("Hi"));
        start.parameters.insert(
            "messages".into(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::ListValue(
                    prost_types::ListValue {
                        values: vec![
                            prost_types::Value {
                                kind: Some(prost_types::value::Kind::StructValue(
                                    prost_types::Struct { fields: m1 },
                                )),
                            },
                            prost_types::Value {
                                kind: Some(prost_types::value::Kind::StructValue(
                                    prost_types::Struct { fields: m2 },
                                )),
                            },
                        ],
                    },
                )),
            },
        );
        let msgs = build_messages(&start);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0]["role"], "system");
        assert_eq!(msgs[0]["content"], "You are helpful");
        assert_eq!(msgs[1]["role"], "user");
        assert_eq!(msgs[1]["content"], "Hi");
    }
}
