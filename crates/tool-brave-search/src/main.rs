use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{error, info, warn};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg,
    worker_server_msg::Msg as ServerMsg, AccessPolicy, Heartbeat, Output, Parameter, Started,
    ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg, WorkerHello,
};

const BRAVE_SEARCH_API_URL: &str = "https://api.search.brave.com/res/v1/web/search";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    info!("tool-brave-search starting");

    // Check for global API key (optional, BYOAPI takes precedence)
    let global_api_key = std::env::var("BRAVE_API_KEY").ok();

    if global_api_key.is_none() {
        warn!("BRAVE_API_KEY not set. Tool will require per-invocation API keys (BYOAPI mode).");
    }

    loop {
        if let Err(e) = run_worker(global_api_key.clone()).await {
            error!("Worker failed: {:?}, retrying in 5s...", e);
            sleep(Duration::from_secs(5)).await;
        }
    }
}

async fn run_worker(global_api_key: Option<String>) -> Result<()> {
    let gateway =
        std::env::var("UTCP_ADDR").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let instance_id = uuid::Uuid::now_v7().to_string();
    let cost_tracker = utcp_core::cost_tracker::CostTracker::new();

    let tool_info = create_tool_info();

    info!(tool = %tool_info.name, gateway = %gateway, "Connecting worker...");

    let channel = Channel::from_shared(gateway.clone())?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut runtime_client = ToolRuntimeV1Client::new(channel);
    let (tx, rx) = mpsc::channel::<WorkerClientMsg>(128);

    let hello_msg = WorkerClientMsg {
        msg: Some(ClientMsg::Hello(WorkerHello {
            tool: Some(tool_info.clone()),
            instance_id,
            ..Default::default()
        })),
    };
    tx.send(hello_msg).await?;

    // Heartbeat task
    let hb_tx = tx.clone();
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(20));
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

    info!(tool = %tool_info.name, "Work stream established. Waiting for assignments.");

    let mut cancel_tx: Option<watch::Sender<bool>> = None;

    while let Some(msg) = inbound.message().await? {
        match msg.msg {
            Some(ServerMsg::Assign(assign)) => {
                let start = assign
                    .start
                    .ok_or_else(|| anyhow!("Assign message missing StartInvocation"))?;
                info!(tool = %tool_info.name, invocation_id = %assign.invocation_id, "Received assignment.");

                let (cancel_tx_new, cancel_rx) = watch::channel(false);
                cancel_tx = Some(cancel_tx_new);

                tx.send(WorkerClientMsg {
                    msg: Some(ClientMsg::Started(Started {
                        invocation_id: assign.invocation_id.clone(),
                        session_id: start.session_id.clone(),
                    })),
                })
                .await?;

                let global_key = global_api_key.clone();
                let tx_clone = tx.clone();
                let params = start.parameters.clone();
                let tenant = start.tenant.as_deref().map(String::from);
                let tracker = cost_tracker.clone();

                tokio::spawn(async move {
                    if let Err(e) = handle_search(
                        params,
                        tenant.as_deref(),
                        global_key,
                        tx_clone.clone(),
                        tracker,
                    )
                    .await
                    {
                        error!(error = %e, "Search failed.");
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
                warn!(reason = %c.reason, "Cancel received.");
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(true);
                }
            }
            _ => {}
        }
    }

    Ok(())
}

fn create_tool_info() -> ToolInfo {
    ToolInfo {
        name: "brave_search.v1".into(),
        version: "1.0.0".into(),
        capabilities: Some(ToolCapabilities {
            supports_streaming: false,
            supports_cancellation: false,
            max_concurrency: 5,
            ..Default::default()
        }),
        interface: Some(ToolInterface {
            description: "Search the web using Brave Search API (optimized for LLMs)".into(),
            input_params: vec![
                Parameter {
                    name: "query".into(),
                    r#type: parameter::Type::String as i32,
                    required: true,
                    description: "Search query".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "count".into(),
                    r#type: parameter::Type::Integer as i32,
                    required: false,
                    description: "Number of results to return (default: 10, max: 20)".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "freshness".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Time filter: '24h', '7d', '30d', or 'year' (default: none)"
                        .into(),
                    ..Default::default()
                },
                Parameter {
                    name: "api_key".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Brave API key (BYOAPI - overrides tenant/global keys)".into(),
                    ..Default::default()
                },
                Parameter {
                    name: "tenant_api_key".into(),
                    r#type: parameter::Type::String as i32,
                    required: false,
                    description: "Tenant-specific API key (overrides global key)".into(),
                    ..Default::default()
                },
            ],
            output_params: vec![Parameter {
                name: "results".into(),
                r#type: parameter::Type::Array as i32,
                required: true,
                description: "Array of search results with title, url, description".into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
        tags: vec![
            "search".into(),
            "brave".into(),
            "web".into(),
            "privacy".into(),
        ],
        access: Some(AccessPolicy {
            visibility: access_policy::Visibility::Public as i32,
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec![
                "search".to_string(),
                "search.web".to_string(),
                "search.brave".to_string(),
            ],
            keywords: vec![
                "brave".to_string(),
                "search".to_string(),
                "web".to_string(),
                "privacy".to_string(),
                "internet".to_string(),
            ],
            use_cases: vec![
                "Search the web with privacy focus".to_string(),
                "Find recent information and news".to_string(),
                "Research facts and data".to_string(),
                "Look up current events".to_string(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        ..Default::default()
    }
}

async fn handle_search(
    params: HashMap<String, prost_types::Value>,
    tenant: Option<&str>,
    global_api_key: Option<String>,
    tx: mpsc::Sender<WorkerClientMsg>,
    cost_tracker: utcp_core::cost_tracker::CostTracker,
) -> Result<()> {
    // Extract query (required)
    let query = params
        .get("query")
        .and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("Missing required parameter: query"))?;

    // Extract count (optional, default 10)
    let count = params
        .get("count")
        .and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::NumberValue(n)) => Some(*n as i32),
            _ => None,
        })
        .unwrap_or(10)
        .min(20); // Max 20 per Brave API

    // Extract freshness (optional)
    let freshness = params.get("freshness").and_then(|v| match &v.kind {
        Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
        _ => None,
    });

    // 3-tier BYOAPI key resolution: api_key > tenant_api_key > global
    let api_key = params
        .get("api_key")
        .and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
        .or_else(|| {
            params.get("tenant_api_key").and_then(|v| match &v.kind {
                Some(prost_types::value::Kind::StringValue(s)) => {
                    info!(tenant = ?tenant, "Using tenant-specific API key");
                    Some(s.clone())
                }
                _ => None,
            })
        })
        .or_else(|| {
            if global_api_key.is_some() {
                info!("Using global API key");
            }
            global_api_key
        })
        .ok_or_else(|| {
            anyhow!(
                "No API key provided. Provide via:\n\
                 1. 'api_key' parameter (BYOAPI)\n\
                 2. 'tenant_api_key' parameter (tenant-specific)\n\
                 3. BRAVE_API_KEY environment variable (global)"
            )
        })?;

    info!(query = %query, count = %count, "Executing Brave search");

    // Build query parameters
    let mut query_params = vec![("q", query.as_str()), ("count", &count.to_string())];

    if let Some(ref f) = freshness {
        query_params.push(("freshness", f.as_str()));
    }

    // Call Brave Search API
    let client = reqwest::Client::new();
    let response = client
        .get(BRAVE_SEARCH_API_URL)
        .header("X-Subscription-Token", api_key)
        .header("Accept", "application/json")
        .query(&query_params)
        .send()
        .await?;

    if !response.status().is_success() {
        let status = response.status();
        let error_text = response.text().await?;
        return Err(anyhow!("Brave API error {}: {}", status, error_text));
    }

    let json: serde_json::Value = response.json().await?;

    // Extract web results
    let web_results = json["web"]["results"]
        .as_array()
        .ok_or_else(|| anyhow!("No results found"))?;

    let mut results = Vec::new();
    for item in web_results {
        let title = item["title"].as_str().unwrap_or("").to_string();
        let url = item["url"].as_str().unwrap_or("").to_string();
        let description = item["description"].as_str().unwrap_or("").to_string();

        let mut result_map = std::collections::HashMap::new();
        result_map.insert(
            "title".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(title)),
            },
        );
        result_map.insert(
            "url".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(url)),
            },
        );
        result_map.insert(
            "description".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(description)),
            },
        );

        results.push(prost_types::Value {
            kind: Some(prost_types::value::Kind::StructValue(prost_types::Struct {
                fields: result_map,
            })),
        });
    }

    // Record cost (Brave Search: ~$0.003 per query)
    let tenant_id = tenant.unwrap_or("default");
    let cost = cost_tracker.record_search_query(tenant_id, "brave", 1);
    info!(
        tenant = %tenant_id,
        query = %query,
        count = count,
        cost_usd = %cost,
        "Brave Search API cost recorded"
    );

    // Send output
    let mut output_data = HashMap::new();
    output_data.insert(
        "results".to_string(),
        prost_types::Value {
            kind: Some(prost_types::value::Kind::ListValue(
                prost_types::ListValue { values: results },
            )),
        },
    );

    tx.send(WorkerClientMsg {
        msg: Some(ClientMsg::Output(Output { data: output_data })),
    })
    .await?;

    Ok(())
}
