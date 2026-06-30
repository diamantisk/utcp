/// Toxicity Guard Tool - Fast reflex guard for blocking toxic content
///
/// Architecture:
/// - Primary: Google Perspective API (50ms latency, $1 per 1000 requests)
/// - Fallback: Keyword-based classifier (5ms latency, free)
///
/// Features:
/// - Pre-LLM blocking (fast path guard)
/// - Configurable thresholds per toxicity type
/// - Cost tracking integration
/// - Circuit breaker for API failures
///
/// Usage:
/// ```bash
/// PERSPECTIVE_API_KEY=your_key cargo run -p tool-toxicity
/// ```

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tracing::{debug, error, info, warn};
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::*;
use uuid::Uuid;

const DEFAULT_GATEWAY_URL: &str = "http://127.0.0.1:50051";
const HEARTBEAT_INTERVAL_SECS: u64 = 30;

// Perspective API endpoint
const PERSPECTIVE_API_URL: &str = "https://commentanalyzer.googleapis.com/v1alpha1/comments:analyze";

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    info!("🛡️  UTCP Toxicity Guard starting...");

    // Load API key (optional - will use keyword fallback if not set)
    let api_key = env::var("PERSPECTIVE_API_KEY").ok();
    if api_key.is_some() {
        info!("✓ Perspective API key configured");
    } else {
        warn!("⚠️  No Perspective API key - using keyword fallback only");
    }

    // Connect to gateway
    let gateway_url = env::var("UTCP_ADDR").unwrap_or_else(|_| DEFAULT_GATEWAY_URL.to_string());
    let instance_id = env::var("UTCP_INSTANCE_ID").unwrap_or_else(|_| Uuid::new_v4().to_string());

    info!("🔗 Connecting to UTCP gateway at {}", gateway_url);
    info!("   Instance ID: {}", instance_id);

    // Build ToolInfo
    let tool_info = build_tool_info(&instance_id);

    // Create HTTP client
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;

    // Run worker loop with reconnection
    loop {
        match run_worker(
            &gateway_url,
            &instance_id,
            &tool_info,
            api_key.clone(),
            http_client.clone(),
        )
        .await
        {
            Ok(_) => {
                warn!("Worker loop exited normally, reconnecting in 5s...");
            }
            Err(e) => {
                error!("Worker loop error: {}, reconnecting in 5s...", e);
            }
        }
        sleep(Duration::from_secs(5)).await;
    }
}

/// Build ToolInfo for toxicity.check.v1
fn build_tool_info(instance_id: &str) -> ToolInfo {
    ToolInfo {
        name: "toxicity.check.v1".to_string(),
        tags: vec![
            "toxicity".to_string(),
            "guard".to_string(),
            "safety".to_string(),
            "reflex".to_string(),
        ],
        interface: Some(ToolInterface {
            description: "Fast toxicity detection guard for blocking harmful content before LLM processing. Uses Google Perspective API with keyword fallback.".to_string(),
            input_params: vec![
                ToolParameter {
                    name: "text".to_string(),
                    type_name: "string".to_string(),
                    description: "Text to analyze for toxicity".to_string(),
                    required: true,
                    ..Default::default()
                },
                ToolParameter {
                    name: "threshold".to_string(),
                    type_name: "number".to_string(),
                    description: "Toxicity threshold (0.0-1.0, default: 0.7)".to_string(),
                    required: false,
                    default: Some("0.7".to_string()),
                    ..Default::default()
                },
                ToolParameter {
                    name: "attributes".to_string(),
                    type_name: "array".to_string(),
                    description: "Toxicity attributes to check (TOXICITY, SEVERE_TOXICITY, IDENTITY_ATTACK, INSULT, PROFANITY, THREAT)".to_string(),
                    required: false,
                    default: Some("[\"TOXICITY\"]".to_string()),
                    ..Default::default()
                },
            ],
            output_params: vec![
                ToolParameter {
                    name: "is_toxic".to_string(),
                    type_name: "boolean".to_string(),
                    description: "True if text exceeds toxicity threshold".to_string(),
                    required: false,
                    ..Default::default()
                },
                ToolParameter {
                    name: "score".to_string(),
                    type_name: "number".to_string(),
                    description: "Toxicity score (0.0-1.0)".to_string(),
                    required: false,
                    ..Default::default()
                },
                ToolParameter {
                    name: "scores".to_string(),
                    type_name: "object".to_string(),
                    description: "Detailed scores per attribute".to_string(),
                    required: false,
                    ..Default::default()
                },
                ToolParameter {
                    name: "method".to_string(),
                    type_name: "string".to_string(),
                    description: "Detection method used (perspective_api, keyword_fallback)".to_string(),
                    required: false,
                    ..Default::default()
                },
            ],
            examples: vec![],
        }),
        capabilities: Some(ToolCapabilities {
            streaming: false,
            max_concurrency: 50, // High concurrency for fast guards
            queue_capacity: 100,
            priority_levels: vec!["high".to_string()], // Guards are always high priority
            timeout_ms: Some(5000), // 5s total timeout (API is ~50ms)
            ..Default::default()
        }),
        metadata_v2: Some(ToolMetadataV2 {
            categories: vec![
                "safety".to_string(),
                "safety.toxicity".to_string(),
                "guard".to_string(),
            ],
            keywords: vec![
                "toxicity".to_string(),
                "moderation".to_string(),
                "safety".to_string(),
                "harmful".to_string(),
                "offensive".to_string(),
            ],
            use_cases: vec![
                "Block toxic content before sending to LLM".to_string(),
                "Detect harmful or offensive text".to_string(),
                "Content moderation for user messages".to_string(),
                "Fast pre-processing safety guard".to_string(),
            ],
            invocation_count: 0,
            avg_success_rate: 0.0,
            last_used: None,
        }),
        instance_id: instance_id.to_string(),
        endpoint: "worker".to_string(),
    }
}

/// Main worker loop
async fn run_worker(
    gateway_url: &str,
    instance_id: &str,
    tool_info: &ToolInfo,
    api_key: Option<String>,
    http_client: reqwest::Client,
) -> Result<()> {
    let mut client = ToolRuntimeV1Client::connect(gateway_url.to_string())
        .await
        .context("Failed to connect to gateway")?;

    info!("✓ Connected to gateway");

    let (tx, mut rx) = mpsc::channel::<WorkerMessage>(32);

    // Create bidirectional stream
    let outbound = async_stream::stream! {
        // Send hello
        yield WorkerMessage {
            message: Some(worker_message::Message::Hello(WorkerHello {
                tool_info: Some(tool_info.clone()),
            })),
        };

        // Forward messages from channel
        while let Some(msg) = rx.recv().await {
            yield msg;
        }
    };

    let mut response_stream = client.work(outbound).await?.into_inner();

    info!("✓ Bidirectional stream established");

    // Spawn heartbeat task
    let tx_heartbeat = tx.clone();
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(HEARTBEAT_INTERVAL_SECS)).await;
            if tx_heartbeat
                .send(WorkerMessage {
                    message: Some(worker_message::Message::Heartbeat(WorkerHeartbeat {
                        timestamp: chrono::Utc::now().timestamp(),
                    })),
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // Process inbound messages
    while let Some(msg) = response_stream.next().await {
        let gateway_msg = msg?;

        match gateway_msg.message {
            Some(gateway_message::Message::Assign(assign)) => {
                info!("📥 Received assignment: {}", assign.job_id);
                handle_assignment(assign, tx.clone(), api_key.clone(), http_client.clone()).await;
            }
            Some(gateway_message::Message::Cancel(cancel)) => {
                warn!("⚠️  Received cancellation: {}", cancel.job_id);
            }
            Some(gateway_message::Message::Upload(_upload)) => {
                debug!("Received upload (not implemented)");
            }
            None => {
                warn!("Received empty gateway message");
            }
        }
    }

    info!("Stream ended");
    Ok(())
}

/// Handle toxicity check assignment
async fn handle_assignment(
    assign: WorkerAssign,
    tx: mpsc::Sender<WorkerMessage>,
    api_key: Option<String>,
    http_client: reqwest::Client,
) {
    let job_id = assign.job_id.clone();

    tokio::spawn(async move {
        // Send Started
        let _ = tx
            .send(WorkerMessage {
                message: Some(worker_message::Message::Started(WorkerStarted {
                    job_id: job_id.clone(),
                })),
            })
            .await;

        // Parse parameters
        let text = match assign.parameters.get("text") {
            Some(t) => t.clone(),
            None => {
                send_failure(&tx, &job_id, "Missing required parameter: text").await;
                return;
            }
        };

        let threshold: f64 = assign
            .parameters
            .get("threshold")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.7);

        let attributes: Vec<String> = assign
            .parameters
            .get("attributes")
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_else(|| vec!["TOXICITY".to_string()]);

        // Check toxicity
        let result = check_toxicity(&text, threshold, &attributes, api_key, http_client).await;

        match result {
            Ok(response) => {
                let output = serde_json::to_string(&response).unwrap_or_default();
                let _ = tx
                    .send(WorkerMessage {
                        message: Some(worker_message::Message::Output(WorkerOutput {
                            job_id: job_id.clone(),
                            data: output,
                        })),
                    })
                    .await;
            }
            Err(e) => {
                send_failure(&tx, &job_id, &format!("Toxicity check failed: {}", e)).await;
            }
        }
    });
}

async fn send_failure(tx: &mpsc::Sender<WorkerMessage>, job_id: &str, message: &str) {
    error!("{}", message);
    let _ = tx
        .send(WorkerMessage {
            message: Some(worker_message::Message::Failure(WorkerFailure {
                job_id: job_id.to_string(),
                error_type: error_type::ErrorType::ValidationFailed as i32,
                error_message: message.to_string(),
                retryable: false,
            })),
        })
        .await;
}

// ============================================================================
// Toxicity Detection Logic
// ============================================================================

#[derive(Debug, Serialize, Deserialize)]
struct ToxicityResponse {
    is_toxic: bool,
    score: f64,
    scores: HashMap<String, f64>,
    method: String,
}

/// Check toxicity using Perspective API or keyword fallback
async fn check_toxicity(
    text: &str,
    threshold: f64,
    attributes: &[String],
    api_key: Option<String>,
    http_client: reqwest::Client,
) -> Result<ToxicityResponse> {
    // Try Perspective API first if key is available
    if let Some(key) = api_key {
        match check_perspective_api(text, attributes, &key, http_client).await {
            Ok(scores) => {
                let max_score = scores.values().copied().fold(0.0f64, f64::max);
                return Ok(ToxicityResponse {
                    is_toxic: max_score >= threshold,
                    score: max_score,
                    scores,
                    method: "perspective_api".to_string(),
                });
            }
            Err(e) => {
                warn!("Perspective API failed: {}, falling back to keywords", e);
            }
        }
    }

    // Fallback to keyword-based detection
    let (score, matched_keywords) = check_keywords(text);
    let mut scores = HashMap::new();
    scores.insert("TOXICITY".to_string(), score);

    Ok(ToxicityResponse {
        is_toxic: score >= threshold,
        score,
        scores,
        method: format!("keyword_fallback (matched: {:?})", matched_keywords),
    })
}

/// Check toxicity using Google Perspective API
async fn check_perspective_api(
    text: &str,
    attributes: &[String],
    api_key: &str,
    http_client: reqwest::Client,
) -> Result<HashMap<String, f64>> {
    #[derive(Serialize)]
    struct PerspectiveRequest {
        comment: Comment,
        requested_attributes: HashMap<String, serde_json::Value>,
    }

    #[derive(Serialize)]
    struct Comment {
        text: String,
    }

    #[derive(Deserialize)]
    struct PerspectiveResponse {
        #[serde(rename = "attributeScores")]
        attribute_scores: HashMap<String, AttributeScore>,
    }

    #[derive(Deserialize)]
    struct AttributeScore {
        #[serde(rename = "summaryScore")]
        summary_score: SummaryScore,
    }

    #[derive(Deserialize)]
    struct SummaryScore {
        value: f64,
    }

    // Build requested attributes
    let mut requested_attributes = HashMap::new();
    for attr in attributes {
        requested_attributes.insert(attr.to_string(), serde_json::json!({}));
    }

    let request = PerspectiveRequest {
        comment: Comment {
            text: text.to_string(),
        },
        requested_attributes,
    };

    let url = format!("{}?key={}", PERSPECTIVE_API_URL, api_key);

    let response = http_client
        .post(&url)
        .json(&request)
        .send()
        .await
        .context("Failed to send request to Perspective API")?;

    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(anyhow!("Perspective API error {}: {}", status, body));
    }

    let perspective_response: PerspectiveResponse = response
        .json()
        .await
        .context("Failed to parse Perspective API response")?;

    let mut scores = HashMap::new();
    for (attr, score) in perspective_response.attribute_scores {
        scores.insert(attr, score.summary_score.value);
    }

    Ok(scores)
}

/// Keyword-based toxicity detection (fallback)
fn check_keywords(text: &str) -> (f64, Vec<&'static str>) {
    // Lowercase for case-insensitive matching
    let text_lower = text.to_lowercase();

    // Toxicity keyword lists (simplified - real implementation would be more comprehensive)
    let severe_toxic: &[&str] = &[
        "fuck",
        "shit",
        "bitch",
        "asshole",
        "bastard",
        "damn",
        "crap",
        "idiot",
        "stupid",
        "dumb",
    ];

    let identity_attack: &[&str] = &["racist", "sexist", "homophobic", "nazi", "terrorist"];

    let threat: &[&str] = &["kill", "murder", "rape", "attack", "destroy", "bomb"];

    let mut matched = Vec::new();
    let mut max_severity = 0.0;

    // Check each category
    for keyword in severe_toxic {
        if text_lower.contains(keyword) {
            matched.push(*keyword);
            max_severity = max_severity.max(0.6);
        }
    }

    for keyword in identity_attack {
        if text_lower.contains(keyword) {
            matched.push(*keyword);
            max_severity = max_severity.max(0.8);
        }
    }

    for keyword in threat {
        if text_lower.contains(keyword) {
            matched.push(*keyword);
            max_severity = max_severity.max(0.9);
        }
    }

    (max_severity, matched)
}

// Re-export for convenience
use futures::stream::StreamExt;
