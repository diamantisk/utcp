use anyhow::Result;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::RwLock;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};
use uuid::Uuid;

mod types;
use types::*;

#[derive(Clone)]
struct AppState {
    orchestrator_url: String,
    sessions: Arc<RwLock<std::collections::HashMap<String, SessionInfo>>>,
}

#[derive(Clone)]
struct SessionInfo {
    session_id: String,
    user_id: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let orchestrator_url =
        std::env::var("ORCHESTRATOR_URL").unwrap_or_else(|_| "http://127.0.0.1:8000".to_string());

    let listen_addr =
        std::env::var("CHAT_LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());

    info!(orchestrator_url = %orchestrator_url, listen_addr = %listen_addr, "chat-websocket-server starting");

    let state = AppState {
        orchestrator_url,
        sessions: Arc::new(RwLock::new(std::collections::HashMap::new())),
    };

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .route("/api/health", get(health_handler))
        .layer(cors)
        .with_state(state);

    let addr: SocketAddr = listen_addr.parse()?;
    info!("WebSocket server listening on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

async fn health_handler() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "ok",
        "service": "chat-websocket-server"
    }))
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: AppState) {
    let (mut sender, mut receiver) = socket.split();
    let session_id = Uuid::now_v7().to_string();

    info!(session_id = %session_id, "WebSocket connection established");

    // Store session
    {
        let mut sessions = state.sessions.write().await;
        sessions.insert(
            session_id.clone(),
            SessionInfo {
                session_id: session_id.clone(),
                user_id: None,
            },
        );
    }

    // Send welcome message
    let welcome = ChatMessage {
        r#type: "system".to_string(),
        content: Some("Connected to UTCP Chat".to_string()),
        partial: None,
        metadata: Some(serde_json::json!({
            "session_id": session_id,
        })),
        error: None,
    };

    if let Ok(json) = serde_json::to_string(&welcome) {
        let _ = sender.send(Message::Text(json)).await;
    }

    // Process incoming messages
    while let Some(msg) = receiver.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                match serde_json::from_str::<ChatRequest>(&text) {
                    Ok(request) => {
                        let state_clone = state.clone();
                        let session_id_clone = session_id.clone();

                        // Handle chat message by calling orchestrator
                        match handle_chat_message(state_clone, session_id_clone, request).await {
                            Ok(response) => {
                                if let Ok(json) = serde_json::to_string(&response) {
                                    if sender.send(Message::Text(json)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Err(e) => {
                                error!(error = ?e, "Chat message handling failed");
                                let error_msg = ChatMessage {
                                    r#type: "error".to_string(),
                                    content: None,
                                    partial: None,
                                    metadata: None,
                                    error: Some(format!("Error: {}", e)),
                                };
                                if let Ok(json) = serde_json::to_string(&error_msg) {
                                    let _ = sender.send(Message::Text(json)).await;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        warn!(error = ?e, "Failed to parse chat request");
                        let error_msg = ChatMessage {
                            r#type: "error".to_string(),
                            content: None,
                            partial: None,
                            metadata: None,
                            error: Some(format!("Invalid request: {}", e)),
                        };
                        if let Ok(json) = serde_json::to_string(&error_msg) {
                            let _ = sender.send(Message::Text(json)).await;
                        }
                    }
                }
            }
            Ok(Message::Close(_)) => {
                info!(session_id = %session_id, "WebSocket connection closed");
                break;
            }
            Ok(Message::Ping(data)) => {
                let _ = sender.send(Message::Pong(data)).await;
            }
            Ok(_) => {}
            Err(e) => {
                error!(error = ?e, "WebSocket error");
                break;
            }
        }
    }

    // Cleanup session
    {
        let mut sessions = state.sessions.write().await;
        sessions.remove(&session_id);
    }

    info!(session_id = %session_id, "WebSocket handler terminated");
}

async fn handle_chat_message(
    state: AppState,
    session_id: String,
    request: ChatRequest,
) -> Result<ChatMessage> {
    info!(session_id = %session_id, message = %request.message, "Handling chat message");

    // Call orchestrator's execute_flow API
    let client = reqwest::Client::new();

    let orchestrator_request = serde_json::json!({
        "flow_name": "chat_agent.v1",
        "inputs": {
            "user_message": request.message,
            "session_id": session_id,
            "max_iterations": request.max_iterations.unwrap_or(5)
        }
    });

    let url = format!("{}/api/flows/execute", state.orchestrator_url);

    info!(url = %url, "Calling orchestrator");

    let response = client.post(&url).json(&orchestrator_request).send().await?;

    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        anyhow::bail!("Orchestrator error {}: {}", status, body);
    }

    let flow_result: serde_json::Value = response.json().await?;

    info!(result = ?flow_result, "Orchestrator response received");

    // Extract response from flow output
    let response_text = flow_result
        .get("outputs")
        .and_then(|o| o.get("response"))
        .and_then(|r| r.as_str())
        .unwrap_or("No response")
        .to_string();

    let tools_used = flow_result
        .get("outputs")
        .and_then(|o| o.get("tools_used"))
        .and_then(|t| t.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let iterations = flow_result
        .get("outputs")
        .and_then(|o| o.get("iterations"))
        .and_then(|i| i.as_i64())
        .unwrap_or(0);

    Ok(ChatMessage {
        r#type: "response".to_string(),
        content: Some(response_text),
        partial: None,
        metadata: Some(serde_json::json!({
            "session_id": session_id,
            "tools_used": tools_used,
            "iterations": iterations
        })),
        error: None,
    })
}
