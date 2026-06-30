use axum::{
    extract::{
        ws::{Message, WebSocket},
        State, WebSocketUpgrade,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use std::sync::Arc;
use tokio::sync::mpsc;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

use crate::auth::AuthValidator;
use crate::client_registry::{ClientRegistry, RegisteredTool, ServerMessage};
use crate::types::Config;

/// WebSocket application state
#[derive(Clone)]
struct WsState {
    config: Arc<Config>,
    registry: Arc<ClientRegistry>,
    auth: Arc<AuthValidator>,
}

/// Run WebSocket server
pub async fn run_websocket_server(
    config: Arc<Config>,
    registry: Arc<ClientRegistry>,
    auth: Arc<AuthValidator>,
) -> Result<(), Box<dyn std::error::Error>> {
    let state = WsState {
        config: config.clone(),
        registry,
        auth,
    };

    let app = Router::new()
        .route("/", get(ws_handler))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = config.websocket_addr.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;

    tracing::info!("WebSocket server listening on {}", addr);

    axum::serve(listener, app).await?;

    Ok(())
}

/// WebSocket upgrade handler
async fn ws_handler(ws: WebSocketUpgrade, State(state): State<WsState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_connection(socket, state))
}

/// Handle individual WebSocket connection
async fn handle_ws_connection(socket: WebSocket, state: WsState) {
    let (mut ws_tx, mut ws_rx) = socket.split();

    // Wait for hello message
    let hello_msg = match ws_rx.recv().await {
        Some(Ok(Message::Text(text))) => text,
        _ => {
            tracing::error!("Client disconnected before hello");
            return;
        }
    };

    let hello: serde_json::Value = match serde_json::from_str(&hello_msg) {
        Ok(v) => v,
        Err(e) => {
            tracing::error!("Failed to parse hello: {}", e);
            return;
        }
    };

    // Validate message type
    if hello.get("type").and_then(|t| t.as_str()) != Some("hello") {
        tracing::error!("Expected hello message");
        return;
    }

    // Extract auth token
    let auth_token = match hello.get("auth_token").and_then(|t| t.as_str()) {
        Some(t) => t,
        None => {
            tracing::error!("Missing auth_token");
            return;
        }
    };

    // Authenticate
    let auth_result = match state.auth.validate(auth_token) {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("Authentication failed: {}", e);
            let error = serde_json::json!({
                "type": "error",
                "error_code": "AUTH_FAILED",
                "error_message": e,
                "fatal": true
            });
            let _ = ws_tx.send(Message::Text(error.to_string())).await;
            return;
        }
    };

    tracing::info!(
        "WebSocket client authenticated: user_id={}",
        auth_result.user_id
    );

    // Extract session_id and tenant_id
    let session_id = hello
        .get("session_id")
        .and_then(|s| s.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or(auth_result.session_id);

    let tenant_id = hello
        .get("tenant_id")
        .and_then(|t| t.as_str())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_string())
        .or(auth_result.tenant_id);

    // Validate scopes
    if session_id.is_none() && tenant_id.is_none() {
        tracing::error!("Either session_id or tenant_id required");
        return;
    }

    // Generate client ID
    let client_id = Uuid::new_v4().to_string();

    // Extract metadata
    let metadata = hello
        .get("metadata")
        .and_then(|m| m.as_object())
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                .collect()
        })
        .unwrap_or_default();

    // Create internal message channel
    let (internal_tx, mut internal_rx) = mpsc::channel::<ServerMessage>(256);

    // Register client
    if let Err(e) = state.registry.register_client(
        client_id.clone(),
        session_id.clone(),
        tenant_id.clone(),
        metadata,
        internal_tx,
        state.config.rate_limit_per_client,
    ) {
        tracing::error!("Failed to register client: {}", e);
        return;
    }

    tracing::info!("WebSocket client registered: client_id={}", client_id);

    // Send welcome
    let welcome = serde_json::json!({
        "type": "welcome",
        "client_id": client_id,
        "protocol_version": state.config.protocol_version,
        "heartbeat_interval_secs": state.config.heartbeat_interval_secs,
        "server_time_unix_ms": chrono::Utc::now().timestamp_millis(),
        "limits": {
            "max_tools": state.config.max_tools_per_client,
            "rate_limit_per_min": state.config.rate_limit_per_client,
            "max_invocation_timeout_secs": state.config.max_invocation_timeout_secs
        }
    });

    if ws_tx
        .send(Message::Text(welcome.to_string()))
        .await
        .is_err()
    {
        tracing::error!("Failed to send welcome");
        state.registry.unregister_client(&client_id);
        return;
    }

    // Spawn task to forward internal messages to WebSocket
    let client_id_clone = client_id.clone();
    let forward_task = tokio::spawn(async move {
        while let Some(msg) = internal_rx.recv().await {
            let json_msg = match msg {
                ServerMessage::InvocationRequest(req) => serde_json::json!({
                    "type": "invoke",
                    "invocation_id": req.invocation_id,
                    "tool_name": req.tool_name,
                    "parameters": req.parameters,
                    "priority": req.priority,
                    "timeout_ms": req.timeout_ms,
                    "context": req.context
                }),
                ServerMessage::Cancellation(cancel) => serde_json::json!({
                    "type": "cancel",
                    "invocation_id": cancel.invocation_id,
                    "reason": cancel.reason
                }),
                ServerMessage::Error(err) => serde_json::json!({
                    "type": "error",
                    "error_code": err.error_code,
                    "error_message": err.error_message,
                    "fatal": err.fatal
                }),
                _ => continue,
            };

            if ws_tx
                .send(Message::Text(json_msg.to_string()))
                .await
                .is_err()
            {
                tracing::error!(
                    "Failed to send message to WebSocket client: {}",
                    client_id_clone
                );
                break;
            }
        }
    });

    // Handle incoming messages
    while let Some(result) = ws_rx.recv().await {
        let text = match result {
            Ok(Message::Text(t)) => t,
            Ok(Message::Close(_)) => break,
            Ok(Message::Ping(data)) => {
                let _ = ws_tx.send(Message::Pong(data)).await;
                continue;
            }
            _ => continue,
        };

        let msg: serde_json::Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                tracing::error!("Failed to parse message: {}", e);
                continue;
            }
        };

        let msg_type = msg.get("type").and_then(|t| t.as_str());

        match msg_type {
            Some("register_tool") => {
                if let Err(e) = handle_ws_register_tool(&client_id, &msg, &state).await {
                    tracing::error!("Failed to register tool: {}", e);
                }
            }

            Some("unregister_tool") => {
                if let Err(e) = handle_ws_unregister_tool(&client_id, &msg, &state).await {
                    tracing::error!("Failed to unregister tool: {}", e);
                }
            }

            Some("response") => {
                if let Err(e) = handle_ws_response(&client_id, &msg, &state).await {
                    tracing::error!("Failed to handle response: {}", e);
                }
            }

            Some("heartbeat") => {
                state.registry.update_heartbeat(&client_id);
            }

            _ => {
                tracing::warn!("Unknown message type: {:?}", msg_type);
            }
        }
    }

    // Client disconnected
    tracing::info!("WebSocket client disconnected: {}", client_id);
    state.registry.unregister_client(&client_id);
    forward_task.abort();
}

/// Handle tool registration from WebSocket
async fn handle_ws_register_tool(
    client_id: &str,
    msg: &serde_json::Value,
    state: &WsState,
) -> Result<(), String> {
    let tool_name = msg
        .get("tool_name")
        .and_then(|t| t.as_str())
        .ok_or("Missing tool_name")?;

    let interface_json = msg.get("interface").ok_or("Missing interface")?;

    // Convert JSON to ToolInterface (simplified, would need proper conversion)
    let interface =
        serde_json::from_value::<utcp_core::utcp::v1::ToolInterface>(interface_json.clone())
            .map_err(|e| format!("Invalid interface: {}", e))?;

    let capabilities = msg
        .get("capabilities")
        .and_then(|c| serde_json::from_value(c.clone()).ok());

    let tags = msg
        .get("tags")
        .and_then(|t| t.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    let metadata_v2 = msg
        .get("metadata_v2")
        .and_then(|m| serde_json::from_value(m.clone()).ok());

    let full_tool_name = format!("ephemeral.{}", tool_name);

    let tool = RegisteredTool {
        tool_name: tool_name.to_string(),
        full_tool_name,
        interface,
        capabilities,
        tags,
        metadata_v2,
        registered_at: chrono::Utc::now(),
    };

    state.registry.register_tool(client_id, tool)?;

    Ok(())
}

/// Handle tool unregistration from WebSocket
async fn handle_ws_unregister_tool(
    client_id: &str,
    msg: &serde_json::Value,
    state: &WsState,
) -> Result<(), String> {
    let tool_name = msg
        .get("tool_name")
        .and_then(|t| t.as_str())
        .ok_or("Missing tool_name")?;

    state.registry.unregister_tool(client_id, tool_name)?;

    Ok(())
}

/// Handle invocation response from WebSocket
async fn handle_ws_response(
    client_id: &str,
    msg: &serde_json::Value,
    state: &WsState,
) -> Result<(), String> {
    let invocation_id = msg
        .get("invocation_id")
        .and_then(|i| i.as_str())
        .ok_or("Missing invocation_id")?;

    let response_type = msg
        .get("response_type")
        .and_then(|t| t.as_str())
        .ok_or("Missing response_type")?;

    let client = state
        .registry
        .get_client(client_id)
        .ok_or("Client not found")?;

    let invocation = client
        .active_invocations
        .get(invocation_id)
        .ok_or("Invocation not found")?;

    let response = match response_type {
        "started" => crate::client_registry::InvocationResponse::Started {
            estimated_duration_ms: msg
                .get("estimated_duration_ms")
                .and_then(|d| d.as_u64())
                .unwrap_or(0),
            message: msg
                .get("message")
                .and_then(|m| m.as_str())
                .map(|s| s.to_string()),
        },

        "partial" => crate::client_registry::InvocationResponse::Partial {
            data: msg
                .get("data")
                .and_then(|d| d.as_str())
                .ok_or("Missing data")?
                .to_string(),
            progress: msg.get("progress").and_then(|p| p.as_u64()).unwrap_or(0) as u32,
        },

        "output" => crate::client_registry::InvocationResponse::Output {
            data: msg
                .get("data")
                .and_then(|d| d.as_str())
                .ok_or("Missing data")?
                .to_string(),
            metadata: msg
                .get("metadata")
                .and_then(|m| m.as_object())
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                        .collect()
                })
                .unwrap_or_default(),
        },

        "failure" => crate::client_registry::InvocationResponse::Failure {
            error_code: msg
                .get("error_code")
                .and_then(|e| e.as_str())
                .ok_or("Missing error_code")?
                .to_string(),
            error_message: msg
                .get("error_message")
                .and_then(|e| e.as_str())
                .ok_or("Missing error_message")?
                .to_string(),
            details: msg
                .get("details")
                .and_then(|d| d.as_str())
                .map(|s| s.to_string()),
        },

        "log" => crate::client_registry::InvocationResponse::Log {
            level: msg
                .get("level")
                .and_then(|l| l.as_str())
                .ok_or("Missing level")?
                .to_string(),
            message: msg
                .get("message")
                .and_then(|m| m.as_str())
                .ok_or("Missing message")?
                .to_string(),
            timestamp_ms: msg
                .get("timestamp_ms")
                .and_then(|t| t.as_i64())
                .unwrap_or_else(|| chrono::Utc::now().timestamp_millis()),
        },

        _ => return Err(format!("Unknown response type: {}", response_type)),
    };

    invocation
        .response_tx
        .send(response)
        .await
        .map_err(|e| format!("Failed to send response: {}", e))?;

    // Remove completed invocations
    if matches!(response_type, "output" | "failure") {
        client.active_invocations.remove(invocation_id);
    }

    Ok(())
}
