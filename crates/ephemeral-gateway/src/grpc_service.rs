use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::{wrappers::ReceiverStream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use utcp_core::utcp::ephemeral::v1::{
    ephemeral_client_message::Message as ClientMsg, ephemeral_server_message::Message as ServerMsg,
    ephemeral_tools_v1_server::EphemeralToolsV1, ClientLimits, EphemeralClientMessage,
    EphemeralServerMessage, Heartbeat, InvocationResponse, ServerError, ServerWelcome,
    ToolRegistration, ToolUnregistration,
};

use crate::auth::AuthValidator;
use crate::client_registry::{ClientRegistry, RegisteredTool, ServerMessage};
use crate::types::Config;

/// EphemeralGateway gRPC service implementation
pub struct EphemeralGatewayService {
    config: Arc<Config>,
    registry: Arc<ClientRegistry>,
    auth: Arc<AuthValidator>,
}

impl EphemeralGatewayService {
    pub fn new(
        config: Arc<Config>,
        registry: Arc<ClientRegistry>,
        auth: Arc<AuthValidator>,
    ) -> Self {
        Self {
            config,
            registry,
            auth,
        }
    }
}

#[tonic::async_trait]
impl EphemeralToolsV1 for EphemeralGatewayService {
    type ConnectStream = ReceiverStream<Result<EphemeralServerMessage, Status>>;

    async fn connect(
        &self,
        request: Request<Streaming<EphemeralClientMessage>>,
    ) -> Result<Response<Self::ConnectStream>, Status> {
        tracing::info!("New client connection");

        let mut in_stream = request.into_inner();
        let (tx_to_client, rx_to_client) = mpsc::channel(256);

        let config = self.config.clone();
        let registry = self.registry.clone();
        let auth = self.auth.clone();

        // Spawn task to handle client connection
        tokio::spawn(async move {
            if let Err(e) = handle_client_connection(
                &mut in_stream,
                tx_to_client.clone(),
                config,
                registry,
                auth,
            )
            .await
            {
                tracing::error!("Client connection error: {}", e);
                let _ = tx_to_client
                    .send(Ok(EphemeralServerMessage {
                        message: Some(ServerMsg::Error(ServerError {
                            error_code: "CONNECTION_ERROR".to_string(),
                            error_message: e.to_string(),
                            fatal: true,
                        })),
                    }))
                    .await;
            }
        });

        Ok(Response::new(ReceiverStream::new(rx_to_client)))
    }
}

/// Handle individual client connection
async fn handle_client_connection(
    in_stream: &mut Streaming<EphemeralClientMessage>,
    tx_to_client: mpsc::Sender<Result<EphemeralServerMessage, Status>>,
    config: Arc<Config>,
    registry: Arc<ClientRegistry>,
    auth: Arc<AuthValidator>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Wait for ClientHello
    let hello_msg = in_stream
        .next()
        .await
        .ok_or("Client disconnected before hello")??;

    let hello = match hello_msg.message {
        Some(ClientMsg::Hello(h)) => h,
        _ => {
            return Err("Expected ClientHello as first message".into());
        }
    };

    tracing::info!(
        "Received ClientHello: session_id={:?}, tenant_id={:?}",
        hello.session_id,
        hello.tenant_id
    );

    // Authenticate
    let auth_result = auth
        .validate(&hello.auth_token)
        .map_err(|e| format!("Authentication failed: {}", e))?;

    tracing::info!("Client authenticated: user_id={}", auth_result.user_id);

    // Validate scope consistency
    let session_id = if hello.session_id.is_empty() {
        auth_result.session_id
    } else {
        Some(hello.session_id)
    };

    let tenant_id = if hello.tenant_id.is_empty() {
        auth_result.tenant_id
    } else {
        Some(hello.tenant_id)
    };

    // At least one scope must be present
    if session_id.is_none() && tenant_id.is_none() {
        return Err("Either session_id or tenant_id must be provided".into());
    }

    // Generate client ID
    let client_id = Uuid::new_v4().to_string();

    // Create internal message channel for server → client messages
    let (internal_tx, mut internal_rx) = mpsc::channel::<ServerMessage>(256);

    // Register client in registry
    registry.register_client(
        client_id.clone(),
        session_id.clone(),
        tenant_id.clone(),
        hello.metadata,
        internal_tx,
        config.rate_limit_per_client,
    )?;

    tracing::info!("Client registered: client_id={}", client_id);

    // Send ServerWelcome
    let welcome = ServerWelcome {
        client_id: client_id.clone(),
        protocol_version: config.protocol_version.clone(),
        heartbeat_interval_secs: config.heartbeat_interval_secs,
        server_time_unix_ms: chrono::Utc::now().timestamp_millis(),
        limits: Some(ClientLimits {
            max_tools: config.max_tools_per_client,
            rate_limit_per_min: config.rate_limit_per_client,
            max_invocation_timeout_secs: config.max_invocation_timeout_secs,
        }),
    };

    tx_to_client
        .send(Ok(EphemeralServerMessage {
            message: Some(ServerMsg::Welcome(welcome)),
        }))
        .await?;

    tracing::info!("Sent ServerWelcome to client: {}", client_id);

    // Spawn task to forward internal messages to client
    let tx_to_client_clone = tx_to_client.clone();
    let forward_task = tokio::spawn(async move {
        while let Some(msg) = internal_rx.recv().await {
            let proto_msg = match msg {
                ServerMessage::InvocationRequest(req) => EphemeralServerMessage {
                    message: Some(ServerMsg::Request(
                        utcp_core::utcp::ephemeral::v1::InvocationRequest {
                            invocation_id: req.invocation_id,
                            tool_name: req.tool_name,
                            parameters: req.parameters,
                            priority: req.priority,
                            timeout_ms: req.timeout_ms,
                            context: req.context,
                        },
                    )),
                },
                ServerMessage::Cancellation(cancel) => EphemeralServerMessage {
                    message: Some(ServerMsg::Cancel(
                        utcp_core::utcp::ephemeral::v1::CancellationRequest {
                            invocation_id: cancel.invocation_id,
                            reason: cancel.reason,
                        },
                    )),
                },
                ServerMessage::Error(err) => EphemeralServerMessage {
                    message: Some(ServerMsg::Error(ServerError {
                        error_code: err.error_code,
                        error_message: err.error_message,
                        fatal: err.fatal,
                    })),
                },
                _ => continue,
            };

            if tx_to_client_clone.send(Ok(proto_msg)).await.is_err() {
                break;
            }
        }
    });

    // Handle incoming messages from client
    while let Some(result) = in_stream.next().await {
        let msg = result?;

        match msg.message {
            Some(ClientMsg::RegisterTool(reg)) => {
                handle_tool_registration(&client_id, reg, &registry, &config).await?;
            }

            Some(ClientMsg::UnregisterTool(unreg)) => {
                handle_tool_unregistration(&client_id, unreg, &registry).await?;
            }

            Some(ClientMsg::Response(resp)) => {
                handle_invocation_response(&client_id, resp, &registry).await?;
            }

            Some(ClientMsg::Heartbeat(hb)) => {
                handle_heartbeat(&client_id, hb, &registry).await?;
            }

            Some(ClientMsg::Hello(_)) => {
                tracing::warn!("Received duplicate ClientHello from {}", client_id);
            }

            None => {
                tracing::warn!("Received empty message from {}", client_id);
            }
        }
    }

    // Client disconnected
    tracing::info!("Client disconnected: {}", client_id);
    registry.unregister_client(&client_id);
    forward_task.abort();

    Ok(())
}

/// Handle tool registration
async fn handle_tool_registration(
    client_id: &str,
    reg: ToolRegistration,
    registry: &Arc<ClientRegistry>,
    config: &Arc<Config>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing::info!("Client {} registering tool: {}", client_id, reg.tool_name);

    // Add "ephemeral." prefix
    let full_tool_name = format!("ephemeral.{}", reg.tool_name);

    let tool = RegisteredTool {
        tool_name: reg.tool_name.clone(),
        full_tool_name,
        interface: reg.interface.ok_or("Tool interface required")?,
        capabilities: reg.capabilities,
        tags: reg.tags,
        metadata_v2: reg.metadata_v2,
        registered_at: chrono::Utc::now(),
    };

    registry.register_tool(client_id, tool)?;

    Ok(())
}

/// Handle tool unregistration
async fn handle_tool_unregistration(
    client_id: &str,
    unreg: ToolUnregistration,
    registry: &Arc<ClientRegistry>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing::info!(
        "Client {} unregistering tool: {}",
        client_id,
        unreg.tool_name
    );

    registry.unregister_tool(client_id, &unreg.tool_name)?;

    Ok(())
}

/// Handle invocation response
async fn handle_invocation_response(
    client_id: &str,
    resp: InvocationResponse,
    registry: &Arc<ClientRegistry>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use utcp_core::utcp::ephemeral::v1::invocation_response::Payload;

    let client = registry.get_client(client_id).ok_or("Client not found")?;

    let invocation = client
        .active_invocations
        .get(&resp.invocation_id)
        .ok_or("Invocation not found")?;

    let response = match resp.payload {
        Some(Payload::Started(s)) => crate::client_registry::InvocationResponse::Started {
            estimated_duration_ms: s.estimated_duration_ms,
            message: if s.message.is_empty() {
                None
            } else {
                Some(s.message)
            },
        },

        Some(Payload::Partial(p)) => crate::client_registry::InvocationResponse::Partial {
            data: p.data,
            progress: p.progress,
        },

        Some(Payload::Output(o)) => crate::client_registry::InvocationResponse::Output {
            data: o.data,
            metadata: o.metadata,
        },

        Some(Payload::Failure(f)) => crate::client_registry::InvocationResponse::Failure {
            error_code: f.error_code,
            error_message: f.error_message,
            details: if f.details.is_empty() {
                None
            } else {
                Some(f.details)
            },
        },

        Some(Payload::Log(l)) => crate::client_registry::InvocationResponse::Log {
            level: l.level,
            message: l.message,
            timestamp_ms: l.timestamp_ms,
        },

        None => {
            return Err("Empty invocation response payload".into());
        }
    };

    // Forward to response channel
    invocation.response_tx.send(response).await?;

    // Remove completed invocations
    if matches!(
        resp.payload,
        Some(Payload::Output(_)) | Some(Payload::Failure(_))
    ) {
        client.active_invocations.remove(&resp.invocation_id);
    }

    Ok(())
}

/// Handle heartbeat
async fn handle_heartbeat(
    client_id: &str,
    _hb: Heartbeat,
    registry: &Arc<ClientRegistry>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    registry.update_heartbeat(client_id);
    Ok(())
}
