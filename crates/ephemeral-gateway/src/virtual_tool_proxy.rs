use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::StreamExt;
use tonic::transport::Channel;
use uuid::Uuid;

use utcp_core::utcp::v1::{
    tool_runtime_v1_client::ToolRuntimeV1Client, worker_message::Message as WorkerMessageEnum,
    DownstreamToWorker, WorkerHello, WorkerMessage, WorkerUpstream,
};

use crate::client_registry::{ClientEvent, ClientRegistry};
use crate::types::Config;

/// VirtualToolProxy connects to UTCP gateway and registers virtual tools
pub struct VirtualToolProxy {
    config: Arc<Config>,
    registry: Arc<ClientRegistry>,
    utcp_client: Option<ToolRuntimeV1Client<Channel>>,
}

impl VirtualToolProxy {
    /// Create a new VirtualToolProxy
    pub fn new(config: Arc<Config>, registry: Arc<ClientRegistry>) -> Self {
        Self {
            config,
            registry,
            utcp_client: None,
        }
    }

    /// Connect to UTCP gateway and start worker stream
    pub async fn connect(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        tracing::info!("Connecting to UTCP gateway at {}", self.config.utcp_addr);

        let channel = Channel::from_shared(self.config.utcp_addr.clone())?
            .connect()
            .await?;

        self.utcp_client = Some(ToolRuntimeV1Client::new(channel));

        Ok(())
    }

    /// Start the worker loop that communicates with UTCP
    pub async fn run(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if self.utcp_client.is_none() {
            self.connect().await?;
        }

        let client = self.utcp_client.as_mut().unwrap();

        // Create bidirectional stream
        let (tx_to_gateway, rx_from_proxy) = mpsc::channel(1024);
        let mut stream = client
            .work(tokio_stream::wrappers::ReceiverStream::new(rx_from_proxy))
            .await?
            .into_inner();

        // Send initial WorkerHello
        // Note: We don't register specific tools here, we'll register them dynamically
        // as clients connect and register their tools
        let hello = WorkerHello {
            instance_id: Uuid::new_v4().to_string(),
            tools: vec![], // Will register tools dynamically
        };

        tx_to_gateway
            .send(WorkerMessage {
                message: Some(WorkerMessageEnum::Hello(hello)),
            })
            .await?;

        tracing::info!("Sent WorkerHello to UTCP gateway");

        // Subscribe to client events
        let mut event_rx = self.registry.subscribe();

        // Handle messages from UTCP (assignments) and client events (tool registrations)
        loop {
            tokio::select! {
                // Messages from UTCP gateway
                Some(Ok(downstream)) = stream.next() => {
                    self.handle_downstream(downstream, &tx_to_gateway).await?;
                }

                // Client events (tool registrations, disconnects)
                Ok(event) = event_rx.recv() => {
                    self.handle_client_event(event, &tx_to_gateway).await?;
                }

                else => {
                    tracing::warn!("UTCP stream closed or no more events");
                    break;
                }
            }
        }

        Ok(())
    }

    /// Handle downstream messages from UTCP (WorkerAssign, Cancel, etc.)
    async fn handle_downstream(
        &self,
        downstream: DownstreamToWorker,
        tx_to_gateway: &mpsc::Sender<WorkerMessage>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use utcp_core::utcp::v1::downstream_to_worker::Message;

        match downstream.message {
            Some(Message::Assign(assign)) => {
                tracing::info!(
                    "Received assignment for invocation_id={}",
                    assign.invocation_id
                );

                // Find client that registered this tool
                let tool_name = &assign.tool_name;

                // Remove "ephemeral." prefix if present
                let tool_name_without_prefix =
                    tool_name.strip_prefix("ephemeral.").unwrap_or(tool_name);

                let client_id = match self.registry.find_client_by_tool(tool_name) {
                    Some(id) => id,
                    None => {
                        tracing::error!("No client found for tool: {}", tool_name);
                        // Send failure upstream
                        self.send_failure(
                            &assign.invocation_id,
                            "NO_CLIENT",
                            "No client available for this tool",
                            tx_to_gateway,
                        )
                        .await?;
                        return Ok(());
                    }
                };

                // Get client session
                let client = match self.registry.get_client(&client_id) {
                    Some(c) => c,
                    None => {
                        tracing::error!("Client not found: {}", client_id);
                        self.send_failure(
                            &assign.invocation_id,
                            "CLIENT_NOT_FOUND",
                            "Client disconnected",
                            tx_to_gateway,
                        )
                        .await?;
                        return Ok(());
                    }
                };

                // Check rate limit
                {
                    let mut limiter = client.rate_limiter.lock();
                    if limiter.check().is_err() {
                        tracing::warn!("Rate limit exceeded for client: {}", client_id);
                        self.send_failure(
                            &assign.invocation_id,
                            "RATE_LIMIT",
                            "Rate limit exceeded",
                            tx_to_gateway,
                        )
                        .await?;
                        return Ok(());
                    }
                }

                // Create response channel
                let (response_tx, mut response_rx) = mpsc::channel(256);

                // Send invocation request to client
                let request = crate::client_registry::InvocationRequestMessage {
                    invocation_id: assign.invocation_id.clone(),
                    tool_name: tool_name_without_prefix.to_string(),
                    parameters: assign.parameters,
                    priority: assign.priority,
                    timeout_ms: assign.timeout_ms,
                    context: assign.context,
                };

                if let Err(e) = client
                    .tx_to_client
                    .send(crate::client_registry::ServerMessage::InvocationRequest(
                        request,
                    ))
                    .await
                {
                    tracing::error!("Failed to send request to client: {}", e);
                    self.send_failure(
                        &assign.invocation_id,
                        "CLIENT_SEND_ERROR",
                        &format!("Failed to send request to client: {}", e),
                        tx_to_gateway,
                    )
                    .await?;
                    return Ok(());
                }

                // Forward responses from client to UTCP
                let invocation_id = assign.invocation_id.clone();
                let tx_to_gateway = tx_to_gateway.clone();
                tokio::spawn(async move {
                    while let Some(response) = response_rx.recv().await {
                        if let Err(e) =
                            Self::forward_response(&invocation_id, response, &tx_to_gateway).await
                        {
                            tracing::error!("Failed to forward response: {}", e);
                            break;
                        }
                    }
                });
            }

            Some(Message::Cancel(cancel)) => {
                tracing::info!(
                    "Received cancellation for invocation_id={}",
                    cancel.invocation_id
                );
                // TODO: Forward cancellation to client
            }

            Some(Message::Upload(upload)) => {
                tracing::debug!("Received upload for invocation_id={}", upload.invocation_id);
                // TODO: Handle upload if needed
            }

            None => {
                tracing::warn!("Received empty downstream message");
            }
        }

        Ok(())
    }

    /// Handle client events (tool registration, disconnection)
    async fn handle_client_event(
        &self,
        event: ClientEvent,
        tx_to_gateway: &mpsc::Sender<WorkerMessage>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        match event {
            ClientEvent::ToolRegistered {
                client_id,
                tool_name,
            } => {
                tracing::info!("Client {} registered tool: {}", client_id, tool_name);

                // Get tool info from registry
                if let Some(client) = self.registry.get_client(&client_id) {
                    let tool_name_without_prefix =
                        tool_name.strip_prefix("ephemeral.").unwrap_or(&tool_name);

                    if let Some(tool) = client.tools.get(tool_name_without_prefix) {
                        // Build scope tags
                        let mut tags = tool.tags.clone();
                        if let Some(session_id) = &client.session_id {
                            tags.push(format!("scope:session:{}", session_id));
                        }
                        if let Some(tenant_id) = &client.tenant_id {
                            tags.push(format!("scope:tenant:{}", tenant_id));
                        }

                        // Register tool in UTCP
                        let tool_info = utcp_core::utcp::v1::ToolInfo {
                            name: tool.full_tool_name.clone(),
                            tags,
                            interface: Some(tool.interface.clone()),
                            capabilities: tool.capabilities.clone(),
                            metadata_v2: tool.metadata_v2.clone(),
                            endpoint: "ephemeral".to_string(),
                        };

                        let upsert = utcp_core::utcp::v1::ToolUpsert {
                            tool: Some(tool_info),
                            instance_id: client_id.clone(),
                            lease_seconds: 300, // 5 minutes
                        };

                        tx_to_gateway
                            .send(WorkerMessage {
                                message: Some(WorkerMessageEnum::Upsert(upsert)),
                            })
                            .await?;

                        tracing::info!("Registered tool in UTCP: {}", tool.full_tool_name);
                    }
                }
            }

            ClientEvent::ToolUnregistered {
                client_id,
                tool_name,
            } => {
                tracing::info!("Client {} unregistered tool: {}", client_id, tool_name);

                // Unregister from UTCP
                let removal = utcp_core::utcp::v1::ToolRemoval {
                    tool_name: tool_name.clone(),
                    instance_id: client_id.clone(),
                };

                tx_to_gateway
                    .send(WorkerMessage {
                        message: Some(WorkerMessageEnum::Removal(removal)),
                    })
                    .await?;

                tracing::info!("Unregistered tool from UTCP: {}", tool_name);
            }

            ClientEvent::Disconnected { client_id } => {
                tracing::info!("Client disconnected: {}", client_id);

                // Get all tools for this client and unregister them
                let tools = self.registry.get_client_tools(&client_id);
                for tool in tools {
                    let removal = utcp_core::utcp::v1::ToolRemoval {
                        tool_name: tool.full_tool_name.clone(),
                        instance_id: client_id.clone(),
                    };

                    tx_to_gateway
                        .send(WorkerMessage {
                            message: Some(WorkerMessageEnum::Removal(removal)),
                        })
                        .await?;

                    tracing::info!("Unregistered tool from UTCP: {}", tool.full_tool_name);
                }
            }

            ClientEvent::Connected { .. } => {
                // No action needed on connect
            }
        }

        Ok(())
    }

    /// Forward client response to UTCP
    async fn forward_response(
        invocation_id: &str,
        response: crate::client_registry::InvocationResponse,
        tx_to_gateway: &mpsc::Sender<WorkerMessage>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use crate::client_registry::InvocationResponse;
        use utcp_core::utcp::v1::{worker_upstream::Message, WorkerPartial};

        let upstream = match response {
            InvocationResponse::Started {
                estimated_duration_ms,
                message,
            } => WorkerUpstream {
                invocation_id: invocation_id.to_string(),
                message: Some(Message::Started(utcp_core::utcp::v1::WorkerStarted {
                    estimated_duration_ms,
                    message: message.unwrap_or_default(),
                })),
            },

            InvocationResponse::Partial { data, progress } => WorkerUpstream {
                invocation_id: invocation_id.to_string(),
                message: Some(Message::Partial(WorkerPartial {
                    data: data.into_bytes(),
                    progress,
                })),
            },

            InvocationResponse::Output { data, metadata } => WorkerUpstream {
                invocation_id: invocation_id.to_string(),
                message: Some(Message::Output(utcp_core::utcp::v1::WorkerOutput {
                    data,
                    metadata,
                })),
            },

            InvocationResponse::Failure {
                error_code,
                error_message,
                details,
            } => WorkerUpstream {
                invocation_id: invocation_id.to_string(),
                message: Some(Message::Failure(utcp_core::utcp::v1::WorkerFailure {
                    error_code,
                    error_message,
                    details: details.unwrap_or_default(),
                })),
            },

            InvocationResponse::Log {
                level,
                message,
                timestamp_ms,
            } => WorkerUpstream {
                invocation_id: invocation_id.to_string(),
                message: Some(Message::Log(utcp_core::utcp::v1::WorkerLog {
                    level,
                    message,
                    timestamp_ms,
                })),
            },
        };

        tx_to_gateway
            .send(WorkerMessage {
                message: Some(WorkerMessageEnum::Upstream(upstream)),
            })
            .await?;

        Ok(())
    }

    /// Send failure response to UTCP
    async fn send_failure(
        &self,
        invocation_id: &str,
        error_code: &str,
        error_message: &str,
        tx_to_gateway: &mpsc::Sender<WorkerMessage>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use utcp_core::utcp::v1::worker_upstream::Message;

        let upstream = WorkerUpstream {
            invocation_id: invocation_id.to_string(),
            message: Some(Message::Failure(utcp_core::utcp::v1::WorkerFailure {
                error_code: error_code.to_string(),
                error_message: error_message.to_string(),
                details: String::new(),
            })),
        };

        tx_to_gateway
            .send(WorkerMessage {
                message: Some(WorkerMessageEnum::Upstream(upstream)),
            })
            .await?;

        Ok(())
    }
}
