use crate::config::{ClientConfig, ClientConfigBuilder};
use crate::error::{Error, Result};
use crate::handler::{IntoToolHandler, StreamingContext, ToolHandler};
use crate::transport::{create_transport, Transport, TransportMessage};
use crate::types::ToolInterface;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tokio::time::interval;

/// Ephemeral Gateway client
pub struct EphemeralClient {
    config: ClientConfig,
    transport: Arc<RwLock<Box<dyn Transport>>>,
    tools: Arc<RwLock<HashMap<String, Arc<dyn ToolHandler>>>>,
    event_tx: mpsc::UnboundedSender<ClientEvent>,
}

/// Client events
#[derive(Debug, Clone)]
pub enum ClientEvent {
    Connected,
    Disconnected,
    ToolRegistered(String),
    ToolUnregistered(String),
    InvocationStarted(String),
    InvocationCompleted(String),
    InvocationFailed {
        invocation_id: String,
        error: String,
    },
    Error(String),
}

impl EphemeralClient {
    /// Create a new client builder
    pub fn builder() -> ClientConfigBuilder {
        ClientConfigBuilder::new()
    }

    /// Create a client from configuration
    pub async fn from_config(config: ClientConfig) -> Result<Self> {
        let transport = create_transport(&config).await?;
        let (event_tx, _event_rx) = mpsc::unbounded_channel();

        Ok(Self {
            config,
            transport: Arc::new(RwLock::new(transport)),
            tools: Arc::new(RwLock::new(HashMap::new())),
            event_tx,
        })
    }

    /// Connect to the Ephemeral Gateway
    pub async fn connect(&mut self) -> Result<()> {
        tracing::info!("Connecting to Ephemeral Gateway...");

        // Connect transport
        self.transport.write().await.connect().await?;

        // Send ClientHello
        let hello_msg = TransportMessage::ClientHello {
            session_id: self.config.session_id.clone(),
            tenant_id: self.config.tenant_id.clone(),
            auth_token: self
                .config
                .jwt_token
                .clone()
                .or(self.config.api_key.clone())
                .ok_or_else(|| Error::Config("No authentication token provided".to_string()))?,
        };

        self.transport.write().await.send(hello_msg).await?;

        // Emit connected event
        let _ = self.event_tx.send(ClientEvent::Connected);

        tracing::info!("Successfully connected to Ephemeral Gateway");

        Ok(())
    }

    /// Disconnect from the Ephemeral Gateway
    pub async fn disconnect(&mut self) -> Result<()> {
        tracing::info!("Disconnecting from Ephemeral Gateway...");

        // Send disconnect message
        if let Err(e) = self.transport.write().await.disconnect().await {
            tracing::warn!("Error during disconnect: {}", e);
        }

        // Emit disconnected event
        let _ = self.event_tx.send(ClientEvent::Disconnected);

        tracing::info!("Disconnected from Ephemeral Gateway");

        Ok(())
    }

    /// Register a tool
    pub async fn register_tool<F, Fut>(
        &self,
        name: impl Into<String>,
        interface: ToolInterface,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(crate::types::ToolParams, StreamingContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Value>> + Send + 'static,
    {
        let tool_name = name.into();
        let full_name = self.build_tool_name(&tool_name);

        tracing::info!("Registering tool: {}", full_name);

        // Validate interface
        if interface.description.is_empty() {
            return Err(Error::ToolRegistration(
                "Tool description cannot be empty".to_string(),
            ));
        }

        // Convert handler to trait object
        let handler_arc = handler.into_handler();

        // Store tool
        self.tools
            .write()
            .await
            .insert(full_name.clone(), handler_arc.clone());

        // Send registration message
        let interface_json = serde_json::to_string(&interface)
            .map_err(|e| Error::Serialization(format!("Failed to serialize interface: {}", e)))?;

        let register_msg = TransportMessage::RegisterTool {
            tool_name: full_name.clone(),
            interface: interface_json,
        };

        self.transport.write().await.send(register_msg).await?;

        // Emit event
        let _ = self
            .event_tx
            .send(ClientEvent::ToolRegistered(full_name.clone()));

        tracing::info!("Tool registered successfully: {}", full_name);

        Ok(())
    }

    /// Unregister a tool
    pub async fn unregister_tool(&self, name: impl Into<String>) -> Result<()> {
        let tool_name = name.into();
        let full_name = self.build_tool_name(&tool_name);

        tracing::info!("Unregistering tool: {}", full_name);

        // Remove from local registry
        self.tools.write().await.remove(&full_name);

        // Send unregistration message
        let unregister_msg = TransportMessage::UnregisterTool {
            tool_name: full_name.clone(),
        };

        self.transport.write().await.send(unregister_msg).await?;

        // Emit event
        let _ = self
            .event_tx
            .send(ClientEvent::ToolUnregistered(full_name.clone()));

        tracing::info!("Tool unregistered successfully: {}", full_name);

        Ok(())
    }

    /// Run the client event loop
    pub async fn run(&self) -> Result<()> {
        tracing::info!("Starting client event loop...");

        let transport = self.transport.clone();
        let tools = self.tools.clone();
        let event_tx = self.event_tx.clone();
        let config = self.config.clone();

        // Spawn message receiver task
        let receiver_handle: JoinHandle<Result<()>> = tokio::spawn(async move {
            loop {
                let msg_opt = transport.write().await.recv().await?;

                match msg_opt {
                    Some(TransportMessage::InvokeAssignment {
                        invocation_id,
                        tool_name,
                        parameters,
                    }) => {
                        tracing::debug!("Received invocation assignment: {}", invocation_id);

                        // Emit event
                        let _ =
                            event_tx.send(ClientEvent::InvocationStarted(invocation_id.clone()));

                        // Find tool handler
                        let tool = {
                            let tools_guard = tools.read().await;
                            tools_guard.get(&tool_name).cloned()
                        };

                        if let Some(handler) = tool {
                            // Spawn execution task
                            let invocation_id_clone = invocation_id.clone();
                            let transport_clone = transport.clone();
                            let event_tx_clone = event_tx.clone();

                            tokio::spawn(async move {
                                // Parse parameters
                                let params: HashMap<String, Value> =
                                    serde_json::from_str(&parameters).unwrap_or_default();
                                let tool_params = crate::types::ToolParams::from(params);

                                // Create streaming context
                                let (stream_tx, mut stream_rx) = mpsc::unbounded_channel();
                                let ctx = StreamingContext::new(stream_tx);

                                // Send execution started
                                let started_msg = TransportMessage::ExecutionStarted {
                                    invocation_id: invocation_id_clone.clone(),
                                };
                                let _ = transport_clone.write().await.send(started_msg).await;

                                // Spawn stream message forwarder
                                let invocation_id_clone2 = invocation_id_clone.clone();
                                let transport_clone2 = transport_clone.clone();
                                tokio::spawn(async move {
                                    while let Some(stream_msg) = stream_rx.recv().await {
                                        let transport_msg = match stream_msg {
                                            crate::handler::StreamMessage::Partial(data) => {
                                                TransportMessage::PartialResult {
                                                    invocation_id: invocation_id_clone2.clone(),
                                                    data: serde_json::to_string(&data)
                                                        .unwrap_or_default(),
                                                }
                                            }
                                            crate::handler::StreamMessage::Log {
                                                level,
                                                message,
                                            } => TransportMessage::LogMessage {
                                                invocation_id: invocation_id_clone2.clone(),
                                                level: format!("{:?}", level),
                                                message,
                                            },
                                            crate::handler::StreamMessage::Metrics(metrics) => {
                                                TransportMessage::Metrics {
                                                    invocation_id: invocation_id_clone2.clone(),
                                                    metrics: serde_json::to_string(&metrics)
                                                        .unwrap_or_default(),
                                                }
                                            }
                                            crate::handler::StreamMessage::Progress { .. } => {
                                                // TODO: Add progress message type
                                                continue;
                                            }
                                        };

                                        let _ = transport_clone2
                                            .write()
                                            .await
                                            .send(transport_msg)
                                            .await;
                                    }
                                });

                                // Execute handler
                                match handler.execute(tool_params, ctx).await {
                                    Ok(result) => {
                                        let success_msg = TransportMessage::ExecutionSuccess {
                                            invocation_id: invocation_id_clone.clone(),
                                            result: serde_json::to_string(&result)
                                                .unwrap_or_default(),
                                        };
                                        let _ =
                                            transport_clone.write().await.send(success_msg).await;

                                        let _ =
                                            event_tx_clone.send(ClientEvent::InvocationCompleted(
                                                invocation_id_clone.clone(),
                                            ));
                                    }
                                    Err(e) => {
                                        let failure_msg = TransportMessage::ExecutionFailure {
                                            invocation_id: invocation_id_clone.clone(),
                                            error: e.to_string(),
                                        };
                                        let _ =
                                            transport_clone.write().await.send(failure_msg).await;

                                        let _ =
                                            event_tx_clone.send(ClientEvent::InvocationFailed {
                                                invocation_id: invocation_id_clone.clone(),
                                                error: e.to_string(),
                                            });
                                    }
                                }
                            });
                        } else {
                            tracing::warn!("Tool not found: {}", tool_name);

                            // Send failure
                            let failure_msg = TransportMessage::ExecutionFailure {
                                invocation_id: invocation_id.clone(),
                                error: format!("Tool not found: {}", tool_name),
                            };
                            let _ = transport.write().await.send(failure_msg).await;
                        }
                    }

                    Some(TransportMessage::Disconnect { reason }) => {
                        tracing::info!("Server requested disconnect: {}", reason);
                        break;
                    }

                    Some(TransportMessage::HeartbeatAck) => {
                        tracing::trace!("Received heartbeat ACK");
                    }

                    Some(TransportMessage::Error { message }) => {
                        tracing::error!("Server error: {}", message);
                        let _ = event_tx.send(ClientEvent::Error(message));
                    }

                    Some(_) => {
                        // Ignore other message types
                    }

                    None => {
                        tracing::warn!("Transport stream ended");
                        break;
                    }
                }
            }

            Ok(())
        });

        // Spawn heartbeat task
        let transport_heartbeat = self.transport.clone();
        let heartbeat_interval = config.heartbeat_interval;
        let heartbeat_handle: JoinHandle<()> = tokio::spawn(async move {
            let mut ticker = interval(heartbeat_interval);

            loop {
                ticker.tick().await;

                if let Err(e) = transport_heartbeat
                    .write()
                    .await
                    .send(TransportMessage::Heartbeat)
                    .await
                {
                    tracing::warn!("Failed to send heartbeat: {}", e);
                    break;
                }

                tracing::trace!("Sent heartbeat");
            }
        });

        // Wait for receiver to complete
        let result = receiver_handle.await;

        // Cancel heartbeat task
        heartbeat_handle.abort();

        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(Error::Internal(format!("Event loop panicked: {}", e))),
        }
    }

    /// Subscribe to client events
    pub fn subscribe_events(&self) -> mpsc::UnboundedReceiver<ClientEvent> {
        let (tx, rx) = mpsc::unbounded_channel();

        // Forward events to new subscriber
        let event_tx = self.event_tx.clone();
        tokio::spawn(async move {
            // This is a simplified implementation
            // In practice, we'd use a broadcast channel
            let _ = tx;
            let _ = event_tx;
        });

        rx
    }

    /// Build full tool name with prefix
    fn build_tool_name(&self, name: &str) -> String {
        if name.starts_with("ephemeral.") {
            name.to_string()
        } else {
            format!("ephemeral.{}.{}", self.config.tool_prefix, name)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_tool_name() {
        let config = ClientConfig {
            tool_prefix: "mobile".to_string(),
            ..Default::default()
        };

        let (tx, _rx) = mpsc::unbounded_channel();
        let client = EphemeralClient {
            config,
            transport: Arc::new(RwLock::new(Box::new(
                crate::transport::grpc::GrpcTransport::new(ClientConfig::default()),
            ))),
            tools: Arc::new(RwLock::new(HashMap::new())),
            event_tx: tx,
        };

        assert_eq!(
            client.build_tool_name("contacts.search.v1"),
            "ephemeral.mobile.contacts.search.v1"
        );

        assert_eq!(
            client.build_tool_name("ephemeral.local.file_search.v1"),
            "ephemeral.local.file_search.v1"
        );
    }
}
