use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::transport::{Transport, TransportMessage};
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::transport::Channel;

/// gRPC transport implementation
pub struct GrpcTransport {
    config: ClientConfig,
    channel: Arc<Mutex<Option<Channel>>>,
}

impl GrpcTransport {
    /// Create a new gRPC transport
    pub fn new(config: ClientConfig) -> Self {
        Self {
            config,
            channel: Arc::new(Mutex::new(None)),
        }
    }

    /// Build endpoint URL
    fn build_endpoint_url(&self) -> String {
        let protocol = if self.config.use_tls { "https" } else { "http" };
        format!("{}://{}", protocol, self.config.endpoint)
    }
}

#[async_trait]
impl Transport for GrpcTransport {
    async fn connect(&mut self) -> Result<()> {
        let endpoint_url = self.build_endpoint_url();

        tracing::info!("Connecting to Ephemeral Gateway via gRPC: {}", endpoint_url);

        let endpoint = Channel::from_shared(endpoint_url)
            .map_err(|e| Error::Config(format!("Invalid endpoint URL: {}", e)))?
            .connect_timeout(self.config.connect_timeout);

        let channel = endpoint
            .connect()
            .await
            .map_err(|e| Error::Connection(format!("Failed to connect: {}", e)))?;

        *self.channel.lock().await = Some(channel);

        tracing::info!("Connected to Ephemeral Gateway via gRPC");

        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        *self.channel.lock().await = None;
        tracing::info!("Disconnected from Ephemeral Gateway");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        // Note: This is a synchronous check, so we can't lock the mutex
        // In practice, we'd use a separate atomic bool for connection state
        true // Simplified for now
    }

    async fn send(&mut self, message: TransportMessage) -> Result<()> {
        let _channel = self
            .channel
            .lock()
            .await
            .as_ref()
            .ok_or_else(|| Error::Connection("Not connected".to_string()))?;

        // TODO: Implement actual gRPC message sending
        // This will use the EphemeralToolServiceClient generated from protobuf

        tracing::debug!("Sending gRPC message: {:?}", message);

        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<TransportMessage>> {
        let _channel = self
            .channel
            .lock()
            .await
            .as_ref()
            .ok_or_else(|| Error::Connection("Not connected".to_string()))?;

        // TODO: Implement actual gRPC message receiving
        // This will use bidirectional streaming from the protobuf service

        Ok(None)
    }
}
