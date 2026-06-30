use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::transport::{Transport, TransportMessage};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// WebSocket transport implementation
pub struct WebSocketTransport {
    config: ClientConfig,
    stream: Arc<Mutex<Option<WsStream>>>,
}

impl WebSocketTransport {
    /// Create a new WebSocket transport
    pub fn new(config: ClientConfig) -> Self {
        Self {
            config,
            stream: Arc::new(Mutex::new(None)),
        }
    }

    /// Build WebSocket URL
    fn build_ws_url(&self) -> String {
        let protocol = if self.config.use_tls { "wss" } else { "ws" };
        format!("{}://{}/ws", protocol, self.config.endpoint)
    }

    /// Serialize transport message to JSON
    fn serialize_message(&self, message: &TransportMessage) -> Result<String> {
        // TODO: Implement proper JSON serialization
        Ok(format!("{:?}", message))
    }

    /// Deserialize JSON to transport message
    fn deserialize_message(&self, _json: &str) -> Result<TransportMessage> {
        // TODO: Implement proper JSON deserialization
        Ok(TransportMessage::HeartbeatAck)
    }
}

#[async_trait]
impl Transport for WebSocketTransport {
    async fn connect(&mut self) -> Result<()> {
        let ws_url = self.build_ws_url();

        tracing::info!("Connecting to Ephemeral Gateway via WebSocket: {}", ws_url);

        let (ws_stream, _) = connect_async(&ws_url)
            .await
            .map_err(|e| Error::Connection(format!("WebSocket connection failed: {}", e)))?;

        *self.stream.lock().await = Some(ws_stream);

        tracing::info!("Connected to Ephemeral Gateway via WebSocket");

        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        if let Some(mut stream) = self.stream.lock().await.take() {
            let _ = stream.close(None).await;
        }

        tracing::info!("Disconnected from Ephemeral Gateway");

        Ok(())
    }

    fn is_connected(&self) -> bool {
        // Note: This is a synchronous check
        true // Simplified for now
    }

    async fn send(&mut self, message: TransportMessage) -> Result<()> {
        let mut stream_guard = self.stream.lock().await;
        let stream = stream_guard
            .as_mut()
            .ok_or_else(|| Error::Connection("Not connected".to_string()))?;

        let json = self.serialize_message(&message)?;
        let ws_message = Message::Text(json);

        stream
            .send(ws_message)
            .await
            .map_err(|e| Error::Connection(format!("Failed to send message: {}", e)))?;

        tracing::debug!("Sent WebSocket message: {:?}", message);

        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<TransportMessage>> {
        let mut stream_guard = self.stream.lock().await;
        let stream = stream_guard
            .as_mut()
            .ok_or_else(|| Error::Connection("Not connected".to_string()))?;

        match stream.next().await {
            Some(Ok(Message::Text(text))) => {
                let message = self.deserialize_message(&text)?;
                Ok(Some(message))
            }
            Some(Ok(Message::Binary(_))) => {
                // Binary messages not supported in WebSocket mode
                Ok(None)
            }
            Some(Ok(Message::Close(_))) => {
                tracing::info!("WebSocket connection closed by server");
                Ok(None)
            }
            Some(Ok(_)) => {
                // Ping/Pong handled automatically
                Ok(None)
            }
            Some(Err(e)) => Err(Error::Connection(format!("WebSocket error: {}", e))),
            None => {
                tracing::warn!("WebSocket stream ended");
                Ok(None)
            }
        }
    }
}
