//! UTCP Orchestrator SDK
//!
//! Generic SDK for UTCP Flow Orchestrator with trait-based extensibility
//! Supports streaming chat, partial responses, and structured blocks

use std::collections::HashMap;
use std::sync::Arc;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{mpsc, Mutex};
use tonic::transport::Channel;
use tonic::{Request, Streaming};
use prost_types::Struct;

// Include generated protobuf types
pub mod orchestrator {
    tonic::include_proto!("orchestrator.v1");
}

use orchestrator::{
    flow_orchestrator_v1_client::FlowOrchestratorV1Client,
    flow_request, FlowInput, FlowOutput, FlowPartial, FlowRequest, FlowResponse, FlowStarted,
    StartFlow,
};

/// Core SDK Errors
#[derive(Error, Debug)]
pub enum OrchestratorError {
    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Stream error: {0}")]
    Stream(String),

    #[error("gRPC error: {0}")]
    Grpc(#[from] tonic::Status),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Channel closed")]
    ChannelClosed,
}

pub type Result<T> = std::result::Result<T, OrchestratorError>;

/// Trait for handling structured blocks from orchestrator
#[async_trait::async_trait]
pub trait BlockHandler: Send + Sync {
    /// Check if this handler can process the given block type
    fn can_handle(&self, block_type: &str) -> bool;

    /// Handle a structured block and return processed result
    async fn handle_block(&mut self, block_type: &str, data: &Struct) -> Result<BlockResult>;

    /// Get metadata about this handler
    fn metadata(&self) -> BlockHandlerMetadata;
}

/// Metadata for block handlers
#[derive(Debug, Clone)]
pub struct BlockHandlerMetadata {
    pub block_types: Vec<String>,
    pub name: String,
    pub description: String,
}

/// Result of processing a block
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockResult {
    pub block_type: String,
    pub rendered_data: serde_json::Value,
    pub actions: Vec<BlockAction>,
}

/// Actions that can be taken on a block
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockAction {
    pub action_id: String,
    pub action_type: String,
    pub label: String,
    pub data: serde_json::Value,
}

/// Main message handler trait for orchestrator responses
#[async_trait::async_trait]
pub trait MessageHandler: Send + Sync {
    /// Get all block handlers for this message handler
    fn get_block_handlers(&mut self) -> Vec<&mut dyn BlockHandler>;

    /// Handle text response from orchestrator
    async fn handle_text(&mut self, text: String) -> Result<()>;

    /// Handle streaming partial response
    async fn handle_partial(&mut self, partial: FlowPartial) -> Result<()>;

    /// Handle final output from orchestrator
    async fn handle_output(&mut self, output: FlowOutput) -> Result<()>;

    /// Handle flow started notification
    async fn handle_flow_started(&mut self, started: FlowStarted) -> Result<()>;

    /// Handle deferred flow (human-in-loop)
    async fn handle_deferred(&mut self, reason: &str, data: &Struct) -> Result<()>;
}

/// Active flow session for sending inputs mid-execution
pub struct FlowSession {
    session_id: String,
    input_tx: mpsc::Sender<FlowRequest>,
}

impl FlowSession {
    /// Send input to the running flow
    pub async fn send_input(&self, data: HashMap<String, serde_json::Value>) -> Result<()> {
        let flow_input = FlowInput {
            session_id: self.session_id.clone(),
            data: data.into_iter()
                .map(|(k, v)| (k, json_to_protobuf_value(v)))
                .collect(),
        };

        let request = FlowRequest {
            msg: Some(flow_request::Msg::Input(flow_input)),
        };

        self.input_tx.send(request).await
            .map_err(|_| OrchestratorError::ChannelClosed)?;

        Ok(())
    }

    /// Get session ID
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

/// Generic orchestrator client with pluggable message handler
pub struct OrchestratorClient<H: MessageHandler> {
    client: FlowOrchestratorV1Client<Channel>,
    message_handler: Arc<Mutex<H>>,
    endpoint: String,
}

impl<H: MessageHandler + 'static> OrchestratorClient<H> {
    /// Create new orchestrator client
    pub async fn new(endpoint: String, message_handler: H) -> Result<Self> {
        let channel = Channel::from_shared(endpoint.clone())
            .map_err(|e| OrchestratorError::Connection(e.to_string()))?
            .connect()
            .await
            .map_err(|e| OrchestratorError::Connection(e.to_string()))?;
        let client = FlowOrchestratorV1Client::new(channel);

        Ok(Self {
            client,
            message_handler: Arc::new(Mutex::new(message_handler)),
            endpoint,
        })
    }

    /// Execute a flow with bidirectional streaming
    pub async fn execute_flow(
        &mut self,
        flow_name: String,
        inputs: HashMap<String, serde_json::Value>,
        session_id: Option<String>,
        stream_partials: bool,
    ) -> Result<FlowSession> {
        let session_id = session_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        // Create bidirectional stream channels
        let (input_tx, input_rx) = mpsc::channel::<FlowRequest>(100);

        // Send initial StartFlow message
        let start_request = FlowRequest {
            msg: Some(flow_request::Msg::Start(StartFlow {
                flow_name: flow_name.clone(),
                inputs: inputs.into_iter()
                    .map(|(k, v)| (k, json_to_protobuf_value(v)))
                    .collect(),
                session_id: session_id.clone(),
                stream_partials,
                scope: String::new(),
                trace_id: uuid::Uuid::new_v4().to_string(),
            })),
        };

        input_tx.send(start_request).await
            .map_err(|_| OrchestratorError::ChannelClosed)?;

        // Create request stream
        let request_stream = tokio_stream::wrappers::ReceiverStream::new(input_rx);
        let request = Request::new(request_stream);

        // Execute flow and get response stream
        let response_stream = self.client.execute_flow(request).await
            .map_err(|e| OrchestratorError::Grpc(e))?
            .into_inner();

        // Spawn task to handle responses
        let handler = Arc::clone(&self.message_handler);
        let session_id_clone = session_id.clone();

        tokio::spawn(async move {
            if let Err(e) = Self::handle_response_stream(handler, response_stream).await {
                tracing::error!("Error handling response stream for session {}: {}", session_id_clone, e);
            }
        });

        Ok(FlowSession {
            session_id,
            input_tx,
        })
    }

    /// Handle response stream from orchestrator
    async fn handle_response_stream(
        handler: Arc<Mutex<H>>,
        mut stream: Streaming<FlowResponse>,
    ) -> Result<()> {
        while let Some(response) = stream.next().await {
            match response {
                Ok(flow_response) => {
                    if let Err(e) = Self::handle_single_response(&handler, flow_response).await {
                        tracing::error!("Error handling response: {}", e);
                    }
                }
                Err(e) => {
                    tracing::error!("Stream error: {}", e);
                    return Err(OrchestratorError::Stream(e.to_string()));
                }
            }
        }
        Ok(())
    }

    /// Handle individual flow responses
    async fn handle_single_response(
        handler: &Arc<Mutex<H>>,
        response: FlowResponse,
    ) -> Result<()> {
        use orchestrator::flow_response::Msg;

        let mut handler_guard = handler.lock().await;

        match response.msg {
            Some(Msg::Started(started)) => {
                handler_guard.handle_flow_started(started).await?;
            }
            Some(Msg::Partial(partial)) => {
                handler_guard.handle_partial(partial).await?;
            }
            Some(Msg::Output(output)) => {
                handler_guard.handle_output(output).await?;
            }
            Some(Msg::Deferred(deferred)) => {
                let data = Struct {
                    fields: deferred.context.into_iter().collect(),
                };
                handler_guard.handle_deferred(&deferred.reason, &data).await?;
            }
            Some(Msg::Failed(failed)) => {
                return Err(OrchestratorError::Protocol(failed.error_message));
            }
            Some(Msg::Log(log)) => {
                tracing::info!("Flow log [{}]: {}", log.level, log.message);
            }
            None => {
                return Err(OrchestratorError::Protocol("Empty response message".to_string()));
            }
        }

        Ok(())
    }

    /// List available flows
    pub async fn list_flows(&mut self) -> Result<Vec<orchestrator::FlowInfo>> {
        let request = Request::new(orchestrator::ListFlowsRequest {
            query: String::new(),
            tags: vec![],
            include_disabled: false,
        });

        let response = self.client.list_flows(request).await?;
        Ok(response.into_inner().flows)
    }

    /// Resume a deferred flow
    pub async fn resume_flow(
        &mut self,
        resume_token: String,
        resume_data: HashMap<String, serde_json::Value>,
    ) -> Result<()> {
        let request = Request::new(orchestrator::ResumeFlowRequest {
            resume_token,
            resume_data: resume_data.into_iter()
                .map(|(k, v)| (k, json_to_protobuf_value(v)))
                .collect(),
            trace_id: uuid::Uuid::new_v4().to_string(),
        });

        let response_stream = self.client.resume_flow(request).await?
            .into_inner();

        let handler = Arc::clone(&self.message_handler);
        tokio::spawn(async move {
            if let Err(e) = Self::handle_response_stream(handler, response_stream).await {
                tracing::error!("Error handling resume stream: {}", e);
            }
        });

        Ok(())
    }
}

/// Utility function to convert serde_json::Value to protobuf Value
pub fn json_to_protobuf_value(json: serde_json::Value) -> prost_types::Value {
    use prost_types::value::Kind;

    let kind = match json {
        serde_json::Value::Null => Kind::NullValue(0),
        serde_json::Value::Bool(b) => Kind::BoolValue(b),
        serde_json::Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                Kind::NumberValue(f)
            } else {
                Kind::NullValue(0)
            }
        }
        serde_json::Value::String(s) => Kind::StringValue(s),
        serde_json::Value::Array(arr) => {
            let values: Vec<_> = arr.into_iter().map(json_to_protobuf_value).collect();
            Kind::ListValue(prost_types::ListValue { values })
        }
        serde_json::Value::Object(obj) => {
            let fields: std::collections::BTreeMap<_, _> = obj
                .into_iter()
                .map(|(k, v)| (k, json_to_protobuf_value(v)))
                .collect();
            Kind::StructValue(prost_types::Struct { fields })
        }
    };

    prost_types::Value { kind: Some(kind) }
}

/// Utility function to convert protobuf Struct to serde_json::Value
pub fn struct_to_json(struct_value: &Struct) -> Result<serde_json::Value> {
    let mut map = serde_json::Map::new();

    for (key, value) in &struct_value.fields {
        if let Some(json_val) = protobuf_value_to_json(value) {
            map.insert(key.clone(), json_val);
        }
    }

    Ok(serde_json::Value::Object(map))
}

fn protobuf_value_to_json(value: &prost_types::Value) -> Option<serde_json::Value> {
    use prost_types::value::Kind;

    value.kind.as_ref().and_then(|kind| match kind {
        Kind::NullValue(_) => Some(serde_json::Value::Null),
        Kind::BoolValue(b) => Some(serde_json::Value::Bool(*b)),
        Kind::NumberValue(n) => Some(serde_json::json!(n)),
        Kind::StringValue(s) => Some(serde_json::Value::String(s.clone())),
        Kind::ListValue(list) => {
            let arr: Vec<_> = list.values.iter()
                .filter_map(protobuf_value_to_json)
                .collect();
            Some(serde_json::Value::Array(arr))
        }
        Kind::StructValue(s) => struct_to_json(s).ok(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockBlockHandler;

    #[async_trait::async_trait]
    impl BlockHandler for MockBlockHandler {
        fn can_handle(&self, _block_type: &str) -> bool {
            true
        }

        async fn handle_block(&mut self, block_type: &str, _data: &Struct) -> Result<BlockResult> {
            Ok(BlockResult {
                block_type: block_type.to_string(),
                rendered_data: serde_json::json!({}),
                actions: vec![],
            })
        }

        fn metadata(&self) -> BlockHandlerMetadata {
            BlockHandlerMetadata {
                block_types: vec!["test".to_string()],
                name: "Test Handler".to_string(),
                description: "Test block handler".to_string(),
            }
        }
    }

    struct MockMessageHandler;

    #[async_trait::async_trait]
    impl MessageHandler for MockMessageHandler {
        fn get_block_handlers(&mut self) -> Vec<&mut dyn BlockHandler> {
            vec![]
        }

        async fn handle_text(&mut self, _text: String) -> Result<()> {
            Ok(())
        }

        async fn handle_partial(&mut self, _partial: FlowPartial) -> Result<()> {
            Ok(())
        }

        async fn handle_output(&mut self, _output: FlowOutput) -> Result<()> {
            Ok(())
        }

        async fn handle_flow_started(&mut self, _started: FlowStarted) -> Result<()> {
            Ok(())
        }

        async fn handle_deferred(&mut self, _reason: &str, _data: &Struct) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_json_conversion() {
        let json = serde_json::json!({
            "string": "value",
            "number": 42,
            "bool": true,
            "null": null,
            "array": [1, 2, 3],
            "object": {"nested": "value"}
        });

        let proto_value = json_to_protobuf_value(json.clone());

        // Test that conversion works
        assert!(proto_value.kind.is_some());
    }
}
