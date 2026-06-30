use crate::executor::{ExecutionRequest, FlowExecutor};
use crate::orchestrator::v1::flow_orchestrator_v1_server::FlowOrchestratorV1;
use crate::orchestrator::v1::*;
use crate::prompt_repo::PromptRepository;
use crate::registry::FlowRegistry;
use crate::resumable::ResumableBackend;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status};
use tracing::{debug, info};

type FlowResponseStream = Pin<Box<dyn Stream<Item = Result<FlowResponse, Status>> + Send>>;

/// gRPC service implementation
pub struct FlowOrchestratorService {
    executor: Arc<FlowExecutor>,
    registry: Arc<FlowRegistry>,
}

impl FlowOrchestratorService {
    pub fn new(
        registry: Arc<FlowRegistry>,
        prompt_repo: Arc<PromptRepository>,
        resumable_backend: Arc<dyn ResumableBackend>,
        utcp_gateway_url: String,
    ) -> Self {
        let executor = Arc::new(FlowExecutor::new(
            registry.clone(),
            prompt_repo,
            resumable_backend,
            utcp_gateway_url,
        ));

        Self { executor, registry }
    }
}

#[tonic::async_trait]
impl FlowOrchestratorV1 for FlowOrchestratorService {
    type ExecuteFlowStream = FlowResponseStream;

    async fn execute_flow(
        &self,
        request: Request<tonic::Streaming<FlowRequest>>,
    ) -> Result<Response<Self::ExecuteFlowStream>, Status> {
        let mut inbound = request.into_inner();

        // Read first message (should be StartFlow)
        let first_msg = inbound
            .next()
            .await
            .ok_or_else(|| Status::invalid_argument("Empty request stream"))??;

        let start = match first_msg.msg {
            Some(flow_request::Msg::Start(s)) => s,
            _ => return Err(Status::invalid_argument("First message must be StartFlow")),
        };

        info!("ExecuteFlow request: {}", start.flow_name);

        // Create execution request
        let exec_request = ExecutionRequest {
            flow_name: start.flow_name.clone(),
            session_id: if start.session_id.is_empty() {
                None
            } else {
                Some(start.session_id.clone())
            },
            inputs: start.inputs,
            scope: if start.scope.is_empty() {
                None
            } else {
                Some(start.scope)
            },
            trace_id: if start.trace_id.is_empty() {
                None
            } else {
                Some(start.trace_id)
            },
            stream_partials: start.stream_partials,
        };

        // Execute flow
        let channels = self
            .executor
            .execute(exec_request)
            .map_err(|e| Status::internal(e.to_string()))?;

        // Create response stream
        let (tx, rx) = mpsc::channel(100);

        // Send FlowStarted
        let started = FlowResponse {
            msg: Some(flow_response::Msg::Started(FlowStarted {
                session_id: start.session_id.clone(),
                flow_name: start.flow_name.clone(),
                started_at: Some(prost_types::Timestamp {
                    seconds: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs() as i64,
                    nanos: 0,
                }),
            })),
        };

        let _ = tx.send(Ok(started)).await;

        // Spawn task to forward messages
        tokio::spawn(async move {
            let mut partial_rx = channels.partial_rx;
            let mut log_rx = channels.log_rx;
            let mut output_rx = channels.output_rx;

            loop {
                tokio::select! {
                    Some(partial) = partial_rx.recv() => {
                        let response = FlowResponse {
                            msg: Some(flow_response::Msg::Partial(partial)),
                        };
                        if tx.send(Ok(response)).await.is_err() {
                            break;
                        }
                    }
                    Some(log) = log_rx.recv() => {
                        let response = FlowResponse {
                            msg: Some(flow_response::Msg::Log(log)),
                        };
                        if tx.send(Ok(response)).await.is_err() {
                            break;
                        }
                    }
                    Some(result) = output_rx.recv() => {
                        match result {
                            Ok(output) => {
                                let response = FlowResponse {
                                    msg: Some(flow_response::Msg::Output(output)),
                                };
                                let _ = tx.send(Ok(response)).await;
                            }
                            Err(e) => {
                                let failed = FlowFailed {
                                    error_code: "EXECUTION_FAILED".to_string(),
                                    error_message: e.to_string(),
                                    stage: String::new(),
                                    context: HashMap::new(),
                                    failed_at: Some(prost_types::Timestamp {
                                        seconds: std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap()
                                            .as_secs() as i64,
                                        nanos: 0,
                                    }),
                                };
                                let response = FlowResponse {
                                    msg: Some(flow_response::Msg::Failed(failed)),
                                };
                                let _ = tx.send(Ok(response)).await;
                            }
                        }
                        break;
                    }
                    else => break,
                }
            }
        });

        let stream = ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream) as Self::ExecuteFlowStream))
    }

    async fn list_flows(
        &self,
        request: Request<ListFlowsRequest>,
    ) -> Result<Response<ListFlowsResponse>, Status> {
        let req = request.into_inner();

        debug!(
            "ListFlows request: query={:?}, tags={:?}",
            req.query, req.tags
        );

        let flows = if req.query.is_empty() && req.tags.is_empty() {
            self.registry.list_flows()
        } else {
            let query = if req.query.is_empty() {
                None
            } else {
                Some(req.query.as_str())
            };
            self.registry.list_flows_filtered(query, &req.tags)
        };

        let flow_infos: Vec<FlowInfo> = flows
            .iter()
            .filter(|f| req.include_disabled || f.flow.enabled)
            .map(|f| FlowInfo {
                name: f.flow.name.clone(),
                description: f.flow.description.clone(),
                version: f.flow.version.clone(),
                inputs: f
                    .flow
                    .inputs
                    .iter()
                    .map(|p| FlowParameter {
                        name: p.name.clone(),
                        r#type: p.param_type.clone(),
                        required: p.required,
                        description: p.description.clone(),
                        default_value: p.default_value.as_ref().map(|v| {
                            serde_json::to_value(v)
                                .ok()
                                .and_then(|json| json_to_protobuf_value(json))
                                .unwrap_or_default()
                        }),
                    })
                    .collect(),
                outputs: f
                    .flow
                    .outputs
                    .iter()
                    .map(|p| FlowParameter {
                        name: p.name.clone(),
                        r#type: p.param_type.clone(),
                        required: p.required,
                        description: p.description.clone(),
                        default_value: None,
                    })
                    .collect(),
                tags: f.flow.tags.clone(),
                enabled: f.flow.enabled,
                required_scope: f.flow.config.require_scope.clone().unwrap_or_default(),
            })
            .collect();

        Ok(Response::new(ListFlowsResponse { flows: flow_infos }))
    }

    type ResumeFlowStream = FlowResponseStream;

    async fn resume_flow(
        &self,
        request: Request<ResumeFlowRequest>,
    ) -> Result<Response<Self::ResumeFlowStream>, Status> {
        let req = request.into_inner();

        info!("ResumeFlow request: token={}", req.resume_token);

        // Resume flow
        let channels = self
            .executor
            .resume(req.resume_token, req.resume_data)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        // Create response stream (similar to ExecuteFlow)
        let (tx, rx) = mpsc::channel(100);

        // Send FlowStarted
        let started = FlowResponse {
            msg: Some(flow_response::Msg::Started(FlowStarted {
                session_id: "resumed".to_string(),
                flow_name: "resumed_flow".to_string(),
                started_at: Some(prost_types::Timestamp {
                    seconds: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs() as i64,
                    nanos: 0,
                }),
            })),
        };

        let _ = tx.send(Ok(started)).await;

        // Spawn task to forward messages
        tokio::spawn(async move {
            let mut partial_rx = channels.partial_rx;
            let mut log_rx = channels.log_rx;
            let mut output_rx = channels.output_rx;

            loop {
                tokio::select! {
                    Some(partial) = partial_rx.recv() => {
                        let response = FlowResponse {
                            msg: Some(flow_response::Msg::Partial(partial)),
                        };
                        if tx.send(Ok(response)).await.is_err() {
                            break;
                        }
                    }
                    Some(log) = log_rx.recv() => {
                        let response = FlowResponse {
                            msg: Some(flow_response::Msg::Log(log)),
                        };
                        if tx.send(Ok(response)).await.is_err() {
                            break;
                        }
                    }
                    Some(result) = output_rx.recv() => {
                        match result {
                            Ok(output) => {
                                let response = FlowResponse {
                                    msg: Some(flow_response::Msg::Output(output)),
                                };
                                let _ = tx.send(Ok(response)).await;
                            }
                            Err(e) => {
                                let failed = FlowFailed {
                                    error_code: "EXECUTION_FAILED".to_string(),
                                    error_message: e.to_string(),
                                    stage: String::new(),
                                    context: HashMap::new(),
                                    failed_at: Some(prost_types::Timestamp {
                                        seconds: std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap()
                                            .as_secs() as i64,
                                        nanos: 0,
                                    }),
                                };
                                let response = FlowResponse {
                                    msg: Some(flow_response::Msg::Failed(failed)),
                                };
                                let _ = tx.send(Ok(response)).await;
                            }
                        }
                        break;
                    }
                    else => break,
                }
            }
        });

        let stream = ReceiverStream::new(rx);
        Ok(Response::new(Box::pin(stream) as Self::ResumeFlowStream))
    }

    async fn validate_flow(
        &self,
        request: Request<ValidateFlowRequest>,
    ) -> Result<Response<ValidateFlowResponse>, Status> {
        let req = request.into_inner();

        debug!("ValidateFlow request");

        // Parse YAML
        let flow_def: Result<crate::registry::FlowDefinition, _> =
            serde_yaml::from_str(&req.flow_yaml);

        match flow_def {
            Ok(def) => {
                // TODO: Add more validation (Rhai syntax, etc.)
                let flow_info = FlowInfo {
                    name: def.flow.name.clone(),
                    description: def.flow.description.clone(),
                    version: def.flow.version.clone(),
                    inputs: def
                        .flow
                        .inputs
                        .iter()
                        .map(|p| FlowParameter {
                            name: p.name.clone(),
                            r#type: p.param_type.clone(),
                            required: p.required,
                            description: p.description.clone(),
                            default_value: None,
                        })
                        .collect(),
                    outputs: def
                        .flow
                        .outputs
                        .iter()
                        .map(|p| FlowParameter {
                            name: p.name.clone(),
                            r#type: p.param_type.clone(),
                            required: p.required,
                            description: p.description.clone(),
                            default_value: None,
                        })
                        .collect(),
                    tags: def.flow.tags.clone(),
                    enabled: def.flow.enabled,
                    required_scope: def.flow.config.require_scope.clone().unwrap_or_default(),
                };

                Ok(Response::new(ValidateFlowResponse {
                    valid: true,
                    errors: vec![],
                    warnings: vec![],
                    flow_info: Some(flow_info),
                }))
            }
            Err(e) => Ok(Response::new(ValidateFlowResponse {
                valid: false,
                errors: vec![format!("YAML parse error: {}", e)],
                warnings: vec![],
                flow_info: None,
            })),
        }
    }
}

/// Helper to convert serde_json::Value to protobuf Value
fn json_to_protobuf_value(json: serde_json::Value) -> Option<prost_types::Value> {
    use prost_types::value::Kind;

    let kind = match json {
        serde_json::Value::Null => Kind::NullValue(0),
        serde_json::Value::Bool(b) => Kind::BoolValue(b),
        serde_json::Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                Kind::NumberValue(f)
            } else {
                return None;
            }
        }
        serde_json::Value::String(s) => Kind::StringValue(s),
        serde_json::Value::Array(arr) => {
            let values: Vec<_> = arr.into_iter().filter_map(json_to_protobuf_value).collect();
            Kind::ListValue(prost_types::ListValue { values })
        }
        serde_json::Value::Object(obj) => {
            let fields: std::collections::BTreeMap<_, _> = obj
                .into_iter()
                .filter_map(|(k, v)| json_to_protobuf_value(v).map(|pv| (k, pv)))
                .collect();
            Kind::StructValue(prost_types::Struct { fields })
        }
    };

    Some(prost_types::Value { kind: Some(kind) })
}
