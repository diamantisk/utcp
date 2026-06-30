use crate::error::{FlowError, FlowResult};
use crate::orchestrator::v1::{FlowLog, FlowPartial};
use crate::resumable::{create_deferred_state, ResumableBackend};
use base64::{engine::general_purpose, Engine as _};
use prost_types::value::Kind;
use rhai::{Dynamic, Engine, Map};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Condvar, Mutex};
use tokio::sync::mpsc;
use tonic::metadata::MetadataValue;
use tonic::Request;
use tracing::{debug, info};
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::{InvokeClientMsg, ListToolsRequest, StartInvocation};

/// Rhai flow context - exposed to Rhai scripts as "context"
#[derive(Clone)]
pub struct RhaiFlowContext {
    /// Session ID for this flow execution
    pub session_id: String,

    /// Flow name
    pub flow_name: String,

    /// UTCP gateway URL
    pub utcp_gateway_url: String,

    /// Input parameters (converted to Rhai Dynamic)
    pub inputs: Map,

    /// Loaded prompts
    pub prompts: HashMap<String, String>,

    /// Scope for scoped tool access (passed to UTCP calls)
    pub scope: Option<String>,

    /// Default LLM tool for this flow
    pub default_llm: Option<String>,

    /// Channel for emitting partial updates
    pub partial_tx: mpsc::Sender<FlowPartial>,

    /// Channel for emitting log messages
    pub log_tx: mpsc::Sender<FlowLog>,

    /// Resumable backend for defer/resume
    pub resumable_backend: Arc<dyn ResumableBackend>,

    /// Resume data (populated when resuming a deferred flow)
    pub resume_data: Option<Map>,
}

impl RhaiFlowContext {
    /// Register all Rhai API functions with the engine
    pub fn register_api(engine: &mut Engine) {
        // Register custom types
        engine.register_type_with_name::<RhaiFlowContext>("FlowContext");
        engine.register_type_with_name::<RhaiUtcpClient>("UtcpClient");
        engine.register_type_with_name::<RhaiInvocationStream>("InvocationStream");
        engine.register_type_with_name::<RhaiStreamIterator>("InvocationStreamIterator");
        engine.register_iterator::<RhaiStreamIterator>();

        // Register JSON helper functions
        crate::rhai_json_helpers::register_json_helpers(engine);

        // Register retry helper functions
        let registry = std::sync::Arc::new(crate::rhai_retry::CircuitBreakerRegistry::new(
            crate::rhai_retry::RetryConfig::default(),
        ));
        crate::rhai_retry::register_retry_helpers(engine, registry);

        // Register task executor functions
        crate::task_executor::register_task_executor(engine);

        // Register tool validator functions
        crate::tool_validator::register_tool_validator(engine);

        // Register context manager functions
        crate::context_manager::register_context_manager(engine);

        // Register flow composition functions
        crate::flow_composition::register_flow_composition(engine);

        // Register function calling functions
        crate::function_calling::register_function_calling(engine);

        // Register session tapping API
        crate::rhai_tapping::register_tapping_api(engine);

        // Property getters
        engine.register_get("inputs", |ctx: &mut RhaiFlowContext| ctx.inputs.clone());
        engine.register_get("session_id", |ctx: &mut RhaiFlowContext| {
            ctx.session_id.clone()
        });
        engine.register_get("flow_name", |ctx: &mut RhaiFlowContext| {
            ctx.flow_name.clone()
        });
        engine.register_get("scope", |ctx: &mut RhaiFlowContext| {
            ctx.scope.clone().unwrap_or_default()
        });
        engine.register_get("default_llm", |ctx: &mut RhaiFlowContext| {
            ctx.get_default_llm()
        });

        // Map helpers (enable map.get(key, default))
        engine.register_fn(
            "get",
            |map: &mut Map, key: &str, default: Dynamic| -> Dynamic {
                map.get(key).cloned().unwrap_or(default)
            },
        );

        // Access UTCP client
        engine.register_fn("utcp", |ctx: &mut RhaiFlowContext| RhaiUtcpClient {
            gateway_url: ctx.utcp_gateway_url.clone(),
            scope: ctx.scope.clone(),
            session_id: ctx.session_id.clone(),
        });

        // Emit partial update
        engine.register_fn("emit_partial", |ctx: &mut RhaiFlowContext, data: Map| {
            ctx.emit_partial_sync(data)
        });

        // Defer flow for human-in-loop
        engine.register_fn(
            "defer",
            |ctx: &mut RhaiFlowContext,
             reason: &str,
             context_data: Map|
             -> Result<String, Box<rhai::EvalAltResult>> {
                ctx.defer_flow_sync(reason, context_data)
                    .map_err(|e| e.to_string().into())
            },
        );

        // Suspend for webhook (with correlation ID for routing)
        engine.register_fn(
            "suspend_for_webhook",
            |ctx: &mut RhaiFlowContext,
             correlation_id: &str,
             context_data: Map,
             ttl_seconds: i64|
             -> Result<String, Box<rhai::EvalAltResult>> {
                ctx.suspend_for_webhook_sync(correlation_id, context_data, ttl_seconds)
                    .map_err(|e| e.to_string().into())
            },
        );

        // Check if flow was resumed (vs fresh execution)
        engine.register_fn("is_resumed", |ctx: &RhaiFlowContext| -> bool {
            ctx.is_resumed()
        });

        // Get resume data (webhook payload or resume parameters)
        engine.register_fn("get_resume_data", |ctx: &RhaiFlowContext| -> Map {
            ctx.get_resume_data()
        });

        // Logging
        engine.register_fn("log_info", |ctx: &mut RhaiFlowContext, msg: &str| {
            ctx.log_sync("info", msg)
        });

        engine.register_fn("log_warn", |ctx: &mut RhaiFlowContext, msg: &str| {
            ctx.log_sync("warn", msg)
        });

        engine.register_fn("log_error", |ctx: &mut RhaiFlowContext, msg: &str| {
            ctx.log_sync("error", msg)
        });

        // List available tools (discovery)
        engine.register_fn(
            "list_tools",
            |ctx: &mut RhaiFlowContext, query: Map| -> Result<Map, Box<rhai::EvalAltResult>> {
                ctx.list_tools_sync(query).map_err(|e| e.to_string().into())
            },
        );

        // Get default LLM for this flow
        engine.register_fn("get_llm", |ctx: &mut RhaiFlowContext| -> String {
            ctx.get_default_llm()
        });

        // Get scope (tenant) for this flow
        engine.register_fn("get_scope", |ctx: &mut RhaiFlowContext| -> String {
            ctx.scope.clone().unwrap_or_default()
        });

        // Execute task graph
        engine.register_fn(
            "execute_task_graph",
            |ctx: &mut RhaiFlowContext,
             tasks: rhai::Array|
             -> Result<Map, Box<rhai::EvalAltResult>> {
                ctx.execute_task_graph_sync(tasks)
                    .map_err(|e| e.to_string().into())
            },
        );

        // UTCP client methods
        engine.register_fn(
            "invoke",
            |client: &mut RhaiUtcpClient,
             tool: &str,
             params: Map|
             -> Result<RhaiInvocationStream, Box<rhai::EvalAltResult>> {
                client
                    .invoke_sync(tool, params)
                    .map_err(|e| e.to_string().into())
            },
        );

        // UTCP client with retry - requires config
        engine.register_fn(
            "invoke_with_retry",
            |client: &mut RhaiUtcpClient,
             tool: &str,
             params: Map,
             config: crate::rhai_retry::RetryConfig|
             -> Result<RhaiInvocationStream, Box<rhai::EvalAltResult>> {
                // Create retryable client on the fly
                let registry = std::sync::Arc::new(crate::rhai_retry::CircuitBreakerRegistry::new(
                    config.clone(),
                ));
                let retryable =
                    crate::rhai_retry::RetryableUtcpClient::new(client.clone(), config, registry);
                retryable
                    .invoke_with_retry(tool, params)
                    .map_err(|e| e.to_string().into())
            },
        );

        // Invocation stream methods
        engine.register_fn(
            "await_output",
            |stream: &mut RhaiInvocationStream| -> Result<Map, Box<rhai::EvalAltResult>> {
                stream.await_output_sync().map_err(|e| e.to_string().into())
            },
        );

        engine.register_fn(
            "final_text",
            |stream: &mut RhaiInvocationStream| -> Result<String, Box<rhai::EvalAltResult>> {
                stream.final_text_sync().map_err(|e| e.to_string().into())
            },
        );

        engine.register_fn("stream", |stream: &mut RhaiInvocationStream| -> Result<RhaiStreamIterator, Box<rhai::EvalAltResult>> {
            stream.stream_sync().map_err(|e| e.to_string().into())
        });
    }

    fn emit_partial_sync(&self, data: Map) -> Result<(), Box<rhai::EvalAltResult>> {
        let partial = FlowPartial {
            data: rhai_map_to_hashmap(data),
            stage: String::new(),
            content_type: "json".to_string(),
            timestamp: Some(prost_types::Timestamp {
                seconds: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64,
                nanos: 0,
            }),
        };

        let _ = self.partial_tx.try_send(partial);
        Ok(())
    }

    fn defer_flow_sync(&self, reason: &str, context_data: Map) -> FlowResult<String> {
        let context_json = rhai_map_to_json(context_data)?;

        let state = create_deferred_state(
            self.flow_name.clone(),
            self.session_id.clone(),
            reason.to_string(),
            context_json,
            3600, // 1 hour TTL
            self.scope.clone(),
        );

        // Call async method from sync context using tokio runtime
        let token = tokio::runtime::Handle::current()
            .block_on(self.resumable_backend.store_deferred_state(state))?;
        Ok(token)
    }

    /// Suspend flow for webhook resumption with correlation ID
    fn suspend_for_webhook_sync(
        &self,
        correlation_id: &str,
        context_data: Map,
        ttl_seconds: i64,
    ) -> FlowResult<String> {
        // Add correlation ID to context data for webhook routing
        let mut enhanced_data = rhai_map_to_json(context_data)?;
        if let serde_json::Value::Object(ref mut map) = enhanced_data {
            map.insert(
                "_correlation_id".to_string(),
                serde_json::Value::String(correlation_id.to_string()),
            );
        }

        let reason = format!("Waiting for webhook (correlation: {})", correlation_id);

        let state = create_deferred_state(
            self.flow_name.clone(),
            self.session_id.clone(),
            reason,
            enhanced_data,
            ttl_seconds as u64,
            self.scope.clone(),
        );

        // Call async method from sync context using tokio runtime
        let token = tokio::runtime::Handle::current()
            .block_on(self.resumable_backend.store_deferred_state(state))?;

        self.log_sync(
            "info",
            &format!(
                "Flow suspended for webhook: correlation_id={}, token={}",
                correlation_id, token
            ),
        );

        Ok(token)
    }

    /// Check if this flow was resumed (vs fresh execution)
    fn is_resumed(&self) -> bool {
        self.resume_data.is_some()
    }

    /// Get resume data (webhook payload or resume parameters)
    fn get_resume_data(&self) -> Map {
        self.resume_data.clone().unwrap_or_default()
    }

    fn log_sync(&self, level: &str, message: &str) {
        let log = FlowLog {
            level: level.to_string(),
            message: message.to_string(),
            timestamp: Some(prost_types::Timestamp {
                seconds: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64,
                nanos: 0,
            }),
            metadata: HashMap::new(),
        };

        let _ = self.log_tx.try_send(log);
    }

    fn list_tools_sync(&self, query: Map) -> FlowResult<Map> {
        debug!(
            "ListTools called with query: {:?}, scope: {:?}",
            query, self.scope
        );

        // Extract query parameters
        let keyword_query = query
            .get("query")
            .map(|v| v.to_string())
            .unwrap_or_default();

        let semantic_query = query
            .get("semantic_query")
            .map(|v| v.to_string())
            .unwrap_or_default();

        let max_results = query
            .get("max_results")
            .and_then(|v| v.as_int().ok())
            .unwrap_or(10) as u32;

        let ranking = query
            .get("ranking")
            .and_then(|v| v.as_int().ok())
            .unwrap_or(4) as i32; // Default: RELEVANCE_SCORE

        let include_usage_stats = query
            .get("include_usage_stats")
            .and_then(|v| v.as_bool().ok())
            .unwrap_or(false);

        let include_tags: Vec<String> = query
            .get("include_tags")
            .and_then(|v| v.clone().try_cast::<rhai::Array>())
            .map(|arr| arr.iter().map(|v| v.to_string()).collect())
            .unwrap_or_default();

        let exclude_tags: Vec<String> = query
            .get("exclude_tags")
            .and_then(|v| v.clone().try_cast::<rhai::Array>())
            .map(|arr| arr.iter().map(|v| v.to_string()).collect())
            .unwrap_or_default();

        // Create gRPC request
        let mut grpc_request = Request::new(ListToolsRequest {
            query: keyword_query,
            include_tags,
            exclude_tags,
            semantic_query,
            max_results,
            ranking,
            include_usage_stats,
        });

        // Add scope to metadata if present
        if let Some(scope) = &self.scope {
            if let Ok(metadata_value) = MetadataValue::try_from(scope.as_str()) {
                grpc_request
                    .metadata_mut()
                    .insert("x-utcp-scope", metadata_value);
            }
        }

        // Execute gRPC call synchronously (block on async)
        let gateway_url = self.utcp_gateway_url.clone();
        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let mut client = UtcpServiceV1Client::connect(gateway_url)
                    .await
                    .map_err(|e| {
                        FlowError::UtcpError(format!("Failed to connect to UTCP gateway: {}", e))
                    })?;

                let response = client
                    .list_tools(grpc_request)
                    .await
                    .map_err(|e| FlowError::UtcpError(format!("ListTools RPC failed: {}", e)))?
                    .into_inner();

                Ok::<_, FlowError>(response)
            })
        })?;

        // Convert to Rhai Map
        let mut results = rhai::Array::new();
        for tool_result in result.results {
            let mut result_map = Map::new();

            // Tool info
            if let Some(tool) = tool_result.tool {
                let mut tool_map = Map::new();
                tool_map.insert("name".into(), Dynamic::from(tool.name));
                tool_map.insert("version".into(), Dynamic::from(tool.version));
                tool_map.insert("provider".into(), Dynamic::from(tool.provider));

                if let Some(interface) = tool.interface {
                    let mut interface_map = Map::new();
                    interface_map
                        .insert("description".into(), Dynamic::from(interface.description));
                    tool_map.insert("interface".into(), Dynamic::from(interface_map));
                }

                let tags_array: rhai::Array = tool.tags.into_iter().map(Dynamic::from).collect();
                tool_map.insert("tags".into(), Dynamic::from(tags_array));

                let safety_tags: rhai::Array =
                    tool.safety_tags.into_iter().map(Dynamic::from).collect();
                tool_map.insert("safety_tags".into(), Dynamic::from(safety_tags));

                if !tool.metadata.is_empty() {
                    let mut metadata_map = Map::new();
                    for (key, value) in tool.metadata {
                        metadata_map.insert(key.into(), Dynamic::from(value));
                    }
                    tool_map.insert("metadata".into(), Dynamic::from(metadata_map));
                }

                if let Some(capabilities) = tool.capabilities {
                    let mut capabilities_map = Map::new();
                    capabilities_map.insert(
                        "supports_streaming".into(),
                        Dynamic::from(capabilities.supports_streaming),
                    );
                    capabilities_map.insert(
                        "supports_cancellation".into(),
                        Dynamic::from(capabilities.supports_cancellation),
                    );
                    capabilities_map.insert(
                        "supports_batch".into(),
                        Dynamic::from(capabilities.supports_batch),
                    );
                    capabilities_map
                        .insert("stateful".into(), Dynamic::from(capabilities.stateful));
                    capabilities_map.insert(
                        "requires_auth".into(),
                        Dynamic::from(capabilities.requires_auth),
                    );
                    capabilities_map.insert(
                        "max_batch_size".into(),
                        Dynamic::from(capabilities.max_batch_size as i64),
                    );
                    capabilities_map.insert(
                        "max_concurrency".into(),
                        Dynamic::from(capabilities.max_concurrency as i64),
                    );
                    capabilities_map.insert(
                        "queue_capacity".into(),
                        Dynamic::from(capabilities.queue_capacity as i64),
                    );
                    capabilities_map.insert(
                        "drop_strategy".into(),
                        Dynamic::from(capabilities.drop_strategy as i64),
                    );
                    capabilities_map.insert(
                        "priority_support".into(),
                        Dynamic::from(capabilities.priority_support),
                    );
                    tool_map.insert("capabilities".into(), Dynamic::from(capabilities_map));
                }

                if let Some(cost_model) = tool.cost_model {
                    let mut cost_map = Map::new();
                    cost_map.insert("unit".into(), Dynamic::from(cost_model.unit));
                    cost_map.insert(
                        "price_per_unit".into(),
                        Dynamic::from(cost_model.price_per_unit),
                    );
                    cost_map.insert("currency".into(), Dynamic::from(cost_model.currency));
                    tool_map.insert("cost_model".into(), Dynamic::from(cost_map));
                }

                if let Some(access) = tool.access {
                    let mut access_map = Map::new();
                    access_map.insert("visibility".into(), Dynamic::from(access.visibility as i64));
                    let allow_tenants: rhai::Array = access
                        .allow_tenants
                        .into_iter()
                        .map(Dynamic::from)
                        .collect();
                    let required_keys: rhai::Array = access
                        .required_keys
                        .into_iter()
                        .map(Dynamic::from)
                        .collect();
                    access_map.insert("allow_tenants".into(), Dynamic::from(allow_tenants));
                    access_map.insert("required_keys".into(), Dynamic::from(required_keys));
                    tool_map.insert("access".into(), Dynamic::from(access_map));
                }

                if let Some(metadata_v2) = tool.metadata_v2 {
                    let mut metadata_v2_map = Map::new();
                    let categories: rhai::Array = metadata_v2
                        .categories
                        .into_iter()
                        .map(Dynamic::from)
                        .collect();
                    metadata_v2_map.insert("categories".into(), Dynamic::from(categories));

                    let keywords: rhai::Array = metadata_v2
                        .keywords
                        .into_iter()
                        .map(Dynamic::from)
                        .collect();
                    metadata_v2_map.insert("keywords".into(), Dynamic::from(keywords));

                    let use_cases: rhai::Array = metadata_v2
                        .use_cases
                        .into_iter()
                        .map(Dynamic::from)
                        .collect();
                    metadata_v2_map.insert("use_cases".into(), Dynamic::from(use_cases));

                    metadata_v2_map.insert(
                        "invocation_count".into(),
                        Dynamic::from(metadata_v2.invocation_count as i64),
                    );
                    metadata_v2_map.insert(
                        "avg_success_rate".into(),
                        Dynamic::from(metadata_v2.avg_success_rate),
                    );

                    if let Some(last_used) = metadata_v2.last_used {
                        let mut ts_map = Map::new();
                        ts_map.insert("seconds".into(), Dynamic::from(last_used.seconds));
                        ts_map.insert("nanos".into(), Dynamic::from(last_used.nanos));
                        metadata_v2_map.insert("last_used".into(), Dynamic::from(ts_map));
                    }

                    tool_map.insert("metadata_v2".into(), Dynamic::from(metadata_v2_map));
                }

                result_map.insert("tool".into(), Dynamic::from(tool_map));
            }

            // Relevance score
            result_map.insert(
                "relevance_score".into(),
                Dynamic::from(tool_result.relevance_score),
            );

            // Match reason
            result_map.insert(
                "match_reason".into(),
                Dynamic::from(tool_result.match_reason),
            );

            results.push(Dynamic::from(result_map));
        }

        let mut response = Map::new();
        response.insert("results".into(), Dynamic::from(results));
        response.insert(
            "total_available".into(),
            Dynamic::from(result.total_available as i64),
        );

        info!(
            "ListTools returned {} results (total available: {})",
            response
                .get("results")
                .and_then(|v| v.clone().try_cast::<rhai::Array>())
                .map(|a| a.len())
                .unwrap_or(0),
            result.total_available
        );

        Ok(response)
    }

    /// Get the default LLM tool name for this flow
    fn get_default_llm(&self) -> String {
        self.default_llm.clone().unwrap_or_else(|| {
            // Global fallback
            "ollama.chat.llama3.1-8b.v1".to_string()
        })
    }

    /// Execute task graph with dependency resolution and parallel execution
    fn execute_task_graph_sync(&self, tasks_array: rhai::Array) -> FlowResult<Map> {
        use crate::task_executor::{Task, TaskGraph};

        // Convert Rhai array to Task vector
        let mut tasks = Vec::new();

        for task_dynamic in tasks_array {
            if !task_dynamic.is::<Map>() {
                return Err(FlowError::ValidationFailed(
                    "Task must be a map/object".to_string(),
                ));
            }

            let task_map = task_dynamic.cast::<Map>();

            // Extract required fields
            let id = task_map
                .get("id")
                .ok_or_else(|| FlowError::MissingParameter("id".to_string()))?
                .to_string();

            let tool_name = task_map
                .get("tool")
                .ok_or_else(|| FlowError::MissingParameter("tool".to_string()))?
                .to_string();

            let params = task_map
                .get("params")
                .and_then(|p| {
                    if p.is::<Map>() {
                        Some(p.clone().cast::<Map>())
                    } else {
                        None
                    }
                })
                .unwrap_or_else(Map::new);

            // Extract dependencies
            let dependencies = task_map
                .get("depends_on")
                .and_then(|d| {
                    if d.is::<rhai::Array>() {
                        Some(
                            d.clone()
                                .cast::<rhai::Array>()
                                .iter()
                                .map(|v| v.to_string())
                                .collect(),
                        )
                    } else {
                        None
                    }
                })
                .unwrap_or_default();

            let retry_on_failure = task_map
                .get("retry")
                .and_then(|r| r.as_bool().ok())
                .unwrap_or(false);

            let timeout_ms = task_map.get("timeout_ms").and_then(|t| t.as_int().ok());

            tasks.push(Task {
                id,
                tool_name,
                params,
                dependencies,
                retry_on_failure,
                timeout_ms,
            });
        }

        if tasks.is_empty() {
            return Err(FlowError::ValidationFailed(
                "No tasks provided for execution".to_string(),
            ));
        }

        // Create task graph
        let graph = TaskGraph::new(tasks)?;

        // Create UTCP client
        let utcp_client = RhaiUtcpClient {
            gateway_url: self.utcp_gateway_url.clone(),
            scope: self.scope.clone(),
            session_id: self.session_id.clone(),
        };

        // Execute graph (block on async)
        let partial_tx = self.partial_tx.clone();
        let results = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                // Progress callback
                let callback = Box::new(move |stage: String, message: String| {
                    let mut data = Map::new();
                    data.insert("stage".into(), Dynamic::from(stage));
                    data.insert("message".into(), Dynamic::from(message));

                    let partial = crate::orchestrator::v1::FlowPartial {
                        data: rhai_map_to_hashmap(data),
                        stage: "task_graph".to_string(),
                        content_type: "json".to_string(),
                        timestamp: Some(prost_types::Timestamp {
                            seconds: std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_secs() as i64,
                            nanos: 0,
                        }),
                    };

                    let _ = partial_tx.try_send(partial);
                });

                graph.execute(utcp_client, Some(callback)).await
            })
        })?;

        // Convert results to Rhai map
        let mut result_map = Map::new();

        for (task_id, task_result) in results {
            let mut task_result_map = Map::new();
            task_result_map.insert("success".into(), Dynamic::from(task_result.success));
            task_result_map.insert("duration_ms".into(), Dynamic::from(task_result.duration_ms));
            task_result_map.insert(
                "retry_count".into(),
                Dynamic::from(task_result.retry_count as i64),
            );

            if let Some(output) = task_result.output {
                task_result_map.insert("output".into(), Dynamic::from(output));
            }

            if let Some(error) = task_result.error {
                task_result_map.insert("error".into(), Dynamic::from(error));
            }

            result_map.insert(task_id.into(), Dynamic::from(task_result_map));
        }

        Ok(result_map)
    }
}

/// UTCP client wrapper for Rhai
#[derive(Clone)]
pub struct RhaiUtcpClient {
    gateway_url: String,
    scope: Option<String>,
    session_id: String,
}

impl RhaiUtcpClient {
    pub(crate) fn invoke_sync(
        &self,
        tool_name: &str,
        params: Map,
    ) -> FlowResult<RhaiInvocationStream> {
        debug!("UTCP invoke: {} with params: {:?}", tool_name, params);

        // Convert Rhai Map to protobuf parameters
        let protobuf_params = rhai_map_to_protobuf(params);

        // Convert BTreeMap to HashMap for StartInvocation
        let params_hashmap: HashMap<String, prost_types::Value> =
            protobuf_params.into_iter().collect();

        let tool_name_string = tool_name.to_string();

        // Create StartInvocation message
        let start_msg = StartInvocation {
            tool_name: tool_name_string.clone(),
            session_id: self.session_id.clone(),
            parameters: params_hashmap,
            idempotency_key: String::new(),
            trace_id: String::new(),
            tenant: self.scope.clone().unwrap_or_default(), // Pass scope as tenant
            timeout_ms: 0,                                  // Use tool default
            priority: 0,                                    // Normal priority
            tool_key: String::new(),                        // No private key
        };

        let client_msg = InvokeClientMsg {
            msg: Some(utcp_core::utcp::v1::invoke_client_msg::Msg::Start(
                start_msg,
            )),
        };

        // Execute gRPC call synchronously
        let gateway_url = self.gateway_url.clone();
        let scope = self.scope.clone();

        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let mut client = UtcpServiceV1Client::connect(gateway_url)
                    .await
                    .map_err(|e| {
                        FlowError::UtcpError(format!("Failed to connect to UTCP gateway: {}", e))
                    })?;

                // Create request with metadata
                let mut request = Request::new(tokio_stream::once(client_msg));

                // Add scope to metadata if present
                if let Some(scope_value) = scope {
                    if let Ok(metadata_value) = MetadataValue::try_from(scope_value.as_str()) {
                        request
                            .metadata_mut()
                            .insert("x-utcp-scope", metadata_value);
                    }
                }

                // Open bidirectional stream
                let response = client
                    .invoke(request)
                    .await
                    .map_err(|e| FlowError::UtcpError(format!("Invoke RPC failed: {}", e)))?;

                let stream = response.into_inner();

                let (chunk_tx, chunk_rx) = std_mpsc::channel::<StreamMessage>();
                let output_state = Arc::new(StreamOutputState::new());

                let output_state_clone = output_state.clone();
                let tool_name_for_task = tool_name_string.clone();
                tokio::spawn(async move {
                    let mut stream = stream;
                    let mut has_started = false;
                    let mut completed_sent = false;

                    loop {
                        let message = match stream.message().await {
                            Ok(Some(msg)) => msg,
                            Ok(None) => break,
                            Err(err) => {
                                output_state_clone
                                    .set_error(StreamError::Utcp(format!("Stream error: {}", err)));
                                break;
                            }
                        };

                        match message.msg {
                            Some(utcp_core::utcp::v1::invoke_server_msg::Msg::Started(_)) => {
                                debug!("Tool {} started", tool_name_for_task);
                                has_started = true;
                            }
                            Some(utcp_core::utcp::v1::invoke_server_msg::Msg::Partial(partial)) => {
                                let mut partial_map = Map::new();
                                partial_map
                                    .insert("progress".into(), Dynamic::from(partial.progress));

                                if let Some(payload) = partial.payload {
                                    match payload {
                                        utcp_core::utcp::v1::partial::Payload::Tokens(tokens) => {
                                            partial_map
                                                .insert("type".into(), Dynamic::from("tokens"));
                                            partial_map
                                                .insert("data".into(), Dynamic::from(tokens));
                                        }
                                        utcp_core::utcp::v1::partial::Payload::Chunk(bytes) => {
                                            partial_map
                                                .insert("type".into(), Dynamic::from("chunk"));
                                            match String::from_utf8(bytes.clone()) {
                                                Ok(text) => {
                                                    partial_map
                                                        .insert("data".into(), Dynamic::from(text));
                                                }
                                                Err(_) => {
                                                    let encoded =
                                                        general_purpose::STANDARD.encode(bytes);
                                                    partial_map.insert(
                                                        "data".into(),
                                                        Dynamic::from(encoded.clone()),
                                                    );
                                                    partial_map.insert(
                                                        "data_base64".into(),
                                                        Dynamic::from(encoded),
                                                    );
                                                }
                                            }
                                        }
                                        utcp_core::utcp::v1::partial::Payload::Delta(delta) => {
                                            partial_map
                                                .insert("type".into(), Dynamic::from("delta"));
                                            let mut delta_map = Map::new();
                                            for (key, value) in delta.fields {
                                                delta_map.insert(
                                                    key.into(),
                                                    protobuf_to_rhai_dynamic(&value),
                                                );
                                            }
                                            partial_map
                                                .insert("data".into(), Dynamic::from(delta_map));
                                        }
                                    }
                                }

                                let _ = chunk_tx.send(StreamMessage::Partial(partial_map));
                            }
                            Some(utcp_core::utcp::v1::invoke_server_msg::Msg::Output(output)) => {
                                let mut output_map = Map::new();
                                for (key, value) in output.data {
                                    output_map.insert(key.into(), protobuf_to_rhai_dynamic(&value));
                                }
                                output_state_clone.set_success(output_map);
                                let _ = chunk_tx.send(StreamMessage::Completed);
                                completed_sent = true;
                                break;
                            }
                            Some(utcp_core::utcp::v1::invoke_server_msg::Msg::Failure(failure)) => {
                                let error = failure.error.unwrap_or_default();
                                output_state_clone.set_error(StreamError::Utcp(format!(
                                    "Tool invocation failed: {} ({})",
                                    error.message, error.code
                                )));
                                let _ = chunk_tx.send(StreamMessage::Completed);
                                completed_sent = true;
                                break;
                            }
                            Some(utcp_core::utcp::v1::invoke_server_msg::Msg::Log(log)) => {
                                debug!("[{}] {}: {}", tool_name_for_task, log.level, log.message);
                            }
                            Some(utcp_core::utcp::v1::invoke_server_msg::Msg::Deferred(
                                deferred,
                            )) => {
                                let mut deferred_map = Map::new();
                                deferred_map.insert("type".into(), Dynamic::from("deferred"));
                                deferred_map
                                    .insert("reason".into(), Dynamic::from(deferred.reason));
                                deferred_map.insert("progress".into(), Dynamic::from(0.0_f64));
                                let _ = chunk_tx.send(StreamMessage::Partial(deferred_map));
                            }
                            _ => {
                                // Ignore other message types (metrics, etc.)
                            }
                        }
                    }

                    if !completed_sent {
                        if !has_started {
                            output_state_clone.set_error(StreamError::ExecutionFailed(format!(
                                "Tool {} never started",
                                tool_name_for_task
                            )));
                        } else if !output_state_clone.is_set() {
                            output_state_clone.set_error(StreamError::ExecutionFailed(format!(
                                "Tool {} completed without final output",
                                tool_name_for_task
                            )));
                        }

                        let _ = chunk_tx.send(StreamMessage::Completed);
                    }
                });

                Ok(RhaiInvocationStream::new(chunk_rx, output_state))
            })
        })
    }
}

/// Invocation stream wrapper for Rhai iteration
#[derive(Clone)]
pub struct RhaiInvocationStream {
    chunk_receiver: Arc<Mutex<Option<std_mpsc::Receiver<StreamMessage>>>>,
    output_state: Arc<StreamOutputState>,
}

impl RhaiInvocationStream {
    fn new(
        chunk_receiver: std_mpsc::Receiver<StreamMessage>,
        output_state: Arc<StreamOutputState>,
    ) -> Self {
        Self {
            chunk_receiver: Arc::new(Mutex::new(Some(chunk_receiver))),
            output_state,
        }
    }

    fn stream_sync(&mut self) -> FlowResult<RhaiStreamIterator> {
        let receiver = self
            .chunk_receiver
            .lock()
            .map_err(|_| FlowError::Internal("Failed to lock stream receiver".to_string()))?
            .take()
            .ok_or_else(|| {
                FlowError::ExecutionFailed("Stream has already been consumed".to_string())
            })?;

        Ok(RhaiStreamIterator::new(receiver))
    }

    pub(crate) fn await_output_sync(&self) -> FlowResult<Map> {
        match self.output_state.wait_result() {
            StreamFinalState::Success(map) => Ok(map),
            StreamFinalState::Error(StreamError::Utcp(message)) => {
                Err(FlowError::UtcpError(message))
            }
            StreamFinalState::Error(StreamError::ExecutionFailed(message)) => {
                Err(FlowError::ExecutionFailed(message))
            }
        }
    }

    fn final_text_sync(&self) -> FlowResult<String> {
        let output = self.await_output_sync()?;

        // Try to extract text from common fields
        if let Some(content) = output.get("content") {
            return Ok(content.to_string());
        }

        if let Some(text) = output.get("text") {
            return Ok(text.to_string());
        }

        // Convert entire output to JSON string
        let json = rhai_map_to_json(output)?;
        Ok(json.to_string())
    }
}

/// Iterator over streamed invocation partials (exposed to Rhai `for` loops)
pub struct RhaiStreamIterator {
    receiver: Arc<Mutex<std_mpsc::Receiver<StreamMessage>>>,
    finished: Arc<AtomicBool>,
}

impl RhaiStreamIterator {
    fn new(receiver: std_mpsc::Receiver<StreamMessage>) -> Self {
        Self {
            receiver: Arc::new(Mutex::new(receiver)),
            finished: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl Clone for RhaiStreamIterator {
    fn clone(&self) -> Self {
        Self {
            receiver: self.receiver.clone(),
            finished: self.finished.clone(),
        }
    }
}

impl Iterator for RhaiStreamIterator {
    type Item = Dynamic;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished.load(Ordering::SeqCst) {
            return None;
        }

        let message = {
            let receiver_guard = self.receiver.lock().ok()?;
            receiver_guard.recv().ok()
        };

        match message {
            Some(StreamMessage::Partial(partial)) => Some(Dynamic::from(partial)),
            Some(StreamMessage::Completed) | None => {
                self.finished.store(true, Ordering::SeqCst);
                None
            }
        }
    }
}

#[derive(Clone)]
enum StreamFinalState {
    Success(Map),
    Error(StreamError),
}

#[derive(Clone)]
enum StreamError {
    Utcp(String),
    ExecutionFailed(String),
}

struct StreamOutputState {
    state: Mutex<Option<StreamFinalState>>,
    condvar: Condvar,
}

impl StreamOutputState {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
            condvar: Condvar::new(),
        }
    }

    fn set_success(&self, map: Map) {
        let mut guard = self.state.lock().unwrap();
        *guard = Some(StreamFinalState::Success(map));
        self.condvar.notify_all();
    }

    fn set_error(&self, error: StreamError) {
        let mut guard = self.state.lock().unwrap();
        *guard = Some(StreamFinalState::Error(error));
        self.condvar.notify_all();
    }

    fn is_set(&self) -> bool {
        self.state.lock().unwrap().is_some()
    }

    fn wait_result(&self) -> StreamFinalState {
        let mut guard = self.state.lock().unwrap();
        while guard.is_none() {
            guard = self.condvar.wait(guard).unwrap();
        }
        guard.clone().unwrap()
    }
}

enum StreamMessage {
    Partial(Map),
    Completed,
}

/// Convert Rhai Map to protobuf Value map (BTreeMap for Struct.fields)
fn rhai_map_to_protobuf(map: Map) -> std::collections::BTreeMap<String, prost_types::Value> {
    let mut result = std::collections::BTreeMap::new();

    for (key, value) in map {
        result.insert(key.to_string(), rhai_dynamic_to_protobuf(value));
    }

    result
}

/// Convert Rhai Map to protobuf Value map (HashMap for FlowPartial.data)
fn rhai_map_to_hashmap(map: Map) -> HashMap<String, prost_types::Value> {
    let mut result = HashMap::new();

    for (key, value) in map {
        result.insert(key.to_string(), rhai_dynamic_to_protobuf(value));
    }

    result
}

/// Convert Rhai Dynamic to protobuf Value
fn rhai_dynamic_to_protobuf(dynamic: Dynamic) -> prost_types::Value {
    if dynamic.is::<i64>() {
        prost_types::Value {
            kind: Some(Kind::NumberValue(dynamic.as_int().unwrap() as f64)),
        }
    } else if dynamic.is::<f64>() {
        prost_types::Value {
            kind: Some(Kind::NumberValue(dynamic.as_float().unwrap())),
        }
    } else if dynamic.is::<bool>() {
        prost_types::Value {
            kind: Some(Kind::BoolValue(dynamic.as_bool().unwrap())),
        }
    } else if dynamic.is::<String>() {
        prost_types::Value {
            kind: Some(Kind::StringValue(dynamic.to_string())),
        }
    } else if dynamic.is::<rhai::Array>() {
        let arr = dynamic.cast::<rhai::Array>();
        let list = prost_types::ListValue {
            values: arr.into_iter().map(rhai_dynamic_to_protobuf).collect(),
        };
        prost_types::Value {
            kind: Some(Kind::ListValue(list)),
        }
    } else if dynamic.is::<Map>() {
        let map = dynamic.cast::<Map>();
        prost_types::Value {
            kind: Some(Kind::StructValue(prost_types::Struct {
                fields: rhai_map_to_protobuf(map),
            })),
        }
    } else {
        prost_types::Value {
            kind: Some(Kind::NullValue(0)),
        }
    }
}

/// Convert Rhai Map to serde_json::Value
fn rhai_map_to_json(map: Map) -> FlowResult<serde_json::Value> {
    let mut json_map = serde_json::Map::new();

    for (key, value) in map {
        json_map.insert(key.to_string(), rhai_dynamic_to_json(value)?);
    }

    Ok(serde_json::Value::Object(json_map))
}

/// Convert Rhai Dynamic to serde_json::Value
fn rhai_dynamic_to_json(dynamic: Dynamic) -> FlowResult<serde_json::Value> {
    if dynamic.is::<i64>() {
        Ok(serde_json::Value::Number(serde_json::Number::from(
            dynamic.as_int().unwrap(),
        )))
    } else if dynamic.is::<f64>() {
        Ok(serde_json::Value::Number(
            serde_json::Number::from_f64(dynamic.as_float().unwrap()).unwrap(),
        ))
    } else if dynamic.is::<bool>() {
        Ok(serde_json::Value::Bool(dynamic.as_bool().unwrap()))
    } else if dynamic.is::<String>() {
        Ok(serde_json::Value::String(dynamic.to_string()))
    } else if dynamic.is::<rhai::Array>() {
        let arr = dynamic.cast::<rhai::Array>();
        let json_arr: Result<Vec<_>, _> = arr.into_iter().map(rhai_dynamic_to_json).collect();
        Ok(serde_json::Value::Array(json_arr?))
    } else if dynamic.is::<Map>() {
        let map = dynamic.cast::<Map>();
        rhai_map_to_json(map)
    } else {
        Ok(serde_json::Value::Null)
    }
}

/// Convert protobuf Value to Rhai Dynamic
pub fn protobuf_to_rhai_dynamic(value: &prost_types::Value) -> Dynamic {
    match &value.kind {
        Some(Kind::NullValue(_)) => Dynamic::UNIT,
        Some(Kind::NumberValue(n)) => Dynamic::from(*n),
        Some(Kind::StringValue(s)) => Dynamic::from(s.clone()),
        Some(Kind::BoolValue(b)) => Dynamic::from(*b),
        Some(Kind::StructValue(s)) => {
            let mut map = Map::new();
            for (k, v) in &s.fields {
                map.insert(k.clone().into(), protobuf_to_rhai_dynamic(v));
            }
            Dynamic::from(map)
        }
        Some(Kind::ListValue(l)) => {
            let arr: rhai::Array = l.values.iter().map(protobuf_to_rhai_dynamic).collect();
            Dynamic::from(arr)
        }
        None => Dynamic::UNIT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rhai_to_protobuf_conversion() {
        let mut map = Map::new();
        map.insert("name".into(), Dynamic::from("test"));
        map.insert("age".into(), Dynamic::from(30_i64));
        map.insert("active".into(), Dynamic::from(true));

        let protobuf_map = rhai_map_to_protobuf(map);

        assert_eq!(protobuf_map.len(), 3);
        assert!(matches!(
            protobuf_map.get("name").unwrap().kind,
            Some(Kind::StringValue(_))
        ));
    }

    #[test]
    fn test_rhai_to_json_conversion() {
        let mut map = Map::new();
        map.insert("key".into(), Dynamic::from("value"));

        let json = rhai_map_to_json(map).unwrap();
        assert_eq!(json["key"], "value");
    }
}
