use crate::engine_pool::EnginePool;
use crate::error::{FlowError, FlowResult};
use crate::orchestrator::v1::{FlowLog, FlowOutput, FlowPartial};
use crate::prompt_repo::PromptRepository;
use crate::registry::{FlowDefinition, FlowRegistry};
use crate::resumable::ResumableBackend;
use crate::rhai_context::{protobuf_to_rhai_dynamic, RhaiFlowContext};
use prost_types::value::Kind;
use rhai::{Dynamic, Map, Scope};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tracing::{debug, error, info};
use uuid::Uuid;

/// Flow execution engine with optimized engine pooling and AST caching
pub struct FlowExecutor {
    registry: Arc<FlowRegistry>,
    prompt_repo: Arc<PromptRepository>,
    resumable_backend: Arc<dyn ResumableBackend>,
    utcp_gateway_url: String,
    /// Shared engine pool (eliminates 7-15ms overhead per execution)
    engine_pool: Arc<EnginePool>,
}

/// Execution request
pub struct ExecutionRequest {
    pub flow_name: String,
    pub session_id: Option<String>,
    pub inputs: HashMap<String, prost_types::Value>,
    pub scope: Option<String>,
    pub trace_id: Option<String>,
    pub stream_partials: bool,
}

/// Execution channels for streaming output
pub struct ExecutionChannels {
    pub partial_rx: mpsc::Receiver<FlowPartial>,
    pub log_rx: mpsc::Receiver<FlowLog>,
    pub output_rx: mpsc::Receiver<FlowResult<FlowOutput>>,
}

impl FlowExecutor {
    pub fn new(
        registry: Arc<FlowRegistry>,
        prompt_repo: Arc<PromptRepository>,
        resumable_backend: Arc<dyn ResumableBackend>,
        utcp_gateway_url: String,
    ) -> Self {
        Self {
            registry,
            prompt_repo,
            resumable_backend,
            utcp_gateway_url,
            engine_pool: Arc::new(EnginePool::new()),
        }
    }

    /// Execute a flow
    pub fn execute(&self, request: ExecutionRequest) -> FlowResult<ExecutionChannels> {
        // Get flow definition
        let flow_def = self.registry.get_flow(&request.flow_name)?;

        // Validate inputs
        self.validate_inputs(&flow_def, &request.inputs)?;

        // Generate session ID if not provided
        let session_id = request
            .session_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        // Create channels
        let (partial_tx, partial_rx) = mpsc::channel(100);
        let (log_tx, log_rx) = mpsc::channel(100);
        let (output_tx, output_rx) = mpsc::channel(1);

        // Load prompts for this flow
        let prompts = self.load_flow_prompts(&flow_def)?;

        // Spawn execution task
        let executor = self.clone();
        let req = request;
        let session_id_clone = session_id.clone();

        tokio::spawn(async move {
            let result = executor
                .execute_flow_internal(
                    flow_def,
                    session_id_clone,
                    req.inputs,
                    prompts,
                    req.scope,
                    partial_tx,
                    log_tx,
                    None, // No resume data
                )
                .await;

            let _ = output_tx.send(result).await;
        });

        Ok(ExecutionChannels {
            partial_rx,
            log_rx,
            output_rx,
        })
    }

    /// Resume a deferred flow
    pub async fn resume(
        &self,
        resume_token: String,
        resume_data: HashMap<String, prost_types::Value>,
    ) -> FlowResult<ExecutionChannels> {
        // Get deferred state
        let state = self
            .resumable_backend
            .get_deferred_state(&resume_token)
            .await?;

        // Get flow definition
        let flow_def = self.registry.get_flow(&state.flow_name)?;

        // Create channels
        let (partial_tx, partial_rx) = mpsc::channel(100);
        let (log_tx, log_rx) = mpsc::channel(100);
        let (output_tx, output_rx) = mpsc::channel(1);

        // Load prompts
        let prompts = self.load_flow_prompts(&flow_def)?;

        // Convert resume_data to Rhai Map
        let resume_map = self.protobuf_map_to_rhai(&resume_data);

        // Spawn execution task
        let executor = self.clone();
        let session_id = state.session_id.clone();
        let scope = state.scope.clone();

        // Parse original inputs from deferred context
        let inputs: HashMap<String, prost_types::Value> =
            if let serde_json::Value::Object(obj) = state.context {
                obj.into_iter()
                    .filter_map(|(k, v)| self.json_to_protobuf_value(v).map(|pv| (k, pv)))
                    .collect()
            } else {
                HashMap::new()
            };

        tokio::spawn(async move {
            let result = executor
                .execute_flow_internal(
                    flow_def,
                    session_id,
                    inputs,
                    prompts,
                    scope,
                    partial_tx,
                    log_tx,
                    Some(resume_map),
                )
                .await;

            let _ = output_tx.send(result).await;
        });

        // Remove used token
        self.resumable_backend
            .remove_deferred_state(&resume_token)
            .await?;

        Ok(ExecutionChannels {
            partial_rx,
            log_rx,
            output_rx,
        })
    }

    /// Internal flow execution
    async fn execute_flow_internal(
        &self,
        flow_def: FlowDefinition,
        session_id: String,
        inputs: HashMap<String, prost_types::Value>,
        prompts: HashMap<String, String>,
        scope: Option<String>,
        partial_tx: mpsc::Sender<FlowPartial>,
        log_tx: mpsc::Sender<FlowLog>,
        resume_data: Option<Map>,
    ) -> FlowResult<FlowOutput> {
        let flow = flow_def.flow;

        info!("Executing flow: {} (session: {})", flow.name, session_id);

        let start_time = SystemTime::now();

        // Get shared engine (avoids 7-15ms overhead)
        let engine = self.engine_pool.get_engine();

        // Create context
        let inputs_map = self.protobuf_map_to_rhai(&inputs);

        // Determine default LLM based on scope (tenant-aware)
        let default_llm = self.resolve_llm_for_flow(&flow, scope.as_deref());

        let context = RhaiFlowContext {
            session_id: session_id.clone(),
            flow_name: flow.name.clone(),
            utcp_gateway_url: self.utcp_gateway_url.clone(),
            inputs: inputs_map.clone(),
            prompts,
            scope,
            default_llm,
            partial_tx,
            log_tx,
            resumable_backend: self.resumable_backend.clone(),
            resume_data,
        };

        // Create Rhai scope
        let mut scope = Scope::new();
        scope.push("context", context);

        // Combine helpers + script
        let full_script = if !flow.helpers.is_empty() {
            format!("{}\n\n{}", flow.helpers, flow.script)
        } else {
            flow.script.clone()
        };

        debug!("Executing Rhai script for flow: {}", flow.name);

        // Get or compile AST (avoids 10-50ms recompilation overhead)
        let ast = self
            .engine_pool
            .get_or_compile_ast(&flow.name, &full_script)?;

        // Execute script with cached AST
        let result: Dynamic = engine.eval_ast_with_scope(&mut scope, &ast)?;

        // Convert result to FlowOutput
        let output_data = if result.is::<Map>() {
            let result_map = result.cast::<Map>();
            self.rhai_map_to_protobuf(&result_map)
        } else {
            let mut map = std::collections::BTreeMap::new();
            map.insert("result".to_string(), self.rhai_dynamic_to_protobuf(result));
            map
        };

        let duration = SystemTime::now()
            .duration_since(start_time)
            .unwrap()
            .as_millis() as i64;

        info!("Flow completed: {} (duration: {}ms)", flow.name, duration);

        Ok(FlowOutput {
            data: output_data.into_iter().collect(), // Convert BTreeMap to HashMap
            actions_taken: vec![],
            duration_ms: duration,
            completed_at: Some(prost_types::Timestamp {
                seconds: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64,
                nanos: 0,
            }),
        })
    }

    /// Validate inputs against flow definition
    fn validate_inputs(
        &self,
        flow_def: &FlowDefinition,
        inputs: &HashMap<String, prost_types::Value>,
    ) -> FlowResult<()> {
        for param in &flow_def.flow.inputs {
            if param.required && !inputs.contains_key(&param.name) {
                return Err(FlowError::MissingParameter(param.name.clone()));
            }
        }
        Ok(())
    }

    /// Load prompts referenced by the flow
    fn load_flow_prompts(&self, flow_def: &FlowDefinition) -> FlowResult<HashMap<String, String>> {
        let mut prompts = HashMap::new();

        for (key, prompt_ref) in &flow_def.flow.prompts {
            match self.prompt_repo.get_prompt(prompt_ref) {
                Ok(prompt) => {
                    prompts.insert(key.clone(), prompt);
                }
                Err(e) => {
                    error!("Failed to load prompt '{}': {}", prompt_ref, e);
                    // Continue with empty prompt
                    prompts.insert(key.clone(), String::new());
                }
            }
        }

        Ok(prompts)
    }

    /// Convert protobuf map to Rhai map
    fn protobuf_map_to_rhai(&self, map: &HashMap<String, prost_types::Value>) -> Map {
        let mut result = Map::new();
        for (key, value) in map {
            result.insert(key.clone().into(), protobuf_to_rhai_dynamic(value));
        }
        result
    }

    /// Convert Rhai map to protobuf map
    fn rhai_map_to_protobuf(
        &self,
        map: &Map,
    ) -> std::collections::BTreeMap<String, prost_types::Value> {
        let mut result = std::collections::BTreeMap::new();
        for (key, value) in map {
            result.insert(
                key.to_string(),
                self.rhai_dynamic_to_protobuf(value.clone()),
            );
        }
        result
    }

    /// Convert Rhai Dynamic to protobuf Value
    fn rhai_dynamic_to_protobuf(&self, dynamic: Dynamic) -> prost_types::Value {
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
                values: arr
                    .into_iter()
                    .map(|v| self.rhai_dynamic_to_protobuf(v))
                    .collect(),
            };
            prost_types::Value {
                kind: Some(Kind::ListValue(list)),
            }
        } else if dynamic.is::<Map>() {
            let map = dynamic.cast::<Map>();
            prost_types::Value {
                kind: Some(Kind::StructValue(prost_types::Struct {
                    fields: self.rhai_map_to_protobuf(&map),
                })),
            }
        } else {
            prost_types::Value {
                kind: Some(Kind::NullValue(0)),
            }
        }
    }

    /// Resolve which LLM tool to use for this flow
    /// Priority: tenant-specific > default > fallback > global default
    fn resolve_llm_for_flow(
        &self,
        flow: &crate::registry::FlowMetadata,
        scope: Option<&str>,
    ) -> Option<String> {
        // 1. Check tenant-specific LLM
        if let Some(tenant) = scope {
            if let Some(tenant_llm) = flow.config.tenant_llms.get(tenant) {
                info!("Using tenant-specific LLM for '{}': {}", tenant, tenant_llm);
                return Some(tenant_llm.clone());
            }
        }

        // 2. Check flow default
        if let Some(default_llm) = &flow.config.default_llm {
            info!("Using flow default LLM: {}", default_llm);
            return Some(default_llm.clone());
        }

        // 3. Check flow fallback
        if let Some(fallback) = &flow.config.fallback_llm {
            info!("Using flow fallback LLM: {}", fallback);
            return Some(fallback.clone());
        }

        // 4. Global default (hardcoded)
        info!("Using global default LLM");
        Some("ollama.chat.llama3.1-8b.v1".to_string())
    }

    /// Helper to convert serde_json::Value to protobuf Value
    fn json_to_protobuf_value(&self, json: serde_json::Value) -> Option<prost_types::Value> {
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
                let values: Vec<_> = arr
                    .into_iter()
                    .filter_map(|v| self.json_to_protobuf_value(v))
                    .collect();
                Kind::ListValue(prost_types::ListValue { values })
            }
            serde_json::Value::Object(obj) => {
                let fields: std::collections::BTreeMap<_, _> = obj
                    .into_iter()
                    .filter_map(|(k, v)| self.json_to_protobuf_value(v).map(|pv| (k, pv)))
                    .collect();
                Kind::StructValue(prost_types::Struct { fields })
            }
        };

        Some(prost_types::Value { kind: Some(kind) })
    }
}

impl Clone for FlowExecutor {
    fn clone(&self) -> Self {
        Self {
            registry: self.registry.clone(),
            prompt_repo: self.prompt_repo.clone(),
            resumable_backend: self.resumable_backend.clone(),
            utcp_gateway_url: self.utcp_gateway_url.clone(),
            engine_pool: self.engine_pool.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resumable::InMemoryResumableBackend;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_simple_flow_execution() {
        let temp_dir = TempDir::new().unwrap();

        // Create test flow
        let flow_yaml = r#"
flow:
  name: test_echo.v1
  description: "Echo flow"

  inputs:
    - name: message
      type: string
      required: true

  outputs:
    - name: echo
      type: string

  script: |
    let msg = context.inputs.message;
    #{echo: msg}
"#;

        std::fs::write(temp_dir.path().join("test_echo.yaml"), flow_yaml).unwrap();

        let registry = Arc::new(FlowRegistry::new(temp_dir.path()).unwrap());
        let prompt_repo = Arc::new(PromptRepository::new(temp_dir.path()).unwrap());
        let resumable = Arc::new(InMemoryResumableBackend::new());

        let executor = FlowExecutor::new(
            registry,
            prompt_repo,
            resumable,
            "http://localhost:50051".to_string(),
        );

        let mut inputs = HashMap::new();
        inputs.insert(
            "message".to_string(),
            prost_types::Value {
                kind: Some(Kind::StringValue("Hello, World!".to_string())),
            },
        );

        let request = ExecutionRequest {
            flow_name: "test_echo.v1".to_string(),
            session_id: None,
            inputs,
            scope: None,
            trace_id: None,
            stream_partials: false,
        };

        let mut channels = executor.execute(request).unwrap();

        // Wait for output
        let output = channels.output_rx.recv().await.unwrap().unwrap();

        assert!(output.data.contains_key("echo"));

        if let Some(Kind::StringValue(echo)) = &output.data.get("echo").unwrap().kind {
            assert_eq!(echo, "Hello, World!");
        } else {
            panic!("Expected string value");
        }
    }
}
