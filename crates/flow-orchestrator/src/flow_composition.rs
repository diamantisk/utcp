use crate::error::{FlowError, FlowResult};
use crate::executor::{ExecutionRequest, FlowExecutor};
use prost_types::value::Kind;
use rhai::{Dynamic, Engine, EvalAltResult, Map};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

/// Flow composition helper for calling flows from other flows
pub struct FlowComposer {
    executor: Arc<FlowExecutor>,
}

impl FlowComposer {
    pub fn new(executor: Arc<FlowExecutor>) -> Self {
        Self { executor }
    }

    /// Call another flow from within a flow
    pub fn call_flow(
        &self,
        flow_name: &str,
        inputs: Map,
        session_id: Option<String>,
        scope: Option<String>,
    ) -> FlowResult<Map> {
        info!("Flow composition: calling '{}' from parent flow", flow_name);

        // Convert Rhai Map to protobuf inputs
        let protobuf_inputs = self.rhai_map_to_protobuf_inputs(inputs);

        let request = ExecutionRequest {
            flow_name: flow_name.to_string(),
            session_id,
            inputs: protobuf_inputs,
            scope,
            trace_id: Some(self.generate_child_trace_id()),
            stream_partials: false, // Don't stream partials for sub-flows
        };

        // Execute sub-flow
        let mut channels = self.executor.execute(request)?;

        // Block and wait for result
        let output = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                channels
                    .output_rx
                    .recv()
                    .await
                    .ok_or(FlowError::ExecutionFailed(
                        "Sub-flow did not return output".to_string(),
                    ))?
            })
        })?;

        // Convert FlowOutput back to Rhai Map
        let result_map = self.protobuf_outputs_to_rhai(&output.data);

        info!(
            "Flow composition: '{}' completed in {}ms",
            flow_name, output.duration_ms
        );

        Ok(result_map)
    }

    /// Generate a child trace ID based on parent
    fn generate_child_trace_id(&self) -> String {
        use uuid::Uuid;
        format!("sub-{}", Uuid::new_v4())
    }

    /// Convert Rhai Map to protobuf inputs (HashMap<String, Value>)
    fn rhai_map_to_protobuf_inputs(&self, map: Map) -> HashMap<String, prost_types::Value> {
        let mut result = HashMap::new();

        for (key, value) in map {
            result.insert(key.to_string(), self.rhai_dynamic_to_protobuf(value));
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
            let mut fields = std::collections::BTreeMap::new();
            for (k, v) in map {
                fields.insert(k.to_string(), self.rhai_dynamic_to_protobuf(v));
            }
            prost_types::Value {
                kind: Some(Kind::StructValue(prost_types::Struct { fields })),
            }
        } else {
            prost_types::Value {
                kind: Some(Kind::NullValue(0)),
            }
        }
    }

    /// Convert protobuf outputs (HashMap<String, Value>) to Rhai Map
    fn protobuf_outputs_to_rhai(&self, outputs: &HashMap<String, prost_types::Value>) -> Map {
        let mut result = Map::new();

        for (key, value) in outputs {
            result.insert(key.clone().into(), self.protobuf_to_rhai_dynamic(value));
        }

        result
    }

    /// Convert protobuf Value to Rhai Dynamic
    fn protobuf_to_rhai_dynamic(&self, value: &prost_types::Value) -> Dynamic {
        match &value.kind {
            Some(Kind::NullValue(_)) => Dynamic::UNIT,
            Some(Kind::NumberValue(n)) => Dynamic::from(*n),
            Some(Kind::StringValue(s)) => Dynamic::from(s.clone()),
            Some(Kind::BoolValue(b)) => Dynamic::from(*b),
            Some(Kind::StructValue(s)) => {
                let mut map = Map::new();
                for (k, v) in &s.fields {
                    map.insert(k.clone().into(), self.protobuf_to_rhai_dynamic(v));
                }
                Dynamic::from(map)
            }
            Some(Kind::ListValue(l)) => {
                let arr: rhai::Array = l
                    .values
                    .iter()
                    .map(|v| self.protobuf_to_rhai_dynamic(v))
                    .collect();
                Dynamic::from(arr)
            }
            None => Dynamic::UNIT,
        }
    }
}

/// Register flow composition functions with Rhai engine
pub fn register_flow_composition(engine: &mut Engine) {
    // Note: Actual flow composition is exposed via RhaiFlowContext
    // because it needs access to the FlowExecutor

    // Helper functions for flow composition can be added here
    engine.register_fn("generate_sub_flow_id", || {
        use uuid::Uuid;
        format!("sub-{}", Uuid::new_v4())
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rhai_to_protobuf_conversion() {
        let executor = Arc::new(FlowExecutor::new(
            Arc::new(crate::registry::FlowRegistry::new(std::path::Path::new(".")).unwrap()),
            Arc::new(crate::prompt_repo::PromptRepository::new(std::path::Path::new(".")).unwrap()),
            Arc::new(crate::resumable::InMemoryResumableBackend::new()),
            "http://localhost:50051".to_string(),
        ));

        let composer = FlowComposer::new(executor);

        let mut map = Map::new();
        map.insert("name".into(), Dynamic::from("test"));
        map.insert("count".into(), Dynamic::from(42_i64));
        map.insert("active".into(), Dynamic::from(true));

        let protobuf_map = composer.rhai_map_to_protobuf_inputs(map);

        assert_eq!(protobuf_map.len(), 3);
        assert!(matches!(
            protobuf_map.get("name").unwrap().kind,
            Some(Kind::StringValue(_))
        ));
        assert!(matches!(
            protobuf_map.get("count").unwrap().kind,
            Some(Kind::NumberValue(_))
        ));
        assert!(matches!(
            protobuf_map.get("active").unwrap().kind,
            Some(Kind::BoolValue(_))
        ));
    }

    #[test]
    fn test_generate_child_trace_id() {
        let executor = Arc::new(FlowExecutor::new(
            Arc::new(crate::registry::FlowRegistry::new(std::path::Path::new(".")).unwrap()),
            Arc::new(crate::prompt_repo::PromptRepository::new(std::path::Path::new(".")).unwrap()),
            Arc::new(crate::resumable::InMemoryResumableBackend::new()),
            "http://localhost:50051".to_string(),
        ));

        let composer = FlowComposer::new(executor);
        let trace_id = composer.generate_child_trace_id();

        assert!(trace_id.starts_with("sub-"));
        assert!(trace_id.len() > 10);
    }
}
