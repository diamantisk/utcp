use crate::error::{FlowError, FlowResult};
use rhai::{Dynamic, Engine, EvalAltResult, Map};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use tracing::{debug, info, warn};
use utcp_core::utcp::v1::constraint::Rule as ConstraintRule;
use utcp_core::utcp::v1::parameter::Type as ParameterType;
use utcp_core::utcp::v1::Parameter;
use utcp_core::utcp::v1::ToolInfo;

/// LLM provider type
#[derive(Clone, Debug, PartialEq)]
pub enum LlmProvider {
    OpenAI,
    Anthropic,
    Ollama,
    Custom(String),
}

/// Function calling adapter for different LLM providers
pub struct FunctionCallingAdapter {
    provider: LlmProvider,
}

/// Parsed function call from LLM response
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FunctionCall {
    pub tool_name: String,
    pub parameters: Map,
    pub reasoning: Option<String>,
    pub confidence: Option<f64>,
}

impl FunctionCallingAdapter {
    pub fn new(provider: LlmProvider) -> Self {
        Self { provider }
    }

    /// Detect provider from LLM tool name
    pub fn from_tool_name(tool_name: &str) -> Self {
        let provider = if tool_name.contains("openai") || tool_name.contains("gpt") {
            LlmProvider::OpenAI
        } else if tool_name.contains("anthropic") || tool_name.contains("claude") {
            LlmProvider::Anthropic
        } else if tool_name.contains("ollama") {
            LlmProvider::Ollama
        } else {
            LlmProvider::Custom(tool_name.to_string())
        };

        Self::new(provider)
    }

    /// Convert UTCP tool definitions to LLM function schemas
    pub fn tools_to_functions(&self, tools: &[ToolInfo]) -> FlowResult<rhai::Array> {
        let mut functions = rhai::Array::new();

        for tool in tools {
            let function_def = self.tool_to_function(tool)?;
            functions.push(Dynamic::from(function_def));
        }

        Ok(functions)
    }

    /// Convert single tool to function definition
    pub fn tool_to_function(&self, tool: &ToolInfo) -> FlowResult<Map> {
        let interface = tool.interface.as_ref().ok_or_else(|| {
            FlowError::ValidationFailed(format!("Tool '{}' has no interface", tool.name))
        })?;

        match self.provider {
            LlmProvider::OpenAI => self.tool_to_openai_function(tool, interface),
            LlmProvider::Anthropic => self.tool_to_anthropic_function(tool, interface),
            LlmProvider::Ollama => self.tool_to_ollama_function(tool, interface),
            LlmProvider::Custom(_) => {
                // Default to OpenAI format (most common)
                self.tool_to_openai_function(tool, interface)
            }
        }
    }

    /// OpenAI function calling format
    fn tool_to_openai_function(
        &self,
        tool: &ToolInfo,
        interface: &utcp_core::utcp::v1::ToolInterface,
    ) -> FlowResult<Map> {
        let mut function = Map::new();

        function.insert("name".into(), Dynamic::from(tool.name.clone()));
        function.insert(
            "description".into(),
            Dynamic::from(interface.description.clone()),
        );

        // Parameters schema
        let mut parameters = Map::new();
        parameters.insert("type".into(), Dynamic::from("object"));

        let mut properties = Map::new();
        let mut required = rhai::Array::new();

        for param in &interface.input_params {
            let param_schema = self.parameter_to_schema(param);
            properties.insert(param.name.clone().into(), Dynamic::from(param_schema));

            if param.required {
                required.push(Dynamic::from(param.name.clone()));
            }
        }

        parameters.insert("properties".into(), Dynamic::from(properties));
        parameters.insert("required".into(), Dynamic::from(required));

        function.insert("parameters".into(), Dynamic::from(parameters));

        Ok(function)
    }

    /// Anthropic tool use format
    fn tool_to_anthropic_function(
        &self,
        tool: &ToolInfo,
        interface: &utcp_core::utcp::v1::ToolInterface,
    ) -> FlowResult<Map> {
        let mut function = Map::new();

        function.insert("name".into(), Dynamic::from(tool.name.clone()));
        function.insert(
            "description".into(),
            Dynamic::from(interface.description.clone()),
        );

        // Input schema (similar to OpenAI but slightly different structure)
        let mut input_schema = Map::new();
        input_schema.insert("type".into(), Dynamic::from("object"));

        let mut properties = Map::new();
        let mut required = rhai::Array::new();

        for param in &interface.input_params {
            let param_schema = self.parameter_to_schema(param);
            properties.insert(param.name.clone().into(), Dynamic::from(param_schema));

            if param.required {
                required.push(Dynamic::from(param.name.clone()));
            }
        }

        input_schema.insert("properties".into(), Dynamic::from(properties));
        input_schema.insert("required".into(), Dynamic::from(required));

        function.insert("input_schema".into(), Dynamic::from(input_schema));

        Ok(function)
    }

    /// Ollama function calling format (follows OpenAI)
    fn tool_to_ollama_function(
        &self,
        tool: &ToolInfo,
        interface: &utcp_core::utcp::v1::ToolInterface,
    ) -> FlowResult<Map> {
        // Ollama uses OpenAI-compatible format
        self.tool_to_openai_function(tool, interface)
    }

    /// Convert parameter to JSON schema
    fn parameter_to_schema(&self, param: &Parameter) -> Map {
        let mut schema = Map::new();

        // Type mapping from proto enum to JSON schema type
        let json_type = match ParameterType::try_from(param.r#type) {
            Ok(ParameterType::String) => "string",
            Ok(ParameterType::Integer) => "integer",
            Ok(ParameterType::Float) => "number",
            Ok(ParameterType::Boolean) => "boolean",
            Ok(ParameterType::Array) => "array",
            Ok(ParameterType::Map) | Ok(ParameterType::Object) => "object",
            Ok(ParameterType::Bytes) => "string",
            _ => "string", // Default to string
        };

        schema.insert("type".into(), Dynamic::from(json_type));

        if !param.description.is_empty() {
            schema.insert(
                "description".into(),
                Dynamic::from(param.description.clone()),
            );
        }

        // Extract enum values from constraints
        for constraint in &param.constraints {
            if let Some(ConstraintRule::Enum(enum_constraint)) = &constraint.rule {
                if !enum_constraint.values.is_empty() {
                    let enum_arr: rhai::Array = enum_constraint
                        .values
                        .iter()
                        .map(|v| Dynamic::from(v.clone()))
                        .collect();
                    schema.insert("enum".into(), Dynamic::from(enum_arr));
                }
            }
        }

        // Extract validation regex from constraints
        for constraint in &param.constraints {
            if let Some(ConstraintRule::Regex(regex_constraint)) = &constraint.rule {
                if !regex_constraint.pattern.is_empty() && json_type == "string" {
                    schema.insert(
                        "pattern".into(),
                        Dynamic::from(regex_constraint.pattern.clone()),
                    );
                }
            }
        }

        schema
    }

    /// Parse LLM function call response
    pub fn parse_function_call(&self, llm_response: &Map) -> FlowResult<FunctionCall> {
        debug!("Parsing function call from {:?} provider", self.provider);

        match self.provider {
            LlmProvider::OpenAI => self.parse_openai_function_call(llm_response),
            LlmProvider::Anthropic => self.parse_anthropic_tool_use(llm_response),
            LlmProvider::Ollama => self.parse_ollama_function_call(llm_response),
            LlmProvider::Custom(_) => {
                // Try OpenAI format first, fallback to JSON extraction
                self.parse_openai_function_call(llm_response)
                    .or_else(|_| self.parse_generic_function_call(llm_response))
            }
        }
    }

    /// Parse OpenAI function call format
    fn parse_openai_function_call(&self, response: &Map) -> FlowResult<FunctionCall> {
        // OpenAI format: {choices: [{message: {function_call: {name, arguments}}}]}
        let choices = response
            .get("choices")
            .and_then(|c| {
                if c.is::<rhai::Array>() {
                    Some(c.clone().cast::<rhai::Array>())
                } else {
                    None
                }
            })
            .ok_or_else(|| FlowError::ExecutionFailed("No choices in response".to_string()))?;

        if choices.is_empty() {
            return Err(FlowError::ExecutionFailed(
                "Empty choices array".to_string(),
            ));
        }

        let first_choice = choices[0].clone();
        if !first_choice.is::<Map>() {
            return Err(FlowError::ExecutionFailed(
                "Invalid choice format".to_string(),
            ));
        }

        let choice_map = first_choice.cast::<Map>();
        let message = choice_map
            .get("message")
            .and_then(|m| {
                if m.is::<Map>() {
                    Some(m.clone().cast::<Map>())
                } else {
                    None
                }
            })
            .ok_or_else(|| FlowError::ExecutionFailed("No message in choice".to_string()))?;

        let function_call = message
            .get("function_call")
            .and_then(|fc| {
                if fc.is::<Map>() {
                    Some(fc.clone().cast::<Map>())
                } else {
                    None
                }
            })
            .ok_or_else(|| FlowError::ExecutionFailed("No function_call in message".to_string()))?;

        let tool_name = function_call
            .get("name")
            .map(|n| n.to_string())
            .ok_or_else(|| FlowError::ExecutionFailed("No name in function_call".to_string()))?;

        // Parse arguments (JSON string)
        let arguments_str = function_call
            .get("arguments")
            .map(|a| a.to_string())
            .ok_or_else(|| {
                FlowError::ExecutionFailed("No arguments in function_call".to_string())
            })?;

        let parameters = self.parse_json_arguments(&arguments_str)?;

        Ok(FunctionCall {
            tool_name,
            parameters,
            reasoning: None,
            confidence: None,
        })
    }

    /// Parse Anthropic tool use format
    fn parse_anthropic_tool_use(&self, response: &Map) -> FlowResult<FunctionCall> {
        // Anthropic format: {content: [{type: "tool_use", name, input}]}
        let content = response
            .get("content")
            .and_then(|c| {
                if c.is::<rhai::Array>() {
                    Some(c.clone().cast::<rhai::Array>())
                } else {
                    None
                }
            })
            .ok_or_else(|| FlowError::ExecutionFailed("No content in response".to_string()))?;

        for item in content {
            if !item.is::<Map>() {
                continue;
            }

            let item_map = item.cast::<Map>();
            let item_type = item_map.get("type").map(|t| t.to_string());

            if item_type.as_deref() == Some("tool_use") {
                let tool_name = item_map
                    .get("name")
                    .map(|n| n.to_string())
                    .ok_or_else(|| FlowError::ExecutionFailed("No name in tool_use".to_string()))?;

                let input = item_map
                    .get("input")
                    .and_then(|i| {
                        if i.is::<Map>() {
                            Some(i.clone().cast::<Map>())
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| {
                        FlowError::ExecutionFailed("No input in tool_use".to_string())
                    })?;

                return Ok(FunctionCall {
                    tool_name,
                    parameters: input,
                    reasoning: None,
                    confidence: None,
                });
            }
        }

        Err(FlowError::ExecutionFailed(
            "No tool_use found in content".to_string(),
        ))
    }

    /// Parse Ollama function call (OpenAI-compatible)
    fn parse_ollama_function_call(&self, response: &Map) -> FlowResult<FunctionCall> {
        // Try OpenAI format first
        self.parse_openai_function_call(response)
            .or_else(|_| self.parse_generic_function_call(response))
    }

    /// Generic function call parser (tries to extract tool name and parameters)
    fn parse_generic_function_call(&self, response: &Map) -> FlowResult<FunctionCall> {
        // Try to find tool name in common locations
        let tool_name = response
            .get("tool")
            .or_else(|| response.get("tool_name"))
            .or_else(|| response.get("function"))
            .map(|t| t.to_string())
            .ok_or_else(|| FlowError::ExecutionFailed("No tool name found".to_string()))?;

        // Try to find parameters
        let parameters = response
            .get("parameters")
            .or_else(|| response.get("params"))
            .or_else(|| response.get("arguments"))
            .and_then(|p| {
                if p.is::<Map>() {
                    Some(p.clone().cast::<Map>())
                } else if p.is::<String>() {
                    // Try parsing as JSON
                    self.parse_json_arguments(&p.to_string()).ok()
                } else {
                    None
                }
            })
            .unwrap_or_else(Map::new);

        Ok(FunctionCall {
            tool_name,
            parameters,
            reasoning: None,
            confidence: None,
        })
    }

    /// Parse JSON string to Rhai Map
    fn parse_json_arguments(&self, json_str: &str) -> FlowResult<Map> {
        let json_value: JsonValue = serde_json::from_str(json_str).map_err(|e| {
            FlowError::ExecutionFailed(format!("Failed to parse arguments JSON: {}", e))
        })?;

        self.json_to_rhai_map(&json_value)
    }

    /// Convert serde_json::Value to Rhai Map
    fn json_to_rhai_map(&self, json: &JsonValue) -> FlowResult<Map> {
        match json {
            JsonValue::Object(obj) => {
                let mut map = Map::new();
                for (key, value) in obj {
                    map.insert(key.clone().into(), self.json_to_rhai_dynamic(value)?);
                }
                Ok(map)
            }
            _ => Err(FlowError::ExecutionFailed(
                "Expected JSON object for arguments".to_string(),
            )),
        }
    }

    /// Convert serde_json::Value to Rhai Dynamic
    fn json_to_rhai_dynamic(&self, json: &JsonValue) -> FlowResult<Dynamic> {
        match json {
            JsonValue::Null => Ok(Dynamic::UNIT),
            JsonValue::Bool(b) => Ok(Dynamic::from(*b)),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Dynamic::from(i))
                } else if let Some(f) = n.as_f64() {
                    Ok(Dynamic::from(f))
                } else {
                    Ok(Dynamic::UNIT)
                }
            }
            JsonValue::String(s) => Ok(Dynamic::from(s.clone())),
            JsonValue::Array(arr) => {
                let rhai_arr: Result<rhai::Array, _> =
                    arr.iter().map(|v| self.json_to_rhai_dynamic(v)).collect();
                Ok(Dynamic::from(rhai_arr?))
            }
            JsonValue::Object(obj) => {
                let mut map = Map::new();
                for (key, value) in obj {
                    map.insert(key.clone().into(), self.json_to_rhai_dynamic(value)?);
                }
                Ok(Dynamic::from(map))
            }
        }
    }
}

/// Register function calling helpers with Rhai engine
pub fn register_function_calling(engine: &mut Engine) {
    // Create function calling adapter
    engine.register_fn("function_calling_adapter", |provider: &str| {
        let llm_provider = match provider.to_lowercase().as_str() {
            "openai" => LlmProvider::OpenAI,
            "anthropic" => LlmProvider::Anthropic,
            "ollama" => LlmProvider::Ollama,
            other => LlmProvider::Custom(other.to_string()),
        };
        // Note: Can't return FunctionCallingAdapter directly due to Rhai limitations
        // Instead, expose helper functions
        provider.to_string()
    });

    // Note: Actual function calling conversion is exposed via RhaiFlowContext
    // because it needs access to tool info
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_tool() -> ToolInfo {
        use utcp_core::utcp::v1::ToolInterface;

        ToolInfo {
            name: "test.search.v1".to_string(),
            version: "v1".to_string(),
            provider: "test".to_string(),
            interface: Some(ToolInterface {
                description: "Test search tool".to_string(),
                input_params: vec![
                    Parameter {
                        name: "query".to_string(),
                        param_type: "string".to_string(),
                        description: "Search query".to_string(),
                        required: true,
                        default_value: String::new(),
                        validation_regex: String::new(),
                        enum_values: Vec::new(),
                    },
                    Parameter {
                        name: "limit".to_string(),
                        param_type: "number".to_string(),
                        description: "Result limit".to_string(),
                        required: false,
                        default_value: "10".to_string(),
                        validation_regex: String::new(),
                        enum_values: Vec::new(),
                    },
                ],
                output_params: Vec::new(),
                examples: Vec::new(),
            }),
            tags: Vec::new(),
            safety_tags: Vec::new(),
            metadata: Default::default(),
            capabilities: None,
            cost_model: None,
            access: None,
            metadata_v2: None,
        }
    }

    #[test]
    fn test_tool_to_openai_function() {
        let adapter = FunctionCallingAdapter::new(LlmProvider::OpenAI);
        let tool = create_test_tool();

        let function = adapter.tool_to_function(&tool).unwrap();

        assert_eq!(function.get("name").unwrap().to_string(), "test.search.v1");

        let params = function.get("parameters").unwrap().clone().cast::<Map>();
        assert_eq!(params.get("type").unwrap().to_string(), "object");

        let properties = params.get("properties").unwrap().clone().cast::<Map>();
        assert!(properties.contains_key("query"));
        assert!(properties.contains_key("limit"));
    }

    #[test]
    fn test_detect_provider() {
        let openai_adapter = FunctionCallingAdapter::from_tool_name("openai.gpt4.v1");
        assert_eq!(openai_adapter.provider, LlmProvider::OpenAI);

        let anthropic_adapter = FunctionCallingAdapter::from_tool_name("anthropic.claude3.v1");
        assert_eq!(anthropic_adapter.provider, LlmProvider::Anthropic);

        let ollama_adapter = FunctionCallingAdapter::from_tool_name("ollama.llama3.v1");
        assert_eq!(ollama_adapter.provider, LlmProvider::Ollama);
    }

    #[test]
    fn test_parse_json_arguments() {
        let adapter = FunctionCallingAdapter::new(LlmProvider::OpenAI);
        let json_str = r#"{"query": "test", "limit": 10}"#;

        let params = adapter.parse_json_arguments(json_str).unwrap();

        assert_eq!(params.get("query").unwrap().to_string(), "test");
        assert_eq!(params.get("limit").unwrap().as_int().unwrap(), 10);
    }
}
