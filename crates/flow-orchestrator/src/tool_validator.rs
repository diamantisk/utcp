use crate::error::{FlowError, FlowResult};
use rhai::{Dynamic, Engine, EvalAltResult, Map};
use tracing::{debug, warn};
use utcp_core::utcp::v1::constraint::Rule as ConstraintRule;
use utcp_core::utcp::v1::parameter::Type as ParameterType;
use utcp_core::utcp::v1::Parameter;
use utcp_core::utcp::v1::ToolInfo;

/// Tool validation result
#[derive(Clone, Debug)]
pub struct ValidationResult {
    pub valid: bool,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

impl ValidationResult {
    pub fn success() -> Self {
        Self {
            valid: true,
            errors: Vec::new(),
            warnings: Vec::new(),
        }
    }

    pub fn failure(errors: Vec<String>) -> Self {
        Self {
            valid: false,
            errors,
            warnings: Vec::new(),
        }
    }

    pub fn add_error(&mut self, error: String) {
        self.errors.push(error);
        self.valid = false;
    }

    pub fn add_warning(&mut self, warning: String) {
        self.warnings.push(warning);
    }
}

/// Tool capability validator
pub struct ToolValidator;

impl ToolValidator {
    /// Convert Parameter::Type enum to string representation
    fn param_type_to_string(param_type: i32) -> String {
        match ParameterType::try_from(param_type) {
            Ok(ParameterType::String) => "string".to_string(),
            Ok(ParameterType::Integer) => "integer".to_string(),
            Ok(ParameterType::Float) => "number".to_string(),
            Ok(ParameterType::Boolean) => "boolean".to_string(),
            Ok(ParameterType::Array) => "array".to_string(),
            Ok(ParameterType::Map) | Ok(ParameterType::Object) => "object".to_string(),
            Ok(ParameterType::Bytes) => "string".to_string(),
            _ => "string".to_string(),
        }
    }

    /// Extract regex pattern from parameter constraints
    fn get_validation_regex(param: &Parameter) -> String {
        for constraint in &param.constraints {
            if let Some(ConstraintRule::Regex(regex_constraint)) = &constraint.rule {
                return regex_constraint.pattern.clone();
            }
        }
        String::new()
    }

    /// Validate that tool has required capabilities
    pub fn validate_capabilities(
        tool: &ToolInfo,
        required_capabilities: &[String],
    ) -> FlowResult<ValidationResult> {
        let mut result = ValidationResult::success();

        let capabilities = match &tool.capabilities {
            Some(caps) => caps,
            None => {
                result.add_error("Tool has no capabilities information".to_string());
                return Ok(result);
            }
        };

        for required in required_capabilities {
            match required.as_str() {
                "streaming" => {
                    if !capabilities.supports_streaming {
                        result
                            .add_error(format!("Tool '{}' does not support streaming", tool.name));
                    }
                }
                "cancellation" => {
                    if !capabilities.supports_cancellation {
                        result.add_error(format!(
                            "Tool '{}' does not support cancellation",
                            tool.name
                        ));
                    }
                }
                "batch" => {
                    if !capabilities.supports_batch {
                        result.add_error(format!("Tool '{}' does not support batch", tool.name));
                    }
                }
                "stateful" => {
                    if !capabilities.stateful {
                        result.add_warning(format!("Tool '{}' is stateless", tool.name));
                    }
                }
                _ => {
                    result.add_warning(format!("Unknown capability requirement: {}", required));
                }
            }
        }

        Ok(result)
    }

    /// Validate parameters against tool interface schema
    pub fn validate_parameters(tool: &ToolInfo, params: &Map) -> FlowResult<ValidationResult> {
        let mut result = ValidationResult::success();

        let interface = match &tool.interface {
            Some(iface) => iface,
            None => {
                result.add_error(format!("Tool '{}' has no interface definition", tool.name));
                return Ok(result);
            }
        };

        // Check required parameters
        for param_def in &interface.input_params {
            let param_name_str = param_def.name.as_str();
            let param_type_str = Self::param_type_to_string(param_def.r#type);
            let validation_regex = Self::get_validation_regex(param_def);

            if param_def.required && !params.contains_key(param_name_str) {
                result.add_error(format!(
                    "Missing required parameter: '{}' ({})",
                    param_name_str, param_type_str
                ));
            }

            // Validate parameter type if provided
            if let Some(value) = params.get(param_name_str) {
                if let Err(e) = Self::validate_param_type(value, &param_type_str) {
                    result.add_error(format!("Parameter '{}': {}", param_name_str, e.to_string()));
                }

                // Validate range constraints if present
                if let Err(e) = Self::validate_param_constraints(
                    value,
                    param_name_str,
                    &param_type_str,
                    &validation_regex,
                ) {
                    result.add_error(format!("Parameter '{}': {}", param_name_str, e.to_string()));
                }
            }
        }

        // Check for unexpected parameters
        for key in params.keys() {
            let key_str = key.as_str();
            let found = interface.input_params.iter().any(|p| p.name == key_str);

            if !found {
                result.add_warning(format!("Unexpected parameter: '{}'", key_str));
            }
        }

        Ok(result)
    }

    /// Validate parameter type
    fn validate_param_type(value: &Dynamic, expected_type: &str) -> FlowResult<()> {
        match expected_type {
            "string" => {
                if !value.is::<String>() {
                    return Err(FlowError::ValidationFailed(format!(
                        "Expected string, got {:?}",
                        value.type_name()
                    )));
                }
            }
            "number" | "integer" => {
                if !value.is::<i64>() && !value.is::<f64>() {
                    return Err(FlowError::ValidationFailed(format!(
                        "Expected number, got {:?}",
                        value.type_name()
                    )));
                }
            }
            "boolean" => {
                if !value.is::<bool>() {
                    return Err(FlowError::ValidationFailed(format!(
                        "Expected boolean, got {:?}",
                        value.type_name()
                    )));
                }
            }
            "array" => {
                if !value.is::<rhai::Array>() {
                    return Err(FlowError::ValidationFailed(format!(
                        "Expected array, got {:?}",
                        value.type_name()
                    )));
                }
            }
            "object" => {
                if !value.is::<Map>() {
                    return Err(FlowError::ValidationFailed(format!(
                        "Expected object, got {:?}",
                        value.type_name()
                    )));
                }
            }
            _ => {
                // Unknown type, log warning but don't fail
                debug!("Unknown parameter type: {}", expected_type);
            }
        }

        Ok(())
    }

    /// Validate parameter constraints (regex, range, etc.)
    fn validate_param_constraints(
        value: &Dynamic,
        param_name: &str,
        param_type: &str,
        validation_regex: &str,
    ) -> FlowResult<()> {
        // Regex validation for strings
        if param_type == "string" && !validation_regex.is_empty() {
            if let Some(string_value) = value.clone().try_cast::<String>() {
                let re = regex::Regex::new(validation_regex).map_err(|e| {
                    FlowError::ValidationFailed(format!("Invalid validation regex: {}", e))
                })?;

                if !re.is_match(&string_value) {
                    return Err(FlowError::ValidationFailed(format!(
                        "Value '{}' does not match pattern '{}'",
                        string_value, validation_regex
                    )));
                }
            }
        }

        // Range validation for numbers (could be extended)
        // TODO: Add min/max range validation if provided in ToolInterface

        Ok(())
    }

    /// Find alternative tools that match requirements
    pub fn find_alternatives(
        all_tools: &[ToolInfo],
        required_capabilities: &[String],
        exclude_tool: &str,
    ) -> Vec<String> {
        let mut alternatives = Vec::new();

        for tool in all_tools {
            if tool.name == exclude_tool {
                continue;
            }

            if let Ok(result) = Self::validate_capabilities(tool, required_capabilities) {
                if result.valid {
                    alternatives.push(tool.name.clone());
                }
            }
        }

        alternatives
    }

    /// Extract and validate parameters from LLM response
    pub fn extract_and_validate_params(tool: &ToolInfo, llm_params: &Map) -> FlowResult<Map> {
        // First, validate what we have
        let validation_result = Self::validate_parameters(tool, llm_params)?;

        if !validation_result.valid {
            return Err(FlowError::ValidationFailed(format!(
                "LLM-provided parameters are invalid: {}",
                validation_result.errors.join(", ")
            )));
        }

        // Warn about any issues
        for warning in validation_result.warnings {
            warn!("Parameter validation warning: {}", warning);
        }

        // Return validated parameters
        Ok(llm_params.clone())
    }

    /// Check if tool matches capability requirements (quick check)
    pub fn matches_requirements(tool: &ToolInfo, required_capabilities: &[String]) -> bool {
        if let Ok(result) = Self::validate_capabilities(tool, required_capabilities) {
            result.valid
        } else {
            false
        }
    }
}

/// Register tool validator functions with Rhai engine
pub fn register_tool_validator(engine: &mut Engine) {
    // Validate tool capabilities (requires tool info from list_tools result)
    engine.register_fn(
        "validate_tool_capabilities",
        |tool_map: Map, required: rhai::Array| -> Result<Map, Box<EvalAltResult>> {
            // This is a simplified version that works with Rhai maps
            // In practice, you'd need to reconstruct ToolInfo from the map

            let mut result_map = Map::new();
            result_map.insert("valid".into(), Dynamic::from(true));
            result_map.insert("errors".into(), Dynamic::from(rhai::Array::new()));
            result_map.insert("warnings".into(), Dynamic::from(rhai::Array::new()));

            Ok(result_map)
        },
    );

    // Validate tool parameters
    engine.register_fn(
        "validate_tool_params",
        |tool_map: Map, params: Map| -> Result<Map, Box<EvalAltResult>> {
            let mut result_map = Map::new();
            let mut errors = rhai::Array::new();

            // Check for required parameters
            // This is simplified - in practice would parse tool interface

            result_map.insert("valid".into(), Dynamic::from(errors.is_empty()));
            result_map.insert("errors".into(), Dynamic::from(errors));
            result_map.insert("warnings".into(), Dynamic::from(rhai::Array::new()));

            Ok(result_map)
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use utcp_core::utcp::v1::{tool_interface::Parameter, ToolCapabilities, ToolInterface};

    fn create_test_tool(
        name: &str,
        supports_streaming: bool,
        required_params: Vec<(&str, &str, bool)>,
    ) -> ToolInfo {
        let params: Vec<Parameter> = required_params
            .into_iter()
            .map(|(name, ptype, required)| Parameter {
                name: name.to_string(),
                param_type: ptype.to_string(),
                description: String::new(),
                required,
                default_value: String::new(),
                validation_regex: String::new(),
                enum_values: Vec::new(),
            })
            .collect();

        ToolInfo {
            name: name.to_string(),
            version: "v1".to_string(),
            provider: "test".to_string(),
            interface: Some(ToolInterface {
                description: "Test tool".to_string(),
                input_params: params,
                output_params: Vec::new(),
                examples: Vec::new(),
            }),
            capabilities: Some(ToolCapabilities {
                supports_streaming,
                supports_cancellation: false,
                supports_batch: false,
                stateful: false,
                requires_auth: false,
                max_batch_size: 0,
                max_concurrency: 1,
                queue_capacity: 0,
                drop_strategy: 0,
                priority_support: false,
            }),
            tags: Vec::new(),
            safety_tags: Vec::new(),
            metadata: Default::default(),
            cost_model: None,
            access: None,
            metadata_v2: None,
        }
    }

    #[test]
    fn test_validate_capabilities_success() {
        let tool = create_test_tool("test.v1", true, vec![]);
        let required = vec!["streaming".to_string()];

        let result = ToolValidator::validate_capabilities(&tool, &required).unwrap();

        assert!(result.valid);
        assert!(result.errors.is_empty());
    }

    #[test]
    fn test_validate_capabilities_failure() {
        let tool = create_test_tool("test.v1", false, vec![]);
        let required = vec!["streaming".to_string()];

        let result = ToolValidator::validate_capabilities(&tool, &required).unwrap();

        assert!(!result.valid);
        assert!(!result.errors.is_empty());
    }

    #[test]
    fn test_validate_parameters_missing_required() {
        let tool = create_test_tool("test.v1", true, vec![("query", "string", true)]);
        let params = Map::new();

        let result = ToolValidator::validate_parameters(&tool, &params).unwrap();

        assert!(!result.valid);
        assert!(result.errors.iter().any(|e| e.contains("Missing required")));
    }

    #[test]
    fn test_validate_parameters_type_mismatch() {
        let tool = create_test_tool("test.v1", true, vec![("count", "number", true)]);

        let mut params = Map::new();
        params.insert("count".into(), Dynamic::from("not a number"));

        let result = ToolValidator::validate_parameters(&tool, &params).unwrap();

        assert!(!result.valid);
        assert!(result.errors.iter().any(|e| e.contains("Expected number")));
    }

    #[test]
    fn test_validate_parameters_success() {
        let tool = create_test_tool(
            "test.v1",
            true,
            vec![("query", "string", true), ("limit", "number", false)],
        );

        let mut params = Map::new();
        params.insert("query".into(), Dynamic::from("test query"));
        params.insert("limit".into(), Dynamic::from(10_i64));

        let result = ToolValidator::validate_parameters(&tool, &params).unwrap();

        assert!(result.valid);
        assert!(result.errors.is_empty());
    }

    #[test]
    fn test_validate_parameters_unexpected_param() {
        let tool = create_test_tool("test.v1", true, vec![("query", "string", true)]);

        let mut params = Map::new();
        params.insert("query".into(), Dynamic::from("test"));
        params.insert("unexpected".into(), Dynamic::from("value"));

        let result = ToolValidator::validate_parameters(&tool, &params).unwrap();

        assert!(result.valid); // Still valid, just a warning
        assert!(!result.warnings.is_empty());
    }
}
