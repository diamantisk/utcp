use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// Tool interface definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolInterface {
    /// Human-readable description of the tool
    pub description: String,

    /// Input parameters the tool accepts
    pub input_params: Vec<Param>,

    /// Output parameters the tool returns
    pub output_params: Vec<Param>,

    /// Example invocations (for documentation)
    #[serde(default)]
    pub examples: Vec<ToolExample>,

    /// Tags for categorization and discovery
    #[serde(default)]
    pub tags: Vec<String>,

    /// Additional metadata
    #[serde(default)]
    pub metadata: Option<ToolMetadata>,
}

impl Default for ToolInterface {
    fn default() -> Self {
        Self {
            description: String::new(),
            input_params: Vec::new(),
            output_params: Vec::new(),
            examples: Vec::new(),
            tags: Vec::new(),
            metadata: None,
        }
    }
}

/// Parameter definition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Param {
    /// Parameter name
    pub name: String,

    /// Parameter type
    #[serde(rename = "type")]
    pub param_type: ParamType,

    /// Description of the parameter
    #[serde(default)]
    pub description: String,

    /// Whether the parameter is required
    #[serde(default)]
    pub required: bool,

    /// Default value (if not required)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,

    /// Validation constraints
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation: Option<ValidationRules>,
}

impl Param {
    /// Create a new parameter
    pub fn new(name: impl Into<String>, param_type: ParamType) -> Self {
        Self {
            name: name.into(),
            param_type,
            description: String::new(),
            required: false,
            default: None,
            validation: None,
        }
    }

    /// Set parameter description
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Mark parameter as required
    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    /// Set default value
    pub fn default_value(mut self, default: Value) -> Self {
        self.default = Some(default);
        self
    }

    /// Set validation rules
    pub fn validation(mut self, validation: ValidationRules) -> Self {
        self.validation = Some(validation);
        self
    }
}

/// Parameter types
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    String,
    Integer,
    Number,
    Boolean,
    Array,
    Object,
    Null,
}

/// Validation rules for parameters
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationRules {
    /// Minimum value (for numbers)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,

    /// Maximum value (for numbers)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,

    /// Minimum length (for strings/arrays)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_length: Option<usize>,

    /// Maximum length (for strings/arrays)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<usize>,

    /// Regex pattern (for strings)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,

    /// Allowed enum values
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enum_values: Option<Vec<Value>>,
}

/// Tool example
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolExample {
    /// Example description
    pub description: String,

    /// Input parameters
    pub input: HashMap<String, Value>,

    /// Expected output
    pub output: HashMap<String, Value>,
}

/// Tool metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolMetadata {
    /// Tool author
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,

    /// Tool version
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,

    /// Tool license
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,

    /// Documentation URL
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_url: Option<String>,

    /// Additional custom metadata
    #[serde(flatten)]
    pub extra: HashMap<String, Value>,
}

/// Parameter value wrapper with type-safe getters
#[derive(Debug, Clone)]
pub struct ParamValue(Value);

impl ParamValue {
    /// Create from JSON value
    pub fn new(value: Value) -> Self {
        Self(value)
    }

    /// Get as string
    pub fn as_str(&self) -> Option<&str> {
        self.0.as_str()
    }

    /// Get as integer
    pub fn as_i64(&self) -> Option<i64> {
        self.0.as_i64()
    }

    /// Get as float
    pub fn as_f64(&self) -> Option<f64> {
        self.0.as_f64()
    }

    /// Get as boolean
    pub fn as_bool(&self) -> Option<bool> {
        self.0.as_bool()
    }

    /// Get as array
    pub fn as_array(&self) -> Option<&Vec<Value>> {
        self.0.as_array()
    }

    /// Get as object
    pub fn as_object(&self) -> Option<&serde_json::Map<String, Value>> {
        self.0.as_object()
    }

    /// Deserialize into type
    pub fn deserialize<T: serde::de::DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_value(self.0.clone())
    }

    /// Get inner value
    pub fn into_inner(self) -> Value {
        self.0
    }
}

impl From<Value> for ParamValue {
    fn from(value: Value) -> Self {
        Self::new(value)
    }
}

/// Tool invocation parameters
#[derive(Debug, Clone)]
pub struct ToolParams {
    params: HashMap<String, Value>,
}

impl ToolParams {
    /// Create from JSON object
    pub fn new(params: HashMap<String, Value>) -> Self {
        Self { params }
    }

    /// Get parameter by name
    pub fn get(&self, name: &str) -> Option<ParamValue> {
        self.params.get(name).cloned().map(ParamValue::new)
    }

    /// Get parameter as string
    pub fn get_str(&self, name: &str) -> Option<&str> {
        self.params.get(name).and_then(|v| v.as_str())
    }

    /// Get parameter as integer
    pub fn get_i64(&self, name: &str) -> Option<i64> {
        self.params.get(name).and_then(|v| v.as_i64())
    }

    /// Get parameter as float
    pub fn get_f64(&self, name: &str) -> Option<f64> {
        self.params.get(name).and_then(|v| v.as_f64())
    }

    /// Get parameter as boolean
    pub fn get_bool(&self, name: &str) -> Option<bool> {
        self.params.get(name).and_then(|v| v.as_bool())
    }

    /// Check if parameter exists
    pub fn contains_key(&self, name: &str) -> bool {
        self.params.contains_key(name)
    }

    /// Get all parameters
    pub fn inner(&self) -> &HashMap<String, Value> {
        &self.params
    }

    /// Convert to JSON value
    pub fn to_json(&self) -> Value {
        Value::Object(self.params.clone().into_iter().collect())
    }
}

impl From<HashMap<String, Value>> for ToolParams {
    fn from(params: HashMap<String, Value>) -> Self {
        Self::new(params)
    }
}

impl From<Value> for ToolParams {
    fn from(value: Value) -> Self {
        match value {
            Value::Object(map) => Self::new(map.into_iter().collect()),
            _ => Self::new(HashMap::new()),
        }
    }
}
