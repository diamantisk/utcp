use anyhow::Result;
use prost_types::{value, Value};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{info, warn};

use utcp_core::utcp::v1::{
    access_policy, constraint, parameter, tool_capabilities, Constraint, Parameter, ToolInfo,
    ToolInterface,
};

pub struct MetadataTools {
    client: Client,
    base_url: String,
}

impl MetadataTools {
    pub fn new(base_url: &str) -> Self {
        Self {
            client: Client::new(),
            base_url: base_url.trim_end_matches('/').to_string(),
        }
    }

    /// Get all tool definitions (for multi-tool registration)
    pub fn get_all_tool_infos(&self) -> Vec<ToolInfo> {
        vec![Self::create_combined_tool_info()]
    }

    /// Create a single tool with operation-based routing (like tool-storage pattern)
    fn create_combined_tool_info() -> ToolInfo {
        ToolInfo {
            name: "storage_metadata.v1".to_string(),
            version: "1.0.0".to_string(),
            capabilities: Some(tool_capabilities {
                supports_streaming: false,
                supports_cancellation: false,
                supports_batch: false,
                stateful: true, // Tracks sessions in PostgreSQL
                requires_auth: false,
                max_batch_size: 0,
                max_concurrency: 50,
                queue_capacity: 100,
                drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                priority_support: true,
            }),
            metadata: HashMap::new(),
            tags: vec!["storage".to_string(), "metadata".to_string(), "session".to_string()],
            safety_tags: vec![],
            cost_model: None,
            provider: "universal".to_string(),
            access: Some(access_policy {
                visibility: access_policy::Visibility::Public as i32,
                allow_tenants: vec![],
                required_keys: vec![],
            }),
            interface: Some(ToolInterface {
                description: "Storage Metadata Service operations for upload session tracking, file management, and cleanup".to_string(),
                examples: vec![],
                error_guides: vec![],
                input_params: vec![
                    // Operation parameter
                    Parameter {
                        name: "operation".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "Operation to perform: 'create_session', 'get_presigned_url', 'verify_upload', 'list_files', or 'cleanup'".to_string(),
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Enum(constraint::Enum {
                                    values: vec![
                                        "create_session".to_string(),
                                        "get_presigned_url".to_string(),
                                        "verify_upload".to_string(),
                                        "list_files".to_string(),
                                        "cleanup".to_string(),
                                    ]
                                }))
                            }
                        ],
                        example: "create_session".to_string(),
                        default_value: None,
                    },

                    // === create_session parameters ===
                    Parameter {
                        name: "filename".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Filename (required for create_session)".to_string(),
                        constraints: vec![],
                        example: "episode1.mp3".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "size_bytes".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "File size in bytes (required for create_session)".to_string(),
                        constraints: vec![],
                        example: "50000000".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "content_type".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "MIME type (required for create_session)".to_string(),
                        constraints: vec![],
                        example: "audio/mpeg".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "tenant_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Tenant ID for multi-tenancy isolation".to_string(),
                        constraints: vec![],
                        example: "customer_abc".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "flow_session_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Flow session ID (for session-scoped uploads)".to_string(),
                        constraints: vec![],
                        example: "flow_xyz_12345".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "user_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "User ID for ownership tracking".to_string(),
                        constraints: vec![],
                        example: "user123".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "scope".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Scope for file lifecycle: 'global', 'tenant', or 'session'".to_string(),
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Enum(constraint::Enum {
                                    values: vec!["global".to_string(), "tenant".to_string(), "session".to_string()]
                                }))
                            }
                        ],
                        example: "session".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::StringValue("session".to_string()))
                        }),
                    },
                    Parameter {
                        name: "ttl_seconds".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Session TTL in seconds (default: 3600)".to_string(),
                        constraints: vec![],
                        example: "3600".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::NumberValue(3600.0))
                        }),
                    },
                    Parameter {
                        name: "backend_hint".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Preferred backend ID hint".to_string(),
                        constraints: vec![],
                        example: "aws-prod".to_string(),
                        default_value: None,
                    },

                    // === get_presigned_url, verify_upload parameters ===
                    Parameter {
                        name: "session_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Upload session ID (required for get_presigned_url, verify_upload)".to_string(),
                        constraints: vec![],
                        example: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                        default_value: None,
                    },

                    // === verify_upload parameters ===
                    Parameter {
                        name: "etag".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Object ETag for verification (optional for verify_upload)".to_string(),
                        constraints: vec![],
                        example: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
                        default_value: None,
                    },

                    // === list_files parameters ===
                    Parameter {
                        name: "scope_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Scope ID for filtering (required for list_files with non-global scope)".to_string(),
                        constraints: vec![],
                        example: "flow_xyz_12345".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "status".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Status filter for list_files: 'active', 'deleted', 'archived'".to_string(),
                        constraints: vec![],
                        example: "active".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "limit".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Max results for list_files (default: 100, max: 1000)".to_string(),
                        constraints: vec![],
                        example: "100".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::NumberValue(100.0))
                        }),
                    },
                    Parameter {
                        name: "offset".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Offset for pagination in list_files".to_string(),
                        constraints: vec![],
                        example: "0".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::NumberValue(0.0))
                        }),
                    },

                    // === cleanup parameters ===
                    Parameter {
                        name: "include_statuses".to_string(),
                        r#type: parameter::Type::Array as i32,
                        required: false,
                        description: "Statuses to include in cleanup (e.g., ['completed', 'failed'])".to_string(),
                        constraints: vec![],
                        example: "[\"completed\", \"failed\"]".to_string(),
                        default_value: None,
                    },
                    Parameter {
                        name: "dry_run".to_string(),
                        r#type: parameter::Type::Boolean as i32,
                        required: false,
                        description: "Dry run mode for cleanup (default: false)".to_string(),
                        constraints: vec![],
                        example: "false".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::BoolValue(false))
                        }),
                    },
                ],

                output_params: vec![
                    Parameter {
                        name: "success".to_string(),
                        r#type: parameter::Type::Boolean as i32,
                        required: true,
                        description: "Operation success status".to_string(),
                        example: "true".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "session_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Upload session ID (returned by create_session, get_presigned_url, verify_upload)".to_string(),
                        example: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "s3_key".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "S3 object key".to_string(),
                        example: "uploads/customer_abc/flow_xyz_12345/abc123-episode1.mp3".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "upload_url".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Presigned/proxy upload URL (returned by get_presigned_url)".to_string(),
                        example: "https://...".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "method".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "HTTP method for upload (PUT or POST)".to_string(),
                        example: "PUT".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "backend_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Selected backend ID".to_string(),
                        example: "aws-prod".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "status".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Session status (initialized, url_generated, uploading, completed, failed, expired)".to_string(),
                        example: "completed".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "files".to_string(),
                        r#type: parameter::Type::Array as i32,
                        required: false,
                        description: "List of files (returned by list_files)".to_string(),
                        example: "[...]".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "total".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Total count (returned by list_files)".to_string(),
                        example: "10".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "deleted_count".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Number of files deleted (returned by cleanup)".to_string(),
                        example: "5".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                ],
            }),
            metadata_v2: Some(utcp_core::utcp::v1::ToolMetadataV2 {
                categories: vec![
                    "storage".to_string(),
                    "storage.metadata".to_string(),
                    "storage.session".to_string(),
                ],
                keywords: vec![
                    "storage".to_string(),
                    "metadata".to_string(),
                    "upload".to_string(),
                    "session".to_string(),
                    "cleanup".to_string(),
                    "tracking".to_string(),
                ],
                use_cases: vec![
                    "Create tracked upload sessions for file uploads".to_string(),
                    "Generate presigned URLs for client-side uploads".to_string(),
                    "Verify upload completion and track file metadata".to_string(),
                    "List files by tenant, session, or user scope".to_string(),
                    "Cleanup session-scoped files automatically on flow completion".to_string(),
                ],
                invocation_count: 0,
                avg_success_rate: 0.0,
                last_used: None,
            }),
        }
    }

    pub async fn execute(
        &self,
        operation: &str,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        match operation {
            "create_session" => self.handle_create_session(params).await,
            "get_presigned_url" => self.handle_get_presigned_url(params).await,
            "verify_upload" => self.handle_verify_upload(params).await,
            "list_files" => self.handle_list_files(params).await,
            "cleanup" => self.handle_cleanup(params).await,
            _ => Err(format!("Unknown operation: {}", operation)),
        }
    }

    async fn handle_create_session(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        // Extract parameters
        let filename = Self::get_string_param(params, "filename")
            .ok_or("Missing required parameter 'filename'")?;
        let size_bytes = Self::get_number_param(params, "size_bytes")
            .ok_or("Missing required parameter 'size_bytes'")? as u64;
        let content_type = Self::get_string_param(params, "content_type")
            .ok_or("Missing required parameter 'content_type'")?;
        let tenant_id = Self::get_string_param(params, "tenant_id").unwrap_or("");
        let flow_session_id = Self::get_string_param(params, "flow_session_id").unwrap_or("");
        let user_id = Self::get_string_param(params, "user_id").unwrap_or("");
        let scope = Self::get_string_param(params, "scope").unwrap_or("session");
        let ttl_seconds = Self::get_number_param(params, "ttl_seconds").unwrap_or(3600.0) as u64;
        let backend_hint = Self::get_string_param(params, "backend_hint");

        // Build request body
        let request_body = serde_json::json!({
            "filename": filename,
            "size_bytes": size_bytes,
            "content_type": content_type,
            "tenant_id": tenant_id,
            "flow_session_id": flow_session_id,
            "user_id": user_id,
            "scope": scope,
            "ttl_seconds": ttl_seconds,
            "backend_hint": backend_hint,
        });

        info!("Creating upload session: {}", request_body);

        // Call Storage Metadata Service HTTP API
        let response = self
            .client
            .post(&format!("{}/api/upload-sessions", self.base_url))
            .json(&request_body)
            .send()
            .await
            .map_err(|e| format!("HTTP request failed: {}", e))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_body = response
                .text()
                .await
                .unwrap_or_else(|_| "unknown error".to_string());
            return Err(format!("API returned error {}: {}", status, error_body));
        }

        let response_json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| format!("Failed to parse response: {}", e))?;

        info!("Session created: {:?}", response_json);

        // Convert JSON response to UTCP Value map
        let mut output = HashMap::new();
        output.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );
        output.insert(
            "session_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["session_id"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                )),
            },
        );
        output.insert(
            "s3_key".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["s3_key"].as_str().unwrap_or("").to_string(),
                )),
            },
        );
        output.insert(
            "backend_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["backend_id"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                )),
            },
        );
        output.insert(
            "status".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["status"].as_str().unwrap_or("").to_string(),
                )),
            },
        );

        Ok(output)
    }

    async fn handle_get_presigned_url(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let session_id = Self::get_string_param(params, "session_id")
            .ok_or("Missing required parameter 'session_id'")?;

        info!("Getting presigned URL for session: {}", session_id);

        let response = self
            .client
            .get(&format!(
                "{}/api/upload-sessions/{}/presigned-url",
                self.base_url, session_id
            ))
            .send()
            .await
            .map_err(|e| format!("HTTP request failed: {}", e))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_body = response
                .text()
                .await
                .unwrap_or_else(|_| "unknown error".to_string());
            return Err(format!("API returned error {}: {}", status, error_body));
        }

        let response_json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| format!("Failed to parse response: {}", e))?;

        info!("Presigned URL retrieved: {:?}", response_json);

        let mut output = HashMap::new();
        output.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );
        output.insert(
            "session_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["session_id"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                )),
            },
        );
        output.insert(
            "upload_url".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["upload_url"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                )),
            },
        );
        output.insert(
            "method".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["method"].as_str().unwrap_or("").to_string(),
                )),
            },
        );
        output.insert(
            "s3_key".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["s3_key"].as_str().unwrap_or("").to_string(),
                )),
            },
        );
        output.insert(
            "backend_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["backend_id"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                )),
            },
        );

        Ok(output)
    }

    async fn handle_verify_upload(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let session_id = Self::get_string_param(params, "session_id")
            .ok_or("Missing required parameter 'session_id'")?;
        let etag = Self::get_string_param(params, "etag");

        info!("Verifying upload for session: {}", session_id);

        let request_body = serde_json::json!({
            "etag": etag.unwrap_or(""),
        });

        let response = self
            .client
            .post(&format!(
                "{}/api/upload-sessions/{}/verify",
                self.base_url, session_id
            ))
            .json(&request_body)
            .send()
            .await
            .map_err(|e| format!("HTTP request failed: {}", e))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_body = response
                .text()
                .await
                .unwrap_or_else(|_| "unknown error".to_string());
            return Err(format!("API returned error {}: {}", status, error_body));
        }

        let response_json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| format!("Failed to parse response: {}", e))?;

        info!("Upload verified: {:?}", response_json);

        let mut output = HashMap::new();
        output.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );
        output.insert(
            "session_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["session_id"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                )),
            },
        );
        output.insert(
            "status".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["status"].as_str().unwrap_or("").to_string(),
                )),
            },
        );
        output.insert(
            "s3_key".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    response_json["s3_key"].as_str().unwrap_or("").to_string(),
                )),
            },
        );

        Ok(output)
    }

    async fn handle_list_files(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let scope = Self::get_string_param(params, "scope").unwrap_or("session");
        let scope_id = Self::get_string_param(params, "scope_id").unwrap_or("");
        let status = Self::get_string_param(params, "status");
        let limit = Self::get_number_param(params, "limit").unwrap_or(100.0) as u32;
        let offset = Self::get_number_param(params, "offset").unwrap_or(0.0) as u32;

        info!(
            "Listing files: scope={}, scope_id={}, status={:?}, limit={}, offset={}",
            scope, scope_id, status, limit, offset
        );

        let mut url = format!(
            "{}/api/files?scope={}&scope_id={}&limit={}&offset={}",
            self.base_url, scope, scope_id, limit, offset
        );

        if let Some(status_filter) = status {
            url.push_str(&format!("&status={}", status_filter));
        }

        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("HTTP request failed: {}", e))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_body = response
                .text()
                .await
                .unwrap_or_else(|_| "unknown error".to_string());
            return Err(format!("API returned error {}: {}", status, error_body));
        }

        let response_json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| format!("Failed to parse response: {}", e))?;

        info!("Files listed: {:?}", response_json);

        let mut output = HashMap::new();
        output.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );
        output.insert(
            "total".to_string(),
            Value {
                kind: Some(value::Kind::NumberValue(
                    response_json["total"].as_u64().unwrap_or(0) as f64,
                )),
            },
        );

        // Convert files array to JSON string (UTCP doesn't support nested structures easily)
        let files_json =
            serde_json::to_string(&response_json["files"]).unwrap_or_else(|_| "[]".to_string());
        output.insert(
            "files".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(files_json)),
            },
        );

        Ok(output)
    }

    async fn handle_cleanup(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let scope = Self::get_string_param(params, "scope").unwrap_or("session");
        let scope_id = Self::get_string_param(params, "scope_id").unwrap_or("");
        let dry_run = Self::get_bool_param(params, "dry_run").unwrap_or(false);

        // Get include_statuses array (as JSON string)
        let include_statuses_str = Self::get_string_param(params, "include_statuses");
        let include_statuses: Vec<String> = if let Some(statuses_json) = include_statuses_str {
            serde_json::from_str(statuses_json).unwrap_or_else(|_| vec!["completed".to_string()])
        } else {
            vec!["completed".to_string()]
        };

        info!(
            "Cleanup: scope={}, scope_id={}, dry_run={}, statuses={:?}",
            scope, scope_id, dry_run, include_statuses
        );

        let request_body = serde_json::json!({
            "scope": scope,
            "scope_id": scope_id,
            "include_statuses": include_statuses,
            "dry_run": dry_run,
        });

        let response = self
            .client
            .post(&format!("{}/api/cleanup", self.base_url))
            .json(&request_body)
            .send()
            .await
            .map_err(|e| format!("HTTP request failed: {}", e))?;

        if !response.status().is_success() {
            let status = response.status();
            let error_body = response
                .text()
                .await
                .unwrap_or_else(|_| "unknown error".to_string());
            return Err(format!("API returned error {}: {}", status, error_body));
        }

        let response_json: serde_json::Value = response
            .json()
            .await
            .map_err(|e| format!("Failed to parse response: {}", e))?;

        info!("Cleanup completed: {:?}", response_json);

        let mut output = HashMap::new();
        output.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );
        output.insert(
            "deleted_count".to_string(),
            Value {
                kind: Some(value::Kind::NumberValue(
                    response_json["deleted_count"].as_u64().unwrap_or(0) as f64,
                )),
            },
        );

        Ok(output)
    }

    // Helper functions for parameter extraction
    fn get_string_param<'a>(params: &'a HashMap<String, Value>, key: &str) -> Option<&'a str> {
        params.get(key).and_then(|v| match &v.kind {
            Some(value::Kind::StringValue(s)) => Some(s.as_str()),
            _ => None,
        })
    }

    fn get_number_param(params: &HashMap<String, Value>, key: &str) -> Option<f64> {
        params.get(key).and_then(|v| match &v.kind {
            Some(value::Kind::NumberValue(n)) => Some(*n),
            _ => None,
        })
    }

    fn get_bool_param(params: &HashMap<String, Value>, key: &str) -> Option<bool> {
        params.get(key).and_then(|v| match &v.kind {
            Some(value::Kind::BoolValue(b)) => Some(*b),
            _ => None,
        })
    }
}
