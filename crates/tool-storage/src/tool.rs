use anyhow::Result;
use prost_types::{value, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn};
use uuid::Uuid;

// Import UTCP types (using the same pattern as existing workers)
use utcp_core::utcp::v1::{
    access_policy, constraint, parameter, tool_capabilities, Constraint, Parameter, ToolInfo,
    ToolInterface,
};

use crate::backend::{create_backend, StorageBackend};
use crate::config::StorageWorkerConfig;
use crate::health::BackendHealthMonitor;
use crate::router::BackendRouter;
use crate::session::{UploadStatus, SESSION_MANAGER};

pub struct StorageTool {
    backends: HashMap<String, Box<dyn StorageBackend>>,
    router: BackendRouter,
    health_monitor: Arc<BackendHealthMonitor>,
    default_backend_id: String,
}

impl StorageTool {
    pub async fn new(config_path: &str) -> Result<Self> {
        // Load configuration
        let config = StorageWorkerConfig::load(config_path).await?;

        // Store backend configs for health monitoring
        let backend_configs = config.backends.clone();

        // Initialize backends
        let mut backends = HashMap::new();
        for backend_cfg in config.backends {
            let backend = create_backend(backend_cfg).await?;
            backends.insert(backend.backend_id().to_string(), backend);
        }

        info!("Initialized {} storage backends", backends.len());
        for (id, backend) in &backends {
            info!(
                "  - {}: bucket={}, cost={}/GB, type={}",
                id,
                backend.bucket_or_container(),
                backend.cost_per_gb(),
                backend.backend_type()
            );
        }

        // Initialize health monitor
        let health_monitor = Arc::new(BackendHealthMonitor::new());

        // Initialize Rhai router
        let router = BackendRouter::new(
            config.routing.script_path.clone(),
            config.routing.default_backend.clone(),
        )
        .await?;

        let default_backend_id = config.routing.default_backend.clone();

        // Start hot-reload task if enabled
        // For now, we'll disable hot-reload until we figure out a cleaner way to handle it
        /*
        if config.routing.enable_hot_reload {
            let router = router.clone();
            let script_path = config.routing.script_path.clone();
            let interval_secs = config.routing.hot_reload_interval_seconds;

            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
                loop {
                    interval.tick().await;
                    if let Err(e) = router.reload_script().await {
                        warn!("Failed to hot-reload Rhai script {}: {}", script_path, e);
                    } else {
                        info!("Successfully hot-reloaded Rhai script {}", script_path);
                    }
                }
            });
        }
        */

        // Start backend health monitoring
        health_monitor
            .start_monitoring_with_configs(backend_configs, 30)
            .await; // Check every 30 seconds

        Ok(Self {
            backends,
            router,
            health_monitor,
            default_backend_id,
        })
    }

    /// Create ToolInfo for UTCP registration
    pub fn create_tool_info() -> ToolInfo {
        ToolInfo {
            name: "storage.v1".to_string(),
            version: "1.0.0".to_string(),
            capabilities: Some(utcp_core::utcp::v1::ToolCapabilities {
                supports_streaming: true,
                supports_cancellation: false,
                supports_batch: false,
                stateful: false,
                requires_auth: false,
                max_batch_size: 0,
                max_concurrency: 100,
                queue_capacity: 64,
                drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                priority_support: true,
            }),
            metadata: std::collections::HashMap::new(),
            tags: vec!["storage".to_string(), "s3".to_string(), "upload".to_string()],
            safety_tags: vec![],
            cost_model: None,
            provider: "universal".to_string(),
            access: Some(utcp_core::utcp::v1::AccessPolicy {
                visibility: access_policy::Visibility::Public as i32,
                allow_tenants: vec![],
                required_keys: vec![],
            }),
            interface: Some(ToolInterface {
                description: "S3-compatible storage operations with presigned URLs and multi-backend routing".to_string(),
                examples: vec![],
                error_guides: vec![],
                input_params: vec![
                    // Intent parameter
                    Parameter {
                        name: "intent".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "Action to perform: 'upload' (generate presigned URL), 'finalize' (verify upload completion), or 'monitor_upload' (check upload status)".to_string(),
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Enum(constraint::Enum {
                                    values: vec!["upload".to_string(), "finalize".to_string(), "monitor_upload".to_string()]
                                }))
                            }
                        ],
                        example: "upload".to_string(),
                        default_value: None,
                    },

                    // Filename parameter
                    Parameter {
                        name: "filename".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "Name of file to upload (used for S3 key generation)".to_string(),
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Length(constraint::Length {
                                    min: 1,
                                    max: 255
                                }))
                            }
                        ],
                        example: "episode1.mp3".to_string(),
                        default_value: None,
                    },

                    // Size parameter
                    Parameter {
                        name: "size_bytes".to_string(),
                        r#type: parameter::Type::Integer as i32,
                        required: false,
                        description: "Expected file size in bytes (helps with backend selection and validation)".to_string(),
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Numeric(constraint::Numeric {
                                    min: 0.0,
                                    min_inclusive: true,
                                    max: 10737418240.0,  // 10GB max
                                    max_inclusive: true
                                }))
                            }
                        ],
                        example: "50000000".to_string(),
                        default_value: None,
                    },

                    // Content type parameter
                    Parameter {
                        name: "content_type".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "MIME type of the file".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::StringValue("application/octet-stream".to_string()))
                        }),
                        example: "audio/mpeg".to_string(),
                        constraints: vec![],
                    },

                    // User ID parameter
                    Parameter {
                        name: "user_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "User identifier (used for organizing uploads and routing decisions)".to_string(),
                        example: "user123".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },

                    // User tier parameter
                    Parameter {
                        name: "user_tier".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "User subscription tier (affects backend routing)".to_string(),
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Enum(constraint::Enum {
                                    values: vec![
                                        "free".to_string(),
                                        "premium".to_string(),
                                        "enterprise".to_string()
                                    ]
                                }))
                            }
                        ],
                        example: "premium".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::StringValue("free".to_string()))
                        }),
                    },

                    // Progress tracking parameter
                    Parameter {
                        name: "track_upload_progress".to_string(),
                        r#type: parameter::Type::Boolean as i32,
                        required: false,
                        description: "Enable progress tracking for this upload (stores session state)".to_string(),
                        example: "true".to_string(),
                        default_value: Some(Value {
                            kind: Some(value::Kind::BoolValue(false))
                        }),
                        constraints: vec![],
                    },

                    // Callback webhook parameter
                    Parameter {
                        name: "callback_webhook_url".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Webhook URL to notify when upload completes (requires S3 event notifications)".to_string(),
                        example: "https://your-service.com/api/upload-complete".to_string(),
                        default_value: None,
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Length(constraint::Length {
                                    min: 0,
                                    max: 2048
                                }))
                            }
                        ],
                    },

                    // User region parameter
                    Parameter {
                        name: "user_region".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "User geographic region (for geo-based routing)".to_string(),
                        example: "eu".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },

                    // Backend override parameter
                    Parameter {
                        name: "backend_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Explicitly specify backend (overrides Rhai routing logic)".to_string(),
                        example: "aws-prod".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },

                    // Key parameter (for finalize intent)
                    Parameter {
                        name: "key".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "S3 object key (required for 'finalize' intent)".to_string(),
                        example: "uploads/user123/episode1.mp3".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },

                    // Session ID parameter for monitoring
                    Parameter {
                        name: "session_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Upload session ID (required for monitor_upload intent)".to_string(),
                        example: "abcd1234-ef56-7890-abcd-ef1234567890".to_string(),
                        default_value: None,
                        constraints: vec![
                            Constraint {
                                rule: Some(constraint::Rule::Length(constraint::Length {
                                    min: 36,
                                    max: 36
                                }))
                            }
                        ],
                    },
                ],

                output_params: vec![
                    Parameter {
                        name: "upload_url".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Presigned URL for direct upload (returned for 'upload' intent)".to_string(),
                        example: "https://...".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "key".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "S3 object key".to_string(),
                        example: "uploads/user123/file.mp3".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "backend_id".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "Selected backend identifier".to_string(),
                        example: "aws-prod".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "bucket".to_string(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "S3 bucket name".to_string(),
                        example: "podcasts-prod".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                    Parameter {
                        name: "success".to_string(),
                        r#type: parameter::Type::Boolean as i32,
                        required: true,
                        description: "Operation success status".to_string(),
                        example: "true".to_string(),
                        default_value: None,
                        constraints: vec![],
                    },
                ],
            }),
            metadata_v2: Some(utcp_core::utcp::v1::ToolMetadataV2 {
                categories: vec![
                    "storage".to_string(),
                    "storage.s3".to_string(),
                    "storage.upload".to_string(),
                ],
                keywords: vec![
                    "s3".to_string(),
                    "storage".to_string(),
                    "upload".to_string(),
                    "presigned".to_string(),
                    "multi-backend".to_string(),
                ],
                use_cases: vec![
                    "Generate presigned URLs for file uploads to S3".to_string(),
                    "Route uploads to different S3-compatible backends".to_string(),
                    "Track upload progress and verify completion".to_string(),
                ],
                invocation_count: 0,
                avg_success_rate: 0.0,
                last_used: None,
            }),
        }
    }

    pub async fn execute(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let intent = params
            .get("intent")
            .and_then(|v| match &v.kind {
                Some(value::Kind::StringValue(s)) => Some(s.as_str()),
                _ => None,
            })
            .ok_or("Missing or invalid 'intent' parameter")?;

        match intent {
            "upload" => self.handle_upload(params).await,
            "finalize" => self.handle_finalize(params).await,
            "monitor_upload" => self.handle_monitor_upload(params).await,
            _ => Err(format!("Unknown intent: {}", intent)),
        }
    }

    async fn handle_upload(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        // Extract parameters
        let filename =
            Self::get_string_param(params, "filename").ok_or("Missing 'filename' parameter")?;

        let size_bytes = Self::get_number_param(params, "size_bytes").map(|n| n as u64);

        let content_type =
            Self::get_string_param(params, "content_type").unwrap_or("application/octet-stream");

        let user_id = Self::get_string_param(params, "user_id").unwrap_or("anonymous");

        let track_progress = Self::get_bool_param(params, "track_upload_progress").unwrap_or(false);

        let callback_webhook_url =
            Self::get_string_param(params, "callback_webhook_url").map(|s| s.to_string());

        // Select backend via Rhai
        let mut backend_id = self
            .router
            .select_backend(params, &self.backends)
            .await
            .unwrap_or_else(|e| {
                warn!("Backend selection error: {}, using default", e);
                self.default_backend_id.clone()
            });

        // Fallback to healthy backend if selected one is unhealthy
        if !self.health_monitor.is_backend_healthy(&backend_id).await {
            warn!(
                "Selected backend {} is unhealthy, selecting fallback",
                backend_id
            );

            // Get list of all backends
            let all_backend_ids: Vec<String> = self.backends.keys().cloned().collect();
            let healthy_backends = self
                .health_monitor
                .get_healthy_backends(all_backend_ids)
                .await;

            if !healthy_backends.is_empty() {
                // For now, pick the first healthy backend as fallback
                backend_id = healthy_backends[0].clone();
            } else {
                return Err(format!("No healthy backends available for upload"));
            }
        }

        let backend = self
            .backends
            .get(&backend_id)
            .ok_or_else(|| format!("Backend '{}' not found", backend_id))?;

        // Generate unique key
        let file_uuid = Uuid::new_v4();
        let key = format!("uploads/{}/{}-{}", user_id, file_uuid, filename);

        // Create upload session if tracking is enabled
        let session_id = if track_progress {
            let session = SESSION_MANAGER
                .create_session(
                    key.clone(),
                    backend_id.clone(),
                    backend.bucket_or_container().to_string(),
                    user_id.to_string(),
                    filename.to_string(),
                    size_bytes,
                    content_type.to_string(),
                    callback_webhook_url,
                )
                .await;

            Some(session.session_id.clone())
        } else {
            None
        };

        info!(
            "Generating upload URL: backend={}, key={}, size={:?}",
            backend_id, key, size_bytes
        );

        // Generate upload URL (presigned or proxy)
        let upload_url = backend
            .create_upload_url(&key, content_type, size_bytes, 900) // 15 minute TTL
            .await
            .map_err(|e| format!("Failed to generate upload URL: {}", e))?;

        // Update session status if tracking
        if let Some(ref session_id) = session_id {
            SESSION_MANAGER
                .update_session_status(session_id, UploadStatus::UrlGenerated)
                .await;
        }

        // Build output
        let mut output_data = HashMap::new();
        output_data.insert(
            "upload_url".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(upload_url.url)),
            },
        );
        output_data.insert(
            "key".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(key)),
            },
        );
        output_data.insert(
            "backend_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(backend_id)),
            },
        );
        output_data.insert(
            "bucket".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(
                    backend.bucket_or_container().to_string(),
                )),
            },
        );
        output_data.insert(
            "method".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(upload_url.method)),
            },
        );
        output_data.insert(
            "upload_type".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(format!(
                    "{:?}",
                    upload_url.upload_type
                ))),
            },
        );
        output_data.insert(
            "expires_in_seconds".to_string(),
            Value {
                kind: Some(value::Kind::NumberValue(
                    upload_url.expires_in_seconds as f64,
                )),
            },
        );
        output_data.insert(
            "content_type".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(content_type.to_string())),
            },
        );
        output_data.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );

        // Add session ID if tracking is enabled
        if let Some(session_id) = session_id {
            output_data.insert(
                "session_id".to_string(),
                Value {
                    kind: Some(value::Kind::StringValue(session_id)),
                },
            );
        }

        Ok(output_data)
    }

    async fn handle_monitor_upload(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let session_id = Self::get_string_param(params, "session_id")
            .ok_or("Missing 'session_id' parameter for monitor_upload intent")?;

        // Get session information
        let session = SESSION_MANAGER
            .get_session(session_id)
            .await
            .ok_or_else(|| format!("Upload session {} not found", session_id))?;

        // Build output with current session status
        let mut output_data = HashMap::new();
        output_data.insert(
            "session_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(session.session_id)),
            },
        );
        output_data.insert(
            "key".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(session.key)),
            },
        );
        output_data.insert(
            "backend_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(session.backend_id)),
            },
        );
        output_data.insert(
            "bucket".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(session.bucket)),
            },
        );
        output_data.insert(
            "status".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(format!("{:?}", session.status))),
            },
        );
        output_data.insert(
            "progress".to_string(),
            Value {
                kind: Some(value::Kind::NumberValue(session.progress as f64)),
            },
        );
        output_data.insert(
            "created_at".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(format!(
                    "{:?}",
                    session.created_at
                ))),
            },
        );
        output_data.insert(
            "expires_at".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(format!(
                    "{:?}",
                    session.expires_at
                ))),
            },
        );
        output_data.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );

        Ok(output_data)
    }

    async fn handle_finalize(
        &self,
        params: &HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>, String> {
        let key =
            Self::get_string_param(params, "key").ok_or("Missing 'key' parameter for finalize")?;

        let backend_id =
            Self::get_string_param(params, "backend_id").unwrap_or(&self.default_backend_id);

        let backend = self
            .backends
            .get(backend_id)
            .ok_or_else(|| format!("Backend '{}' not found", backend_id))?;

        info!("Verifying object: backend={}, key={}", backend_id, key);

        // Verify object exists
        let metadata = backend
            .verify_object(key)
            .await
            .map_err(|e| format!("Object verification failed: {}", e))?;

        // Build output
        let mut output_data = HashMap::new();
        output_data.insert(
            "object_url".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(format!(
                    "{}://{}/{}",
                    match backend.backend_type() {
                        crate::backend::BackendType::S3Compatible => "s3",
                        crate::backend::BackendType::AzureBlob => "azure",
                        crate::backend::BackendType::GoogleCloudStorage => "gs",
                        crate::backend::BackendType::LocalFilesystem => "file",
                        crate::backend::BackendType::Custom { .. } => "custom",
                    },
                    backend.bucket_or_container(),
                    key
                ))),
            },
        );
        output_data.insert(
            "key".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(key.to_string())),
            },
        );
        output_data.insert(
            "size_bytes".to_string(),
            Value {
                kind: Some(value::Kind::NumberValue(metadata.size_bytes as f64)),
            },
        );
        output_data.insert(
            "etag".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(metadata.etag)),
            },
        );
        output_data.insert(
            "content_type".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(metadata.content_type)),
            },
        );
        output_data.insert(
            "backend_id".to_string(),
            Value {
                kind: Some(value::Kind::StringValue(backend_id.to_string())),
            },
        );
        output_data.insert(
            "success".to_string(),
            Value {
                kind: Some(value::Kind::BoolValue(true)),
            },
        );

        Ok(output_data)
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
