use anyhow::{anyhow, Result};
use reqwest::multipart;
use serde_json::json;
use std::collections::HashMap;
use std::env;
use tokio::sync::mpsc;
use tracing::{info, warn};
use utcp_core::utcp::v1::{
    access_policy, parameter, worker_client_msg::Msg as ClientMsg, AccessPolicy, Output, Parameter,
    Partial, ToolCapabilities, ToolInfo, ToolInterface, ToolMetadataV2, WorkerClientMsg,
};

const WHISPER_API_URL: &str = "https://api.openai.com/v1/audio/transcriptions";

#[derive(Debug, Clone)]
pub struct WhisperTool {
    client: reqwest::Client,
    global_api_key: Option<String>,
    api_base: String,
}

impl WhisperTool {
    pub fn new(global_api_key: Option<String>, api_base: Option<String>) -> Result<Self> {
        // Global API key resolution: parameter or environment variable
        let global_api_key = global_api_key.or_else(|| env::var("OPENAI_API_KEY").ok());

        if global_api_key.is_none() {
            warn!("No global OpenAI API key configured. Whisper tool will require per-invocation or tenant-specific keys.");
        }

        let api_base = api_base.unwrap_or_else(|| "https://api.openai.com/v1".to_string());

        let client = reqwest::Client::new();
        Ok(Self {
            client,
            global_api_key,
            api_base,
        })
    }

    pub fn create_tool_info(scope: Option<&str>) -> ToolInfo {
        let mut tags = vec![
            "asr".to_string(),
            "transcription".to_string(),
            "openai".to_string(),
            "whisper".to_string(),
            "audio".to_string(),
            "speech-to-text".to_string(),
        ];

        // Add scope tag for multi-tenancy
        if let Some(tenant_id) = scope {
            tags.push(format!("scope:{}", tenant_id));
        }

        ToolInfo {
            name: "openai.whisper.v1".to_string(),
            version: "1.0.0".into(),
            capabilities: Some(ToolCapabilities {
                supports_streaming: false, // Whisper API doesn't support streaming yet
                supports_cancellation: false,
                max_concurrency: 5,
                ..Default::default()
            }),
            interface: Some(ToolInterface {
                description: "OpenAI Whisper - Speech-to-text transcription with word-level timestamps".into(),
                input_params: vec![
                    Parameter {
                        name: "audio_url".into(),
                        r#type: parameter::Type::String as i32,
                        description: "URL of the audio file to transcribe (http://, https://, s3://)".into(),
                        required: true,
                        ..Default::default()
                    },
                    Parameter {
                        name: "audio_file_base64".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Base64-encoded audio file (alternative to audio_url)".into(),
                        required: false,
                        ..Default::default()
                    },
                    Parameter {
                        name: "model".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Whisper model to use (default: whisper-1)".into(),
                        required: false,
                        default_value: Some("whisper-1".into()),
                        ..Default::default()
                    },
                    Parameter {
                        name: "language".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Language code (e.g., 'en', 'es', 'fr') or leave empty for auto-detection".into(),
                        required: false,
                        ..Default::default()
                    },
                    Parameter {
                        name: "prompt".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Optional text to guide the model's style or continue a previous segment".into(),
                        required: false,
                        ..Default::default()
                    },
                    Parameter {
                        name: "response_format".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Format of transcript: 'json', 'text', 'srt', 'verbose_json', 'vtt' (default: verbose_json)".into(),
                        required: false,
                        default_value: Some("verbose_json".into()),
                        ..Default::default()
                    },
                    Parameter {
                        name: "temperature".into(),
                        r#type: parameter::Type::Float as i32,
                        description: "Sampling temperature (0.0 to 1.0)".into(),
                        required: false,
                        default_value: Some("0.0".into()),
                        ..Default::default()
                    },
                    Parameter {
                        name: "timestamp_granularities".into(),
                        r#type: parameter::Type::Array as i32,
                        description: "Granularity of timestamps: ['word', 'segment'] (default: ['segment'])".into(),
                        required: false,
                        ..Default::default()
                    },
                    // BYOAPI + Multi-tenant key parameters
                    Parameter {
                        name: "api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "OpenAI API key (BYOAPI - overrides tenant/global keys)".into(),
                        required: false,
                        ..Default::default()
                    },
                    Parameter {
                        name: "tenant_api_key".into(),
                        r#type: parameter::Type::String as i32,
                        description: "Tenant-specific API key (overrides global key)".into(),
                        required: false,
                        ..Default::default()
                    },
                ],
                output_params: vec![
                    Parameter {
                        name: "text".into(),
                        r#type: parameter::Type::String as i32,
                        required: true,
                        description: "Full transcribed text".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "segments".into(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "JSON array of transcript segments with timestamps".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "words".into(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "JSON array of individual words with timestamps (if requested)".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "language".into(),
                        r#type: parameter::Type::String as i32,
                        required: false,
                        description: "Detected language code".into(),
                        ..Default::default()
                    },
                    Parameter {
                        name: "duration".into(),
                        r#type: parameter::Type::Float as i32,
                        required: false,
                        description: "Audio duration in seconds".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            tags,
            access: Some(AccessPolicy {
                visibility: access_policy::Visibility::Public as i32,
                ..Default::default()
            }),
            metadata_v2: Some(ToolMetadataV2 {
                categories: vec![
                    "audio".to_string(),
                    "audio.transcription".to_string(),
                    "ml.asr".to_string(),
                    "openai".to_string(),
                ],
                keywords: vec![
                    "whisper".to_string(),
                    "transcription".to_string(),
                    "speech-to-text".to_string(),
                    "asr".to_string(),
                    "audio".to_string(),
                    "openai".to_string(),
                ],
                use_cases: vec![
                    "Transcribe podcast episodes to text".to_string(),
                    "Convert audio interviews to written format".to_string(),
                    "Generate subtitles for video content".to_string(),
                    "Extract spoken content from recordings".to_string(),
                    "Create searchable transcripts of meetings".to_string(),
                ],
                invocation_count: 0,
                avg_success_rate: 0.0,
                last_used: None,
            }),
            ..Default::default()
        }
    }

    pub async fn handle_assignment(
        &self,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
        tx: mpsc::Sender<WorkerClientMsg>,
    ) -> Result<()> {
        // KEY RESOLUTION HIERARCHY:
        // 1. Per-invocation 'api_key' parameter (BYOAPI - highest priority)
        // 2. Tenant-specific key from 'tenant_api_key' parameter
        // 3. Global API key from config/env
        let api_key = self.resolve_api_key(params, tenant)?;

        info!(
            has_tenant = tenant.is_some(),
            key_source = self.identify_key_source(params),
            "Resolving Whisper API key"
        );

        // Get audio file
        let audio_data = self.fetch_audio(params).await?;

        // Build request parameters
        let model = self
            .get_string_param(params, "model")
            .unwrap_or_else(|| "whisper-1".to_string());
        let language = self.get_string_param(params, "language");
        let prompt = self.get_string_param(params, "prompt");
        let response_format = self
            .get_string_param(params, "response_format")
            .unwrap_or_else(|| "verbose_json".to_string());
        let temperature = self.get_float_param(params, "temperature").unwrap_or(0.0);

        // Build multipart form
        let mut form = multipart::Form::new()
            .part(
                "file",
                multipart::Part::bytes(audio_data).file_name("audio.mp3"),
            )
            .text("model", model)
            .text("response_format", response_format)
            .text("temperature", temperature.to_string());

        if let Some(lang) = language {
            form = form.text("language", lang);
        }

        if let Some(p) = prompt {
            form = form.text("prompt", p);
        }

        // Add timestamp granularities if requested
        if let Some(granularities) = params.get("timestamp_granularities") {
            if let Some(prost_types::value::Kind::ListValue(list)) = &granularities.kind {
                for val in &list.values {
                    if let Some(prost_types::value::Kind::StringValue(s)) = &val.kind {
                        form = form.text("timestamp_granularities[]", s.clone());
                    }
                }
            }
        }

        // Make API request
        let api_url = format!("{}/audio/transcriptions", self.api_base);
        let response = self
            .client
            .post(&api_url)
            .bearer_auth(&api_key)
            .multipart(form)
            .send()
            .await?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response.text().await?;
            return Err(anyhow!(
                "OpenAI Whisper API error {}: {}",
                status,
                error_text
            ));
        }

        let json: serde_json::Value = response.json().await?;

        // Parse response based on format
        let mut output_data = HashMap::new();

        // Extract text
        let text = json["text"].as_str().unwrap_or("").to_string();
        output_data.insert(
            "text".to_string(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(text)),
            },
        );

        // Extract segments (if verbose_json)
        if let Some(segments) = json.get("segments") {
            output_data.insert(
                "segments".to_string(),
                prost_types::Value {
                    kind: Some(prost_types::value::Kind::StringValue(segments.to_string())),
                },
            );
        }

        // Extract words (if requested)
        if let Some(words) = json.get("words") {
            output_data.insert(
                "words".to_string(),
                prost_types::Value {
                    kind: Some(prost_types::value::Kind::StringValue(words.to_string())),
                },
            );
        }

        // Extract language
        if let Some(lang) = json.get("language") {
            if let Some(lang_str) = lang.as_str() {
                output_data.insert(
                    "language".to_string(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue(lang_str.to_string())),
                    },
                );
            }
        }

        // Extract duration
        if let Some(duration) = json.get("duration") {
            if let Some(dur_num) = duration.as_f64() {
                output_data.insert(
                    "duration".to_string(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::NumberValue(dur_num)),
                    },
                );
            }
        }

        // Send output
        tx.send(WorkerClientMsg {
            msg: Some(ClientMsg::Output(Output { data: output_data })),
        })
        .await?;

        Ok(())
    }

    async fn fetch_audio(&self, params: &HashMap<String, prost_types::Value>) -> Result<Vec<u8>> {
        // Option 1: audio_url
        if let Some(url_str) = self.get_string_param(params, "audio_url") {
            info!(url = %url_str, "Fetching audio from URL");

            // Handle different URL schemes
            if url_str.starts_with("http://") || url_str.starts_with("https://") {
                let response = self.client.get(&url_str).send().await?;
                if !response.status().is_success() {
                    return Err(anyhow!("Failed to fetch audio: HTTP {}", response.status()));
                }
                return Ok(response.bytes().await?.to_vec());
            } else if url_str.starts_with("s3://") {
                // For S3 URLs, we need to generate presigned URL first
                // This is a placeholder - in production, integrate with storage.v1
                return Err(anyhow!(
                    "S3 URLs not yet supported. Use audio_file_base64 or HTTP/HTTPS URL."
                ));
            } else {
                return Err(anyhow!("Unsupported URL scheme: {}", url_str));
            }
        }

        // Option 2: audio_file_base64
        if let Some(base64_str) = self.get_string_param(params, "audio_file_base64") {
            info!("Decoding base64 audio file");
            use base64::{engine::general_purpose, Engine as _};
            return Ok(general_purpose::STANDARD.decode(base64_str)?);
        }

        Err(anyhow!(
            "Either 'audio_url' or 'audio_file_base64' parameter is required."
        ))
    }

    fn resolve_api_key(
        &self,
        params: &HashMap<String, prost_types::Value>,
        tenant: Option<&str>,
    ) -> Result<String> {
        // Priority 1: Per-invocation BYOAPI key
        if let Some(key) = self.get_string_param(params, "api_key") {
            info!("Using BYOAPI key from invocation parameters");
            return Ok(key);
        }

        // Priority 2: Tenant-specific key from parameters
        if let Some(key) = self.get_string_param(params, "tenant_api_key") {
            info!(tenant = ?tenant, "Using tenant-specific API key");
            return Ok(key);
        }

        // Priority 3: Global API key
        if let Some(ref key) = self.global_api_key {
            info!("Using global API key");
            return Ok(key.clone());
        }

        // No key available
        Err(anyhow!(
            "No API key available. Provide via:\n\
             1. 'api_key' parameter (BYOAPI)\n\
             2. 'tenant_api_key' parameter (tenant-specific)\n\
             3. OPENAI_API_KEY environment variable (global)"
        ))
    }

    fn identify_key_source(&self, params: &HashMap<String, prost_types::Value>) -> &'static str {
        if params.contains_key("api_key") {
            "byoapi"
        } else if params.contains_key("tenant_api_key") {
            "tenant"
        } else {
            "global"
        }
    }

    fn get_string_param(
        &self,
        params: &HashMap<String, prost_types::Value>,
        key: &str,
    ) -> Option<String> {
        params.get(key).and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
    }

    fn get_float_param(
        &self,
        params: &HashMap<String, prost_types::Value>,
        key: &str,
    ) -> Option<f64> {
        params.get(key).and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::NumberValue(n)) => Some(*n),
            _ => None,
        })
    }
}
