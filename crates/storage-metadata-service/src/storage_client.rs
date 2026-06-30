use anyhow::{Context, Result};
use serde_json::json;
use std::sync::Arc;
use tonic::transport::Channel;
use tracing::{error, info};
use utcp_core::utcp::v1::{
    utcp_service_v1_client::UtcpServiceV1Client, ClientToGateway, InvocationResponse,
    StartInvocation,
};

/// Client for interacting with tool-storage-s3 via UTCP
pub struct StorageClient {
    gateway_url: String,
    client: Arc<tokio::sync::Mutex<Option<UtcpServiceV1Client<Channel>>>>,
}

impl StorageClient {
    /// Create a new storage client
    pub fn new(gateway_url: String) -> Self {
        Self {
            gateway_url,
            client: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    /// Ensure client is connected
    async fn ensure_connected(&self) -> Result<UtcpServiceV1Client<Channel>> {
        let mut client_guard = self.client.lock().await;

        if client_guard.is_none() {
            info!("Connecting to UTCP gateway at {}", self.gateway_url);
            let channel = Channel::from_shared(self.gateway_url.clone())
                .context("Invalid gateway URL")?
                .connect()
                .await
                .context("Failed to connect to UTCP gateway")?;

            let client = UtcpServiceV1Client::new(channel);
            *client_guard = Some(client);
        }

        Ok(client_guard.as_ref().unwrap().clone())
    }

    /// Generate presigned URL for upload
    pub async fn generate_presigned_url(
        &self,
        s3_key: &str,
        backend_id: &str,
        content_type: &str,
        ttl_seconds: i64,
    ) -> Result<PresignedUrlResponse> {
        let mut client = self.ensure_connected().await?;

        let parameters = json!({
            "intent": "generate_presigned_url",
            "key": s3_key,
            "backend_id": backend_id,
            "content_type": content_type,
            "ttl_seconds": ttl_seconds,
        });

        let request = ClientToGateway {
            msg: Some(utcp_core::utcp::v1::client_to_gateway::Msg::Start(
                StartInvocation {
                    tool_name: "storage.s3.v1".to_string(),
                    parameters: serde_json::to_string(&parameters)?,
                    ..Default::default()
                },
            )),
        };

        let mut stream = client
            .invoke(tokio_stream::iter(vec![request]))
            .await?
            .into_inner();

        // Collect responses
        let mut output = None;
        while let Some(response) = stream.message().await? {
            if let Some(msg) = response.msg {
                match msg {
                    utcp_core::utcp::v1::invocation_response::Msg::Output(out) => {
                        output = Some(out.result);
                        break;
                    }
                    utcp_core::utcp::v1::invocation_response::Msg::Failure(fail) => {
                        return Err(anyhow::anyhow!("Storage error: {}", fail.error_message));
                    }
                    _ => {}
                }
            }
        }

        let output = output.context("No output from storage worker")?;
        let result: serde_json::Value = serde_json::from_str(&output)?;

        Ok(PresignedUrlResponse {
            upload_url: result["upload_url"]
                .as_str()
                .context("Missing upload_url")?
                .to_string(),
            method: result["method"].as_str().unwrap_or("PUT").to_string(),
            expires_in_seconds: result["expires_in_seconds"].as_i64().unwrap_or(ttl_seconds),
        })
    }

    /// Verify object exists in S3
    pub async fn verify_object(
        &self,
        s3_key: &str,
        backend_id: &str,
    ) -> Result<VerifyObjectResponse> {
        let mut client = self.ensure_connected().await?;

        let parameters = json!({
            "intent": "verify_object",
            "key": s3_key,
            "backend_id": backend_id,
        });

        let request = ClientToGateway {
            msg: Some(utcp_core::utcp::v1::client_to_gateway::Msg::Start(
                StartInvocation {
                    tool_name: "storage.s3.v1".to_string(),
                    parameters: serde_json::to_string(&parameters)?,
                    ..Default::default()
                },
            )),
        };

        let mut stream = client
            .invoke(tokio_stream::iter(vec![request]))
            .await?
            .into_inner();

        // Collect responses
        let mut output = None;
        while let Some(response) = stream.message().await? {
            if let Some(msg) = response.msg {
                match msg {
                    utcp_core::utcp::v1::invocation_response::Msg::Output(out) => {
                        output = Some(out.result);
                        break;
                    }
                    utcp_core::utcp::v1::invocation_response::Msg::Failure(fail) => {
                        return Err(anyhow::anyhow!("Storage error: {}", fail.error_message));
                    }
                    _ => {}
                }
            }
        }

        let output = output.context("No output from storage worker")?;
        let result: serde_json::Value = serde_json::from_str(&output)?;

        Ok(VerifyObjectResponse {
            exists: result["exists"].as_bool().unwrap_or(false),
            size_bytes: result["size_bytes"].as_i64(),
            etag: result["etag"].as_str().map(|s| s.to_string()),
            content_type: result["content_type"].as_str().map(|s| s.to_string()),
        })
    }

    /// Delete object from S3
    pub async fn delete_object(&self, s3_key: &str, backend_id: &str) -> Result<bool> {
        let mut client = self.ensure_connected().await?;

        let parameters = json!({
            "intent": "delete_object",
            "key": s3_key,
            "backend_id": backend_id,
        });

        let request = ClientToGateway {
            msg: Some(utcp_core::utcp::v1::client_to_gateway::Msg::Start(
                StartInvocation {
                    tool_name: "storage.s3.v1".to_string(),
                    parameters: serde_json::to_string(&parameters)?,
                    ..Default::default()
                },
            )),
        };

        let mut stream = client
            .invoke(tokio_stream::iter(vec![request]))
            .await?
            .into_inner();

        // Collect responses
        let mut output = None;
        while let Some(response) = stream.message().await? {
            if let Some(msg) = response.msg {
                match msg {
                    utcp_core::utcp::v1::invocation_response::Msg::Output(out) => {
                        output = Some(out.result);
                        break;
                    }
                    utcp_core::utcp::v1::invocation_response::Msg::Failure(fail) => {
                        error!("Failed to delete object: {}", fail.error_message);
                        return Ok(false);
                    }
                    _ => {}
                }
            }
        }

        let output = output.context("No output from storage worker")?;
        let result: serde_json::Value = serde_json::from_str(&output)?;

        Ok(result["deleted"].as_bool().unwrap_or(false))
    }

    /// Delete multiple objects (batch operation)
    pub async fn delete_batch(
        &self,
        s3_keys: Vec<String>,
        backend_id: &str,
    ) -> Result<DeleteBatchResponse> {
        let mut client = self.ensure_connected().await?;

        let parameters = json!({
            "intent": "delete_batch",
            "keys": s3_keys,
            "backend_id": backend_id,
        });

        let request = ClientToGateway {
            msg: Some(utcp_core::utcp::v1::client_to_gateway::Msg::Start(
                StartInvocation {
                    tool_name: "storage.s3.v1".to_string(),
                    parameters: serde_json::to_string(&parameters)?,
                    ..Default::default()
                },
            )),
        };

        let mut stream = client
            .invoke(tokio_stream::iter(vec![request]))
            .await?
            .into_inner();

        // Collect responses
        let mut output = None;
        while let Some(response) = stream.message().await? {
            if let Some(msg) = response.msg {
                match msg {
                    utcp_core::utcp::v1::invocation_response::Msg::Output(out) => {
                        output = Some(out.result);
                        break;
                    }
                    utcp_core::utcp::v1::invocation_response::Msg::Failure(fail) => {
                        return Err(anyhow::anyhow!("Storage error: {}", fail.error_message));
                    }
                    _ => {}
                }
            }
        }

        let output = output.context("No output from storage worker")?;
        let result: serde_json::Value = serde_json::from_str(&output)?;

        Ok(DeleteBatchResponse {
            deleted_count: result["deleted_count"].as_i64().unwrap_or(0) as usize,
            failed_count: result["failed_count"].as_i64().unwrap_or(0) as usize,
        })
    }
}

/// Presigned URL response
#[derive(Debug)]
pub struct PresignedUrlResponse {
    pub upload_url: String,
    pub method: String,
    pub expires_in_seconds: i64,
}

/// Verify object response
#[derive(Debug)]
pub struct VerifyObjectResponse {
    pub exists: bool,
    pub size_bytes: Option<i64>,
    pub etag: Option<String>,
    pub content_type: Option<String>,
}

/// Delete batch response
#[derive(Debug)]
pub struct DeleteBatchResponse {
    pub deleted_count: usize,
    pub failed_count: usize,
}
