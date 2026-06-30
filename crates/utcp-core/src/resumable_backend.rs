//! Resumable invocation state storage backend
//!
//! Supports pluggable backends for storing resumable invocation state:
//! - InMemoryBackend: Fast, ephemeral (lost on gateway restart)
//! - RedisBackend: Persistent, distributed (requires redis feature)
//!
//! Each backend has a unique `backend_id` embedded in JWT session IDs
//! to enable global routing without sticky sessions.

use async_trait::async_trait;
use dashmap::DashMap;
use prost_types::value::Kind;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, warn};

/// Convert prost_types::Value to serde_json::Value
pub fn prost_value_to_json(val: &prost_types::Value) -> JsonValue {
    match &val.kind {
        Some(Kind::NullValue(_)) => JsonValue::Null,
        Some(Kind::NumberValue(n)) => serde_json::json!(n),
        Some(Kind::StringValue(s)) => serde_json::json!(s),
        Some(Kind::BoolValue(b)) => serde_json::json!(b),
        Some(Kind::StructValue(s)) => {
            let mut map = serde_json::Map::new();
            for (k, v) in &s.fields {
                map.insert(k.clone(), prost_value_to_json(v));
            }
            JsonValue::Object(map)
        }
        Some(Kind::ListValue(l)) => {
            let arr: Vec<_> = l.values.iter().map(prost_value_to_json).collect();
            JsonValue::Array(arr)
        }
        None => JsonValue::Null,
    }
}

/// Convert serde_json::Value to prost_types::Value
pub fn json_value_to_prost(val: &JsonValue) -> prost_types::Value {
    let kind = match val {
        JsonValue::Null => Kind::NullValue(0),
        JsonValue::Bool(b) => Kind::BoolValue(*b),
        JsonValue::Number(n) => Kind::NumberValue(n.as_f64().unwrap_or(0.0)),
        JsonValue::String(s) => Kind::StringValue(s.clone()),
        JsonValue::Array(arr) => {
            let values = arr.iter().map(json_value_to_prost).collect();
            Kind::ListValue(prost_types::ListValue { values })
        }
        JsonValue::Object(obj) => {
            let fields = obj
                .iter()
                .map(|(k, v)| (k.clone(), json_value_to_prost(v)))
                .collect();
            Kind::StructValue(prost_types::Struct { fields })
        }
    };

    prost_types::Value { kind: Some(kind) }
}

/// Resumable invocation state
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumableState {
    /// Resume token (format: {base64(jwt_session)}.{resume_id})
    pub resume_token: String,
    /// Session ID from JWT
    pub session_id: String,
    /// Tool name
    pub tool_name: String,
    /// Invocation ID
    pub invocation_id: String,
    /// Original invocation parameters (JSON-serializable)
    pub parameters: HashMap<String, serde_json::Value>,
    /// Partial results from tool (streamed tokens, chunks, etc.)
    pub partial_results: Vec<PartialResult>,
    /// When invocation was deferred (Unix timestamp seconds)
    pub deferred_at: u64,
    /// When state expires (Unix timestamp seconds)
    pub expires_at: u64,
    /// Tool-specific metadata
    pub metadata: HashMap<String, serde_json::Value>,
    /// Optional workflow context snapshot for orchestrator-driven flows
    pub workflow_context: Option<WorkflowContext>,
}

impl ResumableState {
    /// Convert prost parameters to serde_json for storage
    #[allow(clippy::too_many_arguments)]
    pub fn from_prost_params(
        resume_token: String,
        session_id: String,
        tool_name: String,
        invocation_id: String,
        parameters: HashMap<String, prost_types::Value>,
        metadata: HashMap<String, prost_types::Value>,
        deferred_at: u64,
        expires_at: u64,
    ) -> Self {
        Self {
            resume_token,
            session_id,
            tool_name,
            invocation_id,
            parameters: parameters
                .into_iter()
                .map(|(k, v)| (k, prost_value_to_json(&v)))
                .collect(),
            partial_results: vec![],
            deferred_at,
            expires_at,
            metadata: metadata
                .into_iter()
                .map(|(k, v)| (k, prost_value_to_json(&v)))
                .collect(),
            workflow_context: None,
        }
    }

    /// Convert stored serde_json back to prost parameters
    pub fn to_prost_params(&self) -> HashMap<String, prost_types::Value> {
        self.parameters
            .iter()
            .map(|(k, v)| (k.clone(), json_value_to_prost(v)))
            .collect()
    }

    /// Convert stored serde_json metadata back to prost
    pub fn to_prost_metadata(&self) -> HashMap<String, prost_types::Value> {
        self.metadata
            .iter()
            .map(|(k, v)| (k.clone(), json_value_to_prost(v)))
            .collect()
    }
}

/// Partial result from streaming invocation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartialResult {
    pub payload: PartialPayload,
    pub progress: f32,
}

/// Rich workflow context snapshot used by flow/orchestrator integrations
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkflowContext {
    pub workflow_id: Option<String>,
    pub current_step: Option<i32>,
    pub variables: HashMap<String, JsonValue>,
    pub suggested_next_steps: Vec<SuggestedStep>,
    pub execution_history: Vec<StepRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SuggestedStep {
    pub tool: String,
    pub params: HashMap<String, JsonValue>,
    pub description: Option<String>,
    pub confidence: Option<f32>,
    pub condition: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StepRecord {
    pub step: i32,
    pub tool: String,
    pub output: JsonValue,
    pub status: String,
    pub started_at: Option<u64>,
    pub completed_at: Option<u64>,
    pub duration_ms: Option<u32>,
    pub resume_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PartialPayload {
    Tokens(String),
    Chunk(Vec<u8>),
    Delta(HashMap<String, serde_json::Value>),
}

/// Workflow orchestration context

/// Abstract backend trait for resumable state storage
#[async_trait]
pub trait ResumableBackend: Send + Sync {
    /// Unique backend identifier (embedded in JWT session IDs)
    fn backend_id(&self) -> &str;

    /// Park invocation state
    async fn park_state(&self, token: &str, state: ResumableState) -> Result<(), String>;

    /// Fetch invocation state by resume token
    async fn fetch_state(&self, token: &str) -> Result<Option<ResumableState>, String>;

    /// Delete invocation state (after resume or expiration)
    async fn delete_state(&self, token: &str) -> Result<(), String>;

    /// List expired resume tokens for cleanup
    async fn list_expired(&self) -> Result<Vec<String>, String>;
}

/// In-memory backend (ephemeral, fast, good for testing/dev)
pub struct InMemoryBackend {
    backend_id: String,
    states: Arc<DashMap<String, ResumableState>>,
}

impl InMemoryBackend {
    pub fn new(backend_id: impl Into<String>) -> Self {
        Self {
            backend_id: backend_id.into(),
            states: Arc::new(DashMap::new()),
        }
    }

    /// Background sweeper to remove expired states
    pub fn spawn_sweeper(self: Arc<Self>, interval_secs: u64) {
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(tokio::time::Duration::from_secs(interval_secs));
            loop {
                interval.tick().await;
                match self.list_expired().await {
                    Ok(expired) => {
                        for token in expired {
                            if let Err(e) = self.delete_state(&token).await {
                                warn!(token=%token, error=%e, "Failed to delete expired state");
                            } else {
                                debug!(token=%token, "Deleted expired resumable state");
                            }
                        }
                    }
                    Err(e) => warn!(error=%e, "Failed to list expired states"),
                }
            }
        });
    }
}

#[async_trait]
impl ResumableBackend for InMemoryBackend {
    fn backend_id(&self) -> &str {
        &self.backend_id
    }

    async fn park_state(&self, token: &str, state: ResumableState) -> Result<(), String> {
        self.states.insert(token.to_string(), state);
        debug!(token=%token, backend=%self.backend_id, "Parked resumable state");
        Ok(())
    }

    async fn fetch_state(&self, token: &str) -> Result<Option<ResumableState>, String> {
        let state = self.states.get(token).map(|s| s.clone());
        if state.is_some() {
            debug!(token=%token, backend=%self.backend_id, "Fetched resumable state");
        }
        Ok(state)
    }

    async fn delete_state(&self, token: &str) -> Result<(), String> {
        self.states.remove(token);
        debug!(token=%token, backend=%self.backend_id, "Deleted resumable state");
        Ok(())
    }

    async fn list_expired(&self) -> Result<Vec<String>, String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let expired: Vec<String> = self
            .states
            .iter()
            .filter(|entry| entry.value().expires_at < now)
            .map(|entry| entry.key().clone())
            .collect();

        Ok(expired)
    }
}

/// Redis backend (persistent, distributed)
#[cfg(feature = "redis-backend")]
pub struct RedisBackend {
    backend_id: String,
    pool: deadpool_redis::Pool,
    ttl_seconds: u64,
}

#[cfg(feature = "redis-backend")]
impl RedisBackend {
    pub fn new(
        backend_id: impl Into<String>,
        redis_url: &str,
        ttl_seconds: u64,
    ) -> Result<Self, String> {
        let cfg = deadpool_redis::Config::from_url(redis_url);
        let pool = cfg
            .create_pool(Some(deadpool_redis::Runtime::Tokio1))
            .map_err(|e| format!("Failed to create Redis pool: {e}"))?;

        Ok(Self {
            backend_id: backend_id.into(),
            pool,
            ttl_seconds,
        })
    }

    fn state_key(&self, token: &str) -> String {
        format!("utcp:resumable:{token}")
    }

    fn expiry_set_key(&self) -> String {
        "utcp:resumable:expiry".to_string()
    }
}

#[cfg(feature = "redis-backend")]
#[async_trait]
impl ResumableBackend for RedisBackend {
    fn backend_id(&self) -> &str {
        &self.backend_id
    }

    async fn park_state(&self, token: &str, state: ResumableState) -> Result<(), String> {
        use redis::AsyncCommands;

        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|e| format!("Redis connection failed: {e}"))?;

        // Serialize state to JSON (convert prost Values to JSON first)
        let serialized =
            serde_json::to_string(&state).map_err(|e| format!("Failed to serialize state: {e}"))?;

        let key = self.state_key(token);

        // Store with TTL (seconds)
        conn.set_ex::<_, _, ()>(&key, serialized, self.ttl_seconds)
            .await
            .map_err(|e| format!("Redis SET failed: {e}"))?;

        // Add to expiry sorted set (score = expires_at)
        conn.zadd::<_, _, _, ()>(self.expiry_set_key(), token, state.expires_at as f64)
            .await
            .map_err(|e| format!("Redis ZADD failed: {e}"))?;

        debug!(token=%token, backend=%self.backend_id, "Parked resumable state in Redis");
        Ok(())
    }

    async fn fetch_state(&self, token: &str) -> Result<Option<ResumableState>, String> {
        use redis::AsyncCommands;

        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|e| format!("Redis connection failed: {e}"))?;

        let key = self.state_key(token);
        let data: Option<String> = conn
            .get(&key)
            .await
            .map_err(|e| format!("Redis GET failed: {e}"))?;

        match data {
            Some(json) => {
                let state: ResumableState = serde_json::from_str(&json)
                    .map_err(|e| format!("Failed to deserialize state: {e}"))?;
                debug!(token=%token, backend=%self.backend_id, "Fetched resumable state from Redis");
                Ok(Some(state))
            }
            None => Ok(None),
        }
    }

    async fn delete_state(&self, token: &str) -> Result<(), String> {
        use redis::AsyncCommands;

        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|e| format!("Redis connection failed: {e}"))?;

        let key = self.state_key(token);

        // Delete from hash and expiry set
        let _: () = conn
            .del(&key)
            .await
            .map_err(|e| format!("Redis DEL failed: {e}"))?;

        let _: () = conn
            .zrem(self.expiry_set_key(), token)
            .await
            .map_err(|e| format!("Redis ZREM failed: {e}"))?;

        debug!(token=%token, backend=%self.backend_id, "Deleted resumable state from Redis");
        Ok(())
    }

    async fn list_expired(&self) -> Result<Vec<String>, String> {
        use redis::AsyncCommands;

        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|e| format!("Redis connection failed: {e}"))?;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Query sorted set for expired entries (score < now)
        let expired: Vec<String> = conn
            .zrangebyscore(self.expiry_set_key(), 0.0, now as f64)
            .await
            .map_err(|e| format!("Redis ZRANGEBYSCORE failed: {e}"))?;

        Ok(expired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_in_memory_backend() {
        let backend = InMemoryBackend::new("test-backend");
        let token = "test-token-123";

        // Create test state
        let state = ResumableState {
            resume_token: token.to_string(),
            session_id: "session-abc".to_string(),
            tool_name: "test_tool".to_string(),
            invocation_id: "inv-123".to_string(),
            parameters: HashMap::new(),
            partial_results: vec![],
            deferred_at: 1000,
            expires_at: 2000,
            metadata: HashMap::new(),
            workflow_context: None,
        };

        // Park
        backend.park_state(token, state.clone()).await.unwrap();

        // Fetch
        let fetched = backend.fetch_state(token).await.unwrap();
        assert!(fetched.is_some());
        assert_eq!(fetched.unwrap().session_id, "session-abc");

        // Delete
        backend.delete_state(token).await.unwrap();
        let fetched = backend.fetch_state(token).await.unwrap();
        assert!(fetched.is_none());
    }

    #[tokio::test]
    async fn test_list_expired() {
        let backend = InMemoryBackend::new("test-backend");

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Create expired state
        let expired_state = ResumableState {
            resume_token: "expired-token".to_string(),
            session_id: "session-1".to_string(),
            tool_name: "test_tool".to_string(),
            invocation_id: "inv-1".to_string(),
            parameters: HashMap::new(),
            partial_results: vec![],
            deferred_at: now - 1000,
            expires_at: now - 100, // Expired
            metadata: HashMap::new(),
            workflow_context: None,
        };

        // Create active state
        let active_state = ResumableState {
            resume_token: "active-token".to_string(),
            session_id: "session-2".to_string(),
            tool_name: "test_tool".to_string(),
            invocation_id: "inv-2".to_string(),
            parameters: HashMap::new(),
            partial_results: vec![],
            deferred_at: now,
            expires_at: now + 1000, // Not expired
            metadata: HashMap::new(),
            workflow_context: None,
        };

        backend
            .park_state("expired-token", expired_state)
            .await
            .unwrap();
        backend
            .park_state("active-token", active_state)
            .await
            .unwrap();

        // List expired
        let expired = backend.list_expired().await.unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0], "expired-token");
    }
}
