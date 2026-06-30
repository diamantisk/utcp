use crate::error::{FlowError, FlowResult};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

// Redis backend imports
use redis::{aio::ConnectionManager, AsyncCommands};

// PostgreSQL backend imports
use deadpool_postgres::{Config as PgConfig, Manager, ManagerConfig, Pool, RecyclingMethod};
use tokio_postgres::NoTls;
use tracing::{debug, error, info, warn};

/// Resumable backend trait for storing deferred flow state
#[async_trait::async_trait]
pub trait ResumableBackend: Send + Sync {
    async fn store_deferred_state(&self, state: DeferredState) -> FlowResult<String>;
    async fn get_deferred_state(&self, token: &str) -> FlowResult<DeferredState>;
    async fn remove_deferred_state(&self, token: &str) -> FlowResult<()>;
}

/// Deferred flow state
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeferredState {
    pub token: String,
    pub flow_name: String,
    pub session_id: String,
    pub reason: String,
    pub context: serde_json::Value,
    pub created_at: u64,
    pub expires_at: u64,
    pub scope: Option<String>,
}

/// In-memory resumable backend (default)
pub struct InMemoryResumableBackend {
    states: Arc<DashMap<String, DeferredState>>,
}

impl InMemoryResumableBackend {
    pub fn new() -> Self {
        Self {
            states: Arc::new(DashMap::new()),
        }
    }

    /// Sweep expired states (call periodically)
    pub fn sweep_expired(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        self.states.retain(|_, state| state.expires_at > now);
    }
}

impl Default for InMemoryResumableBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl ResumableBackend for InMemoryResumableBackend {
    async fn store_deferred_state(&self, state: DeferredState) -> FlowResult<String> {
        let token = state.token.clone();
        self.states.insert(token.clone(), state);
        Ok(token)
    }

    async fn get_deferred_state(&self, token: &str) -> FlowResult<DeferredState> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let state = self
            .states
            .get(token)
            .ok_or(FlowError::InvalidResumeToken)?
            .clone();

        // Check expiration
        if state.expires_at < now {
            self.states.remove(token);
            return Err(FlowError::InvalidResumeToken);
        }

        Ok(state)
    }

    async fn remove_deferred_state(&self, token: &str) -> FlowResult<()> {
        self.states.remove(token);
        Ok(())
    }
}

/// Generate a unique resume token
pub fn generate_resume_token() -> String {
    format!("resume_{}", Uuid::new_v4())
}

/// Create a deferred state with TTL
pub fn create_deferred_state(
    flow_name: String,
    session_id: String,
    reason: String,
    context: serde_json::Value,
    ttl_seconds: u64,
    scope: Option<String>,
) -> DeferredState {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    DeferredState {
        token: generate_resume_token(),
        flow_name,
        session_id,
        reason,
        context,
        created_at: now,
        expires_at: now + ttl_seconds,
        scope,
    }
}

// ====================
// Redis Backend
// ====================

/// Redis-backed resumable backend (fast, ephemeral storage)
pub struct RedisResumableBackend {
    connection: Arc<tokio::sync::Mutex<ConnectionManager>>,
    key_prefix: String,
}

impl RedisResumableBackend {
    /// Create a new Redis backend
    pub async fn new(redis_url: &str) -> FlowResult<Self> {
        let client = redis::Client::open(redis_url)
            .map_err(|e| FlowError::StorageError(format!("Redis connection failed: {}", e)))?;

        let connection = ConnectionManager::new(client)
            .await
            .map_err(|e| FlowError::StorageError(format!("Redis manager failed: {}", e)))?;

        info!("Redis resumable backend connected: {}", redis_url);

        Ok(Self {
            connection: Arc::new(tokio::sync::Mutex::new(connection)),
            key_prefix: "utcp:deferred:".to_string(),
        })
    }

    /// Get Redis key for a token
    fn get_key(&self, token: &str) -> String {
        format!("{}{}", self.key_prefix, token)
    }
}

#[async_trait::async_trait]
impl ResumableBackend for RedisResumableBackend {
    async fn store_deferred_state(&self, state: DeferredState) -> FlowResult<String> {
        let token = state.token.clone();
        let key = self.get_key(&token);

        // Serialize state to JSON
        let json = serde_json::to_string(&state)
            .map_err(|e| FlowError::StorageError(format!("Failed to serialize state: {}", e)))?;

        // Calculate TTL in seconds
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let ttl_secs = state.expires_at.saturating_sub(now);

        // Store in Redis with TTL
        let mut conn = self.connection.lock().await;
        conn.set_ex::<_, _, ()>(&key, json, ttl_secs as u64)
            .await
            .map_err(|e| FlowError::StorageError(format!("Redis SET failed: {}", e)))?;

        debug!(
            "Stored deferred state in Redis: {} (TTL: {}s)",
            token, ttl_secs
        );
        Ok(token)
    }

    async fn get_deferred_state(&self, token: &str) -> FlowResult<DeferredState> {
        let key = self.get_key(token);

        let mut conn = self.connection.lock().await;
        let json: Option<String> = conn
            .get(&key)
            .await
            .map_err(|e| FlowError::StorageError(format!("Redis GET failed: {}", e)))?;

        let json = json.ok_or(FlowError::InvalidResumeToken)?;

        let state: DeferredState = serde_json::from_str(&json)
            .map_err(|e| FlowError::StorageError(format!("Failed to deserialize state: {}", e)))?;

        // Double-check expiration (Redis TTL should handle this, but be safe)
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        if state.expires_at < now {
            warn!("Retrieved expired state from Redis: {}", token);
            return Err(FlowError::InvalidResumeToken);
        }

        debug!("Retrieved deferred state from Redis: {}", token);
        Ok(state)
    }

    async fn remove_deferred_state(&self, token: &str) -> FlowResult<()> {
        let key = self.get_key(token);

        let mut conn = self.connection.lock().await;
        conn.del::<_, ()>(&key)
            .await
            .map_err(|e| FlowError::StorageError(format!("Redis DEL failed: {}", e)))?;

        debug!("Removed deferred state from Redis: {}", token);
        Ok(())
    }
}

// ====================
// PostgreSQL Backend
// ====================

/// PostgreSQL-backed resumable backend (durable, long-term storage)
pub struct PostgresResumableBackend {
    pool: Pool,
}

impl PostgresResumableBackend {
    /// Create a new PostgreSQL backend
    pub async fn new(postgres_url: &str) -> FlowResult<Self> {
        let config: tokio_postgres::Config = postgres_url
            .parse()
            .map_err(|e| FlowError::StorageError(format!("Invalid Postgres URL: {}", e)))?;

        let mut pg_config = PgConfig::new();
        pg_config.host = config.get_hosts().first().and_then(|h| match h {
            tokio_postgres::config::Host::Tcp(s) => Some(s.clone()),
            _ => None,
        });
        pg_config.port = config.get_ports().first().copied();
        pg_config.user = config.get_user().map(|s| s.to_string());
        pg_config.password = config
            .get_password()
            .map(|p| String::from_utf8_lossy(p).to_string());
        pg_config.dbname = config.get_dbname().map(|s| s.to_string());

        pg_config.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });

        let pool = pg_config.create_pool(None, NoTls).map_err(|e| {
            FlowError::StorageError(format!("Postgres pool creation failed: {}", e))
        })?;

        info!("PostgreSQL resumable backend connected");

        // Create table if not exists
        let client = pool.get().await.map_err(|e| {
            FlowError::StorageError(format!("Failed to get pool connection: {}", e))
        })?;

        client
            .execute(
                "CREATE TABLE IF NOT EXISTS deferred_flows (
                    token TEXT PRIMARY KEY,
                    flow_name TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    context JSONB NOT NULL,
                    created_at BIGINT NOT NULL,
                    expires_at BIGINT NOT NULL,
                    scope TEXT
                )",
                &[],
            )
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to create table: {}", e)))?;

        // Create indexes
        client
            .execute(
                "CREATE INDEX IF NOT EXISTS idx_deferred_flows_expires_at ON deferred_flows (expires_at)",
                &[],
            )
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to create index: {}", e)))?;

        client
            .execute(
                "CREATE INDEX IF NOT EXISTS idx_deferred_flows_session_id ON deferred_flows (session_id)",
                &[],
            )
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to create index: {}", e)))?;

        info!("PostgreSQL deferred_flows table ready");

        Ok(Self { pool })
    }

    /// Cleanup expired states (call periodically)
    pub async fn sweep_expired(&self) -> FlowResult<u64> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let client = self.pool.get().await.map_err(|e| {
            FlowError::StorageError(format!("Failed to get pool connection: {}", e))
        })?;

        let rows = client
            .execute("DELETE FROM deferred_flows WHERE expires_at < $1", &[&now])
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to sweep expired: {}", e)))?;

        if rows > 0 {
            info!("Swept {} expired deferred flows from PostgreSQL", rows);
        }

        Ok(rows)
    }
}

#[async_trait::async_trait]
impl ResumableBackend for PostgresResumableBackend {
    async fn store_deferred_state(&self, state: DeferredState) -> FlowResult<String> {
        let token = state.token.clone();

        let client = self.pool.get().await.map_err(|e| {
            FlowError::StorageError(format!("Failed to get pool connection: {}", e))
        })?;

        client
            .execute(
                "INSERT INTO deferred_flows (token, flow_name, session_id, reason, context, created_at, expires_at, scope)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (token) DO UPDATE SET
                    flow_name = EXCLUDED.flow_name,
                    session_id = EXCLUDED.session_id,
                    reason = EXCLUDED.reason,
                    context = EXCLUDED.context,
                    created_at = EXCLUDED.created_at,
                    expires_at = EXCLUDED.expires_at,
                    scope = EXCLUDED.scope",
                &[
                    &state.token,
                    &state.flow_name,
                    &state.session_id,
                    &state.reason,
                    &state.context,
                    &(state.created_at as i64),
                    &(state.expires_at as i64),
                    &state.scope,
                ],
            )
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to insert state: {}", e)))?;

        debug!("Stored deferred state in PostgreSQL: {}", token);
        Ok(token)
    }

    async fn get_deferred_state(&self, token: &str) -> FlowResult<DeferredState> {
        let client = self.pool.get().await.map_err(|e| {
            FlowError::StorageError(format!("Failed to get pool connection: {}", e))
        })?;

        let row = client
            .query_opt(
                "SELECT token, flow_name, session_id, reason, context, created_at, expires_at, scope
                 FROM deferred_flows
                 WHERE token = $1",
                &[&token],
            )
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to query state: {}", e)))?
            .ok_or(FlowError::InvalidResumeToken)?;

        let state = DeferredState {
            token: row.get(0),
            flow_name: row.get(1),
            session_id: row.get(2),
            reason: row.get(3),
            context: row.get(4),
            created_at: row.get::<_, i64>(5) as u64,
            expires_at: row.get::<_, i64>(6) as u64,
            scope: row.get(7),
        };

        // Check expiration
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        if state.expires_at < now {
            warn!("Retrieved expired state from PostgreSQL: {}", token);
            return Err(FlowError::InvalidResumeToken);
        }

        debug!("Retrieved deferred state from PostgreSQL: {}", token);
        Ok(state)
    }

    async fn remove_deferred_state(&self, token: &str) -> FlowResult<()> {
        let client = self.pool.get().await.map_err(|e| {
            FlowError::StorageError(format!("Failed to get pool connection: {}", e))
        })?;

        client
            .execute("DELETE FROM deferred_flows WHERE token = $1", &[&token])
            .await
            .map_err(|e| FlowError::StorageError(format!("Failed to delete state: {}", e)))?;

        debug!("Removed deferred state from PostgreSQL: {}", token);
        Ok(())
    }
}

// ====================
// StateStore - Dual Strategy Coordinator
// ====================

/// Coordinated storage strategy using Redis (hot) + PostgreSQL (cold)
pub struct StateStore {
    redis: Arc<RedisResumableBackend>,
    postgres: Arc<PostgresResumableBackend>,
    hot_ttl_seconds: u64, // Flows stored in Redis only (default: 3600 = 1 hour)
}

impl StateStore {
    pub async fn new(redis_url: &str, postgres_url: &str) -> FlowResult<Self> {
        let redis = Arc::new(RedisResumableBackend::new(redis_url).await?);
        let postgres = Arc::new(PostgresResumableBackend::new(postgres_url).await?);

        info!("StateStore initialized with Redis + PostgreSQL backends");

        Ok(Self {
            redis,
            postgres,
            hot_ttl_seconds: 3600, // 1 hour
        })
    }

    /// Start background task to migrate old Redis entries to Postgres
    pub fn start_migration_task(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(300)); // Every 5 minutes

            loop {
                interval.tick().await;

                // Sweep expired entries from Postgres
                if let Err(e) = self.postgres.sweep_expired().await {
                    error!("Failed to sweep expired Postgres entries: {}", e);
                }
            }
        });

        info!("StateStore migration task started");
    }
}

#[async_trait::async_trait]
impl ResumableBackend for StateStore {
    async fn store_deferred_state(&self, state: DeferredState) -> FlowResult<String> {
        let token = state.token.clone();
        let ttl = state.expires_at - state.created_at;

        // Store in both backends for durability
        // Redis for fast access, Postgres for durability
        let redis_result = self.redis.store_deferred_state(state.clone()).await;
        let postgres_result = self.postgres.store_deferred_state(state).await;

        // If either fails, log warning but don't fail the operation
        if let Err(e) = &redis_result {
            warn!("Failed to store in Redis: {}", e);
        }
        if let Err(e) = &postgres_result {
            warn!("Failed to store in Postgres: {}", e);
        }

        // Require at least one successful write
        redis_result.or(postgres_result)?;

        debug!(
            "Stored deferred state in StateStore: {} (TTL: {}s)",
            token, ttl
        );
        Ok(token)
    }

    async fn get_deferred_state(&self, token: &str) -> FlowResult<DeferredState> {
        // Try Redis first (fast path)
        match self.redis.get_deferred_state(token).await {
            Ok(state) => {
                debug!("StateStore: Retrieved from Redis (hot): {}", token);
                return Ok(state);
            }
            Err(FlowError::InvalidResumeToken) => {
                // Not in Redis, try Postgres
            }
            Err(e) => {
                warn!("Redis get failed, falling back to Postgres: {}", e);
            }
        }

        // Fall back to Postgres (cold path)
        match self.postgres.get_deferred_state(token).await {
            Ok(state) => {
                debug!("StateStore: Retrieved from Postgres (cold): {}", token);

                // Optionally warm up Redis cache
                let _ = self.redis.store_deferred_state(state.clone()).await;

                Ok(state)
            }
            Err(e) => {
                debug!("StateStore: Token not found in either backend: {}", token);
                Err(e)
            }
        }
    }

    async fn remove_deferred_state(&self, token: &str) -> FlowResult<()> {
        // Remove from both backends
        let _ = self.redis.remove_deferred_state(token).await;
        let _ = self.postgres.remove_deferred_state(token).await;

        debug!("Removed deferred state from StateStore: {}", token);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_store_and_retrieve() {
        let backend = InMemoryResumableBackend::new();

        let state = create_deferred_state(
            "test_flow".to_string(),
            "session_123".to_string(),
            "waiting for approval".to_string(),
            serde_json::json!({"key": "value"}),
            3600,
            None,
        );

        let token = state.token.clone();
        backend.store_deferred_state(state.clone()).await.unwrap();

        let retrieved = backend.get_deferred_state(&token).await.unwrap();
        assert_eq!(retrieved.flow_name, "test_flow");
        assert_eq!(retrieved.session_id, "session_123");
    }

    #[tokio::test]
    async fn test_expired_token() {
        let backend = InMemoryResumableBackend::new();

        let mut state = create_deferred_state(
            "test_flow".to_string(),
            "session_123".to_string(),
            "waiting".to_string(),
            serde_json::json!({}),
            1, // 1 second TTL
            None,
        );

        // Set expiration to past
        state.expires_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            - 10;

        let token = state.token.clone();
        backend.store_deferred_state(state).await.unwrap();

        let result = backend.get_deferred_state(&token).await;
        assert!(matches!(result, Err(FlowError::InvalidResumeToken)));
    }

    #[tokio::test]
    async fn test_remove_state() {
        let backend = InMemoryResumableBackend::new();

        let state = create_deferred_state(
            "test_flow".to_string(),
            "session_123".to_string(),
            "waiting".to_string(),
            serde_json::json!({}),
            3600,
            None,
        );

        let token = state.token.clone();
        backend.store_deferred_state(state).await.unwrap();

        backend.remove_deferred_state(&token).await.unwrap();

        let result = backend.get_deferred_state(&token).await;
        assert!(matches!(result, Err(FlowError::InvalidResumeToken)));
    }
}
