use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;
use uuid::Uuid;

#[cfg(feature = "postgres-backend")]
use pgvector::Vector;

pub type EventId = Uuid; // UUID v7 preferred where available
pub type SummaryVersion = u32;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Role {
    User,
    Assistant,
    System,
    Tool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum SummaryMode {
    General,
    ActionItems,
    Technical,
    Keypoints,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct EventMetadata {
    pub tags: Vec<String>,
    pub trace_id: Option<String>,
    pub tool_name: Option<String>,
    pub parent_event: Option<EventId>,
    pub custom: HashMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextEvent {
    pub id: EventId,
    pub tenant_id: String,
    pub session_id: String,
    pub seq: u64,
    pub timestamp: i64, // Unix millis
    pub role: Role,
    pub content: String,
    pub tokens: u32,
    pub embedding: Option<Vec<f32>>, // 384-dim expected by default

    // NEW: Track which embedding model generated this embedding
    // Format: "provider:model_name" (e.g., "fastembed:all-MiniLM-L6-v2")
    // This is CRITICAL for search compatibility - embeddings from different
    // models cannot be meaningfully compared!
    pub embedding_model: Option<String>,

    // NEW: Model version for tracking updates (e.g., "v1", "v2")
    // Useful when a model is fine-tuned or updated
    pub embedding_version: Option<String>,

    pub meta: EventMetadata,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContextSummary {
    pub version: SummaryVersion,
    pub tenant_id: String,
    pub session_id: String,
    pub text: String,
    pub keypoints: Vec<String>,
    pub estimated_tokens: u32,
    pub last_event_seq: u64,
    pub mode: SummaryMode,
    pub created_at: i64,
    pub embedding: Vec<f32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SearchResult {
    pub event: ContextEvent,
    pub similarity: f32,
    pub rank: usize,
    pub snippet: String,
    pub hybrid_score: Option<f32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum EventRange {
    All,
    Since(u64),
    Last(usize),
    TimeRange { start: i64, end: i64 },
}

#[derive(Debug, Error)]
pub enum ContextError {
    #[error("backend error: {0}")]
    Backend(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("validation failed: {0}")]
    Validation(String),
}

#[async_trait]
pub trait ContextBackend: Send + Sync {
    async fn append_event(&self, event: ContextEvent) -> Result<EventId, ContextError>;

    async fn fetch_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        range: EventRange,
    ) -> Result<Vec<ContextEvent>, ContextError>;

    async fn search_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        query_embedding: Vec<f32>,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError>;

    async fn store_summary(&self, summary: ContextSummary) -> Result<SummaryVersion, ContextError>;

    async fn fetch_summary(
        &self,
        tenant_id: &str,
        session_id: &str,
        version: Option<u32>,
    ) -> Result<Option<ContextSummary>, ContextError>;

    async fn batch_embed(
        &self,
        items: Vec<(EventId, Vec<f32>)>,
    ) -> Result<Vec<(EventId, Vec<f32>)>, ContextError>;

    /// Update an event's embedding after async generation
    async fn update_event_embedding(
        &self,
        event_id: EventId,
        embedding: Vec<f32>,
        model_used: String,
    ) -> Result<(), ContextError>;

    async fn prune_session(
        &self,
        tenant_id: &str,
        session_id: &str,
        keep_last: usize,
    ) -> Result<usize, ContextError>;
}

// --------------------- In-memory backend (dev/test) ---------------------

#[derive(Default)]
pub struct InMemoryContextBackend {
    // (tenant, session) -> events (ascending by seq)
    events: Arc<DashMap<(String, String), Vec<ContextEvent>>>,
    // (tenant, session) -> latest summary
    summaries: Arc<DashMap<(String, String), ContextSummary>>,
    // (tenant, session) -> next seq
    seqs: Arc<DashMap<(String, String), u64>>,
    // embeddings map keyed by event id
    embeds: Arc<DashMap<EventId, Vec<f32>>>,
    // lock for pruning/append ordering when needed
    guard: Arc<RwLock<()>>,
}

// --------------------- PostgreSQL backend (production) ---------------------

#[cfg(feature = "postgres-backend")]
pub struct PostgresContextBackend {
    pool: sqlx::PgPool,
    // Cache for sequence numbers
    seq_cache: Arc<DashMap<(String, String), u64>>,
}

#[cfg(feature = "postgres-backend")]
impl PostgresContextBackend {
    pub async fn new(connection_string: &str) -> Result<Self, ContextError> {
        use sqlx::postgres::PgPoolOptions;

        let pool = PgPoolOptions::new()
            .max_connections(20)
            .connect(connection_string)
            .await
            .map_err(|e| {
                ContextError::Backend(format!("Failed to connect to PostgreSQL: {}", e))
            })?;

        // Run migrations/initialize tables
        Self::init_tables(&pool).await?;

        Ok(Self {
            pool,
            seq_cache: Arc::new(DashMap::new()),
        })
    }

    async fn init_tables(pool: &sqlx::PgPool) -> Result<(), ContextError> {
        // Enable pgvector extension
        sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
            .execute(pool)
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to enable pgvector: {}", e)))?;

        // Create context_events table with vector index
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS context_events (
                id UUID PRIMARY KEY,
                tenant_id VARCHAR(255) NOT NULL,
                session_id VARCHAR(255) NOT NULL,
                seq BIGINT NOT NULL,
                timestamp BIGINT NOT NULL,
                role VARCHAR(20) NOT NULL,
                content TEXT NOT NULL,
                tokens INTEGER NOT NULL,
                embedding vector(384),
                embedding_model VARCHAR(255),
                embedding_version VARCHAR(50),
                metadata JSONB DEFAULT '{}',
                UNIQUE(tenant_id, session_id, seq)
            )
        "#,
        )
        .execute(pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to create events table: {}", e)))?;

        // Create indexes
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_events_session ON context_events(tenant_id, session_id, seq DESC)")
            .execute(pool)
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to create session index: {}", e)))?;

        sqlx::query("CREATE INDEX IF NOT EXISTS idx_events_timestamp ON context_events(timestamp)")
            .execute(pool)
            .await
            .map_err(|e| {
                ContextError::Backend(format!("Failed to create timestamp index: {}", e))
            })?;

        // Create HNSW vector index for semantic search
        sqlx::query(
            r#"
            CREATE INDEX IF NOT EXISTS idx_events_embedding
            ON context_events
            USING hnsw (embedding vector_cosine_ops)
            WITH (m = 16, ef_construction = 200)
        "#,
        )
        .execute(pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to create vector index: {}", e)))?;

        // Create context_summaries table
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS context_summaries (
                tenant_id VARCHAR(255) NOT NULL,
                session_id VARCHAR(255) NOT NULL,
                version INTEGER NOT NULL,
                text TEXT NOT NULL,
                keypoints JSONB DEFAULT '[]',
                estimated_tokens INTEGER NOT NULL,
                last_event_seq BIGINT NOT NULL,
                mode VARCHAR(20) NOT NULL,
                created_at BIGINT NOT NULL,
                embedding vector(384),
                PRIMARY KEY (tenant_id, session_id, version)
            )
        "#,
        )
        .execute(pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to create summaries table: {}", e)))?;

        Ok(())
    }

    fn key(tenant: &str, session: &str) -> (String, String) {
        (tenant.to_string(), session.to_string())
    }

    async fn get_next_seq(&self, tenant_id: &str, session_id: &str) -> Result<u64, ContextError> {
        let key = Self::key(tenant_id, session_id);

        // Try cache first
        if let Some(seq) = self.seq_cache.get(&key) {
            let next_seq = *seq + 1;
            self.seq_cache.insert(key, next_seq);
            return Ok(next_seq);
        }

        // Query database for max sequence
        let max_seq: Option<i64> = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) FROM context_events WHERE tenant_id = $1 AND session_id = $2"
        )
        .bind(tenant_id)
        .bind(session_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to get next sequence: {}", e)))?;

        let next_seq = (max_seq.unwrap_or(0) + 1) as u64;
        self.seq_cache.insert(key, next_seq);
        Ok(next_seq)
    }
}

#[cfg(feature = "postgres-backend")]
#[async_trait]
impl ContextBackend for PostgresContextBackend {
    async fn append_event(&self, mut event: ContextEvent) -> Result<EventId, ContextError> {
        let event_id = event.id;
        let seq = self
            .get_next_seq(&event.tenant_id, &event.session_id)
            .await?;
        event.seq = seq;

        let metadata_json = serde_json::to_value(&event.meta)
            .map_err(|e| ContextError::Backend(format!("Failed to serialize metadata: {}", e)))?;

        sqlx::query(r#"
            INSERT INTO context_events
            (id, tenant_id, session_id, seq, timestamp, role, content, tokens, embedding, embedding_model, embedding_version, metadata)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        "#)
        .bind(event_id)
        .bind(&event.tenant_id)
        .bind(&event.session_id)
        .bind(seq as i64)
        .bind(event.timestamp)
        .bind(format!("{:?}", event.role))
        .bind(&event.content)
        .bind(event.tokens as i32)
        .bind(&event.embedding)
        .bind(&event.embedding_model)
        .bind(&event.embedding_version)
        .bind(metadata_json)
        .execute(&self.pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to insert event: {}", e)))?;

        Ok(event_id)
    }

    async fn fetch_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        range: EventRange,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        let rows = match &range {
            EventRange::All => {
                sqlx::query_as::<_, EventRow>(
                    r#"
                    SELECT id, tenant_id, session_id, seq, timestamp, role, content, tokens,
                           embedding, embedding_model, embedding_version, metadata
                    FROM context_events
                    WHERE tenant_id = $1 AND session_id = $2
                    ORDER BY seq ASC
                "#,
                )
                .bind(tenant_id)
                .bind(session_id)
                .fetch_all(&self.pool)
                .await
            }
            EventRange::Since(since_seq) => {
                sqlx::query_as::<_, EventRow>(
                    r#"
                    SELECT id, tenant_id, session_id, seq, timestamp, role, content, tokens,
                           embedding, embedding_model, embedding_version, metadata
                    FROM context_events
                    WHERE tenant_id = $1 AND session_id = $2 AND seq >= $3
                    ORDER BY seq ASC
                "#,
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(*since_seq as i64)
                .fetch_all(&self.pool)
                .await
            }
            EventRange::Last(n) => {
                sqlx::query_as::<_, EventRow>(
                    r#"
                    SELECT id, tenant_id, session_id, seq, timestamp, role, content, tokens,
                           embedding, embedding_model, embedding_version, metadata
                    FROM context_events
                    WHERE tenant_id = $1 AND session_id = $2
                    ORDER BY seq DESC
                    LIMIT $3
                "#,
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(*n as i64)
                .fetch_all(&self.pool)
                .await
            }
            EventRange::TimeRange { start, end } => {
                sqlx::query_as::<_, EventRow>(
                    r#"
                    SELECT id, tenant_id, session_id, seq, timestamp, role, content, tokens,
                           embedding, embedding_model, embedding_version, metadata
                    FROM context_events
                    WHERE tenant_id = $1 AND session_id = $2 AND timestamp BETWEEN $3 AND $4
                    ORDER BY seq ASC
                "#,
                )
                .bind(tenant_id)
                .bind(session_id)
                .bind(*start)
                .bind(*end)
                .fetch_all(&self.pool)
                .await
            }
        }
        .map_err(|e| ContextError::Backend(format!("Failed to fetch events: {}", e)))?;

        let mut events: Vec<ContextEvent> = rows.into_iter().map(|row| row.into()).collect();

        // Reverse if we used "Last" query since we ordered DESC
        if matches!(range, EventRange::Last(_)) {
            events.reverse();
        }

        Ok(events)
    }

    async fn search_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        query_embedding: Vec<f32>,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError> {
        let query_vector = Vector::from(query_embedding);

        let rows = sqlx::query_as::<_, SearchRow>(
            r#"
            SELECT id, tenant_id, session_id, seq, timestamp, role, content, tokens,
                   embedding, embedding_model, embedding_version, metadata,
                   1 - (embedding <=> $1::vector) as similarity
            FROM context_events
            WHERE tenant_id = $2 AND session_id = $3
              AND 1 - (embedding <=> $1::vector) >= $4
            ORDER BY similarity DESC
            LIMIT $5
        "#,
        )
        .bind(query_vector)
        .bind(tenant_id)
        .bind(session_id)
        .bind(threshold)
        .bind(top_k as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to search events: {}", e)))?;

        let mut results = Vec::new();
        for (rank, row) in rows.into_iter().enumerate() {
            let snippet = {
                let content = &row.content;
                if content.len() > 200 {
                    content[..200].to_string()
                } else {
                    content.clone()
                }
            };
            let similarity = row.similarity.map(|s| s as f32).unwrap_or(0.0);
            let event = row.into();

            results.push(SearchResult {
                event,
                similarity,
                rank: rank + 1,
                snippet,
                hybrid_score: None,
            });
        }

        Ok(results)
    }

    async fn store_summary(&self, summary: ContextSummary) -> Result<SummaryVersion, ContextError> {
        let keypoints_json = serde_json::to_value(&summary.keypoints)
            .map_err(|e| ContextError::Backend(format!("Failed to serialize keypoints: {}", e)))?;

        sqlx::query(r#"
            INSERT INTO context_summaries
            (tenant_id, session_id, version, text, keypoints, estimated_tokens, last_event_seq, mode, created_at, embedding)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (tenant_id, session_id, version)
            DO UPDATE SET text = EXCLUDED.text, keypoints = EXCLUDED.keypoints
        "#)
        .bind(&summary.tenant_id)
        .bind(&summary.session_id)
        .bind(summary.version as i32)
        .bind(&summary.text)
        .bind(keypoints_json)
        .bind(summary.estimated_tokens as i32)
        .bind(summary.last_event_seq as i64)
        .bind(format!("{:?}", summary.mode))
        .bind(summary.created_at)
        .bind(&summary.embedding)
        .execute(&self.pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to store summary: {}", e)))?;

        Ok(summary.version)
    }

    async fn fetch_summary(
        &self,
        tenant_id: &str,
        session_id: &str,
        version: Option<u32>,
    ) -> Result<Option<ContextSummary>, ContextError> {
        let row = if let Some(v) = version {
            sqlx::query_as::<_, SummaryRow>(
                r#"
                SELECT tenant_id, session_id, version, text, keypoints,
                       estimated_tokens, last_event_seq, mode, created_at, embedding
                FROM context_summaries
                WHERE tenant_id = $1 AND session_id = $2 AND version = $3
            "#,
            )
            .bind(tenant_id)
            .bind(session_id)
            .bind(v as i32)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to fetch summary: {}", e)))?
        } else {
            sqlx::query_as::<_, SummaryRow>(
                r#"
                SELECT tenant_id, session_id, version, text, keypoints,
                       estimated_tokens, last_event_seq, mode, created_at, embedding
                FROM context_summaries
                WHERE tenant_id = $1 AND session_id = $2
                ORDER BY version DESC
                LIMIT 1
            "#,
            )
            .bind(tenant_id)
            .bind(session_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to fetch summary: {}", e)))?
        };

        Ok(row.map(|r| r.into()))
    }

    async fn batch_embed(
        &self,
        items: Vec<(EventId, Vec<f32>)>,
    ) -> Result<Vec<(EventId, Vec<f32>)>, ContextError> {
        // Update embeddings in batch
        for (id, embedding) in &items {
            sqlx::query("UPDATE context_events SET embedding = $1 WHERE id = $2")
                .bind(embedding)
                .bind(*id)
                .execute(&self.pool)
                .await
                .map_err(|e| ContextError::Backend(format!("Failed to update embedding: {}", e)))?;
        }
        Ok(items)
    }

    async fn update_event_embedding(
        &self,
        event_id: EventId,
        embedding: Vec<f32>,
        model_used: String,
    ) -> Result<(), ContextError> {
        sqlx::query("UPDATE context_events SET embedding = $1, embedding_model = $2, embedding_version = $3 WHERE id = $4")
            .bind(&embedding)
            .bind(&model_used)
            .bind("v1") // Version tracking
            .bind(event_id)
            .execute(&self.pool)
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to update event embedding: {}", e)))?;

        Ok(())
    }

    async fn prune_session(
        &self,
        tenant_id: &str,
        session_id: &str,
        keep_last: usize,
    ) -> Result<usize, ContextError> {
        let result = sqlx::query(
            r#"
            DELETE FROM context_events
             WHERE id NOT IN (
                 SELECT id FROM context_events
                 WHERE tenant_id = $1 AND session_id = $2
                 ORDER BY seq DESC
                 LIMIT $3
             ) AND tenant_id = $1 AND session_id = $2
            "#,
        )
        .bind(tenant_id)
        .bind(session_id)
        .bind(keep_last as i64)
        .execute(&self.pool)
        .await
        .map_err(|e| ContextError::Backend(format!("Failed to prune session: {}", e)))?;

        Ok(result.rows_affected() as usize)
    }
}

// Helper structs for database rows
#[cfg(feature = "postgres-backend")]
#[derive(sqlx::FromRow)]
struct EventRow {
    id: uuid::Uuid,
    tenant_id: String,
    session_id: String,
    seq: i64,
    timestamp: i64,
    role: String,
    content: String,
    tokens: i32,
    embedding: Option<Vector>,
    embedding_model: Option<String>,
    embedding_version: Option<String>,
    metadata: serde_json::Value,
}

#[cfg(feature = "postgres-backend")]
impl From<EventRow> for ContextEvent {
    fn from(row: EventRow) -> Self {
        Self {
            id: row.id,
            tenant_id: row.tenant_id,
            session_id: row.session_id,
            seq: row.seq as u64,
            timestamp: row.timestamp,
            role: match row.role.as_str() {
                "User" => Role::User,
                "Assistant" => Role::Assistant,
                "System" => Role::System,
                "Tool" => Role::Tool,
                _ => Role::User,
            },
            content: row.content,
            tokens: row.tokens as u32,
            embedding: row.embedding.map(|v| v.to_vec()),
            embedding_model: row.embedding_model,
            embedding_version: row.embedding_version,
            meta: serde_json::from_value(row.metadata).unwrap_or_default(),
        }
    }
}

#[cfg(feature = "postgres-backend")]
#[derive(sqlx::FromRow)]
struct SearchRow {
    id: uuid::Uuid,
    tenant_id: String,
    session_id: String,
    seq: i64,
    timestamp: i64,
    role: String,
    content: String,
    tokens: i32,
    embedding: Option<Vector>,
    embedding_model: Option<String>,
    embedding_version: Option<String>,
    metadata: serde_json::Value,
    similarity: Option<f64>,
}

#[cfg(feature = "postgres-backend")]
impl From<SearchRow> for ContextEvent {
    fn from(row: SearchRow) -> Self {
        Self {
            id: row.id,
            tenant_id: row.tenant_id,
            session_id: row.session_id,
            seq: row.seq as u64,
            timestamp: row.timestamp,
            role: match row.role.as_str() {
                "User" => Role::User,
                "Assistant" => Role::Assistant,
                "System" => Role::System,
                "Tool" => Role::Tool,
                _ => Role::User,
            },
            content: row.content,
            tokens: row.tokens as u32,
            embedding: row.embedding.map(|v| v.to_vec()),
            embedding_model: row.embedding_model,
            embedding_version: row.embedding_version,
            meta: serde_json::from_value(row.metadata).unwrap_or_default(),
        }
    }
}

#[cfg(feature = "postgres-backend")]
#[derive(sqlx::FromRow)]
struct SummaryRow {
    tenant_id: String,
    session_id: String,
    version: i32,
    text: String,
    keypoints: serde_json::Value,
    estimated_tokens: i32,
    last_event_seq: i64,
    mode: String,
    created_at: i64,
    embedding: Option<Vector>,
}

#[cfg(feature = "postgres-backend")]
impl From<SummaryRow> for ContextSummary {
    fn from(row: SummaryRow) -> Self {
        Self {
            version: row.version as u32,
            tenant_id: row.tenant_id,
            session_id: row.session_id,
            text: row.text,
            keypoints: serde_json::from_value(row.keypoints).unwrap_or_default(),
            estimated_tokens: row.estimated_tokens as u32,
            last_event_seq: row.last_event_seq as u64,
            mode: match row.mode.as_str() {
                "ActionItems" => SummaryMode::ActionItems,
                "Technical" => SummaryMode::Technical,
                "Keypoints" => SummaryMode::Keypoints,
                _ => SummaryMode::General,
            },
            created_at: row.created_at,
            embedding: row.embedding.map(|v| v.to_vec()).unwrap_or_default(),
        }
    }
}

impl InMemoryContextBackend {
    pub fn new() -> Self {
        Self::default()
    }

    fn key(tenant: &str, session: &str) -> (String, String) {
        (tenant.to_string(), session.to_string())
    }

    fn cosine(a: &[f32], b: &[f32]) -> f32 {
        let mut dot = 0f32;
        let mut na = 0f32;
        let mut nb = 0f32;
        let n = a.len().min(b.len());
        for i in 0..n {
            dot += a[i] * b[i];
            na += a[i] * a[i];
            nb += b[i] * b[i];
        }
        if na == 0f32 || nb == 0f32 {
            0f32
        } else {
            dot / (na.sqrt() * nb.sqrt())
        }
    }
}

#[async_trait]
impl ContextBackend for InMemoryContextBackend {
    async fn append_event(&self, mut event: ContextEvent) -> Result<EventId, ContextError> {
        let _g = self.guard.read().await;
        let key = Self::key(&event.tenant_id, &event.session_id);
        let mut next_seq = self.seqs.entry(key.clone()).or_insert(0);
        *next_seq += 1;
        event.seq = *next_seq;
        if event.id == Uuid::nil() {
            event.id = Uuid::now_v7();
        }
        self.events.entry(key).or_default().push(event.clone());
        Ok(event.id)
    }

    async fn fetch_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        range: EventRange,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        let key = Self::key(tenant_id, session_id);
        let v = self.events.get(&key).map(|e| e.clone()).unwrap_or_default();
        let out = match range {
            EventRange::All => v,
            EventRange::Since(s) => v.into_iter().filter(|e| e.seq >= s).collect(),
            EventRange::Last(n) => v
                .into_iter()
                .rev()
                .take(n)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect(),
            EventRange::TimeRange { start, end } => v
                .into_iter()
                .filter(|e| e.timestamp >= start && e.timestamp <= end)
                .collect(),
        };
        Ok(out)
    }

    async fn search_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        query_embedding: Vec<f32>,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError> {
        let key = Self::key(tenant_id, session_id);
        let items = self.events.get(&key).map(|e| e.clone()).unwrap_or_default();
        let mut scored: Vec<(f32, ContextEvent)> = Vec::new();
        for ev in items.into_iter() {
            let emb_opt = ev
                .embedding
                .as_ref()
                .cloned()
                .or_else(|| self.embeds.get(&ev.id).map(|v| v.value().clone()));
            if let Some(ref emb) = emb_opt {
                let s = Self::cosine(&query_embedding, emb);
                if s >= threshold {
                    scored.push((s, ev));
                }
            }
        }
        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        let mut results = Vec::new();
        for (rank, (sim, ev)) in scored.into_iter().take(top_k).enumerate() {
            let snippet = if ev.content.len() > 200 {
                ev.content[..200].to_string()
            } else {
                ev.content.clone()
            };
            results.push(SearchResult {
                event: ev,
                similarity: sim,
                rank: rank + 1,
                snippet,
                hybrid_score: None,
            });
        }
        Ok(results)
    }

    async fn store_summary(&self, summary: ContextSummary) -> Result<SummaryVersion, ContextError> {
        let key = Self::key(&summary.tenant_id, &summary.session_id);
        self.summaries.insert(key, summary.clone());
        Ok(summary.version)
    }

    async fn fetch_summary(
        &self,
        tenant_id: &str,
        session_id: &str,
        _version: Option<u32>,
    ) -> Result<Option<ContextSummary>, ContextError> {
        let key = Self::key(tenant_id, session_id);
        Ok(self.summaries.get(&key).map(|s| s.clone()))
    }

    async fn batch_embed(
        &self,
        items: Vec<(EventId, Vec<f32>)>,
    ) -> Result<Vec<(EventId, Vec<f32>)>, ContextError> {
        for (id, vec) in &items {
            self.embeds.insert(*id, vec.clone());
        }
        // Also attach embeddings into stored events when present
        for (id, vec) in &items {
            for mut entry in self.events.iter_mut() {
                for ev in entry.value_mut().iter_mut() {
                    if ev.id == *id {
                        ev.embedding = Some(vec.clone());
                    }
                }
            }
        }
        Ok(items)
    }

    async fn update_event_embedding(
        &self,
        event_id: EventId,
        embedding: Vec<f32>,
        model_used: String,
    ) -> Result<(), ContextError> {
        // Store embedding in cache
        self.embeds.insert(event_id, embedding.clone());

        // Update event in events store
        // Since DashMap doesn't have a direct way to mutate nested Vec items,
        // we need to iterate through all sessions to find the event
        for mut entry in self.events.iter_mut() {
            for event in entry.value_mut().iter_mut() {
                if event.id == event_id {
                    event.embedding = Some(embedding.clone());
                    event.embedding_model = Some(model_used.clone());
                    event.embedding_version = Some("v1".to_string());
                    return Ok(());
                }
            }
        }

        tracing::warn!("Event {} not found for embedding update", event_id);
        Ok(())
    }

    async fn prune_session(
        &self,
        tenant_id: &str,
        session_id: &str,
        keep_last: usize,
    ) -> Result<usize, ContextError> {
        let _g = self.guard.write().await;
        let key = Self::key(tenant_id, session_id);
        if let Some(mut entry) = self.events.get_mut(&key) {
            let len = entry.len();
            if len > keep_last {
                let to_drop = len - keep_last;
                entry.drain(0..to_drop);
                return Ok(to_drop);
            }
        }
        Ok(0)
    }
}
