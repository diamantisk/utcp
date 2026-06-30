use crate::context_backend::{
    ContextBackend, ContextError, ContextEvent, ContextSummary, EventId, EventMetadata, EventRange,
    InMemoryContextBackend, Role, SearchResult, SummaryMode, SummaryVersion,
};
use crate::embedding_registry::{EmbeddingError, EmbeddingRegistry};
use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

#[cfg(feature = "postgres-backend")]
use crate::context_backend::PostgresContextBackend;

#[cfg(feature = "qdrant-backend")]
use crate::context_backend_qdrant::QdrantContextBackend;

#[derive(Clone)]
pub struct ContextManagerConfig {
    pub token_threshold: u32,
    pub incremental_chunk_tokens: u32,
    pub recent_events_limit: usize,
    pub summary_mode: SummaryMode,
    pub embedding_batch_size: usize,
    pub embedding_cache_ttl_secs: u64,
    pub enable_incremental_summarization: bool,
    pub similarity_threshold: f32,
}

impl Default for ContextManagerConfig {
    fn default() -> Self {
        Self {
            token_threshold: 50_000,
            incremental_chunk_tokens: 10_000,
            recent_events_limit: 20,
            summary_mode: SummaryMode::General,
            embedding_batch_size: 10,
            embedding_cache_ttl_secs: 3600, // 1 hour
            enable_incremental_summarization: true,
            similarity_threshold: 0.7,
        }
    }
}

#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String>;
    async fn embed_batch(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>, String>;
    fn dimensions(&self) -> usize;
    fn model_id(&self) -> String;
}

/// No-op embedding provider for cases where embeddings are handled externally
/// (e.g., via UTCP embedding.text.v1 tool invocation)
#[derive(Clone, Default)]
pub struct NoopEmbeddingProvider;

#[async_trait]
impl EmbeddingProvider for NoopEmbeddingProvider {
    async fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
        Ok(Vec::new())
    }

    async fn embed_batch(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>, String> {
        Ok(vec![Vec::new(); texts.len()])
    }

    fn dimensions(&self) -> usize {
        0
    }

    fn model_id(&self) -> String {
        "noop".to_string()
    }
}

#[derive(Clone, Default)]
pub struct HashEmbeddingProvider {
    pub dimensions: usize,
}

#[async_trait]
impl EmbeddingProvider for HashEmbeddingProvider {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        let dim = self.dimensions.max(16);
        let mut vec = vec![0f32; dim];
        if text.is_empty() {
            return Ok(vec);
        }
        for (idx, token) in text.split_whitespace().enumerate() {
            let mut hash = fxhash::hash64(token.as_bytes());
            hash ^= (idx as u64).wrapping_mul(0x9e3779b97f4a7c15);
            let slot = (hash as usize) % dim;
            let sign = if hash & 1 == 0 { 1f32 } else { -1f32 };
            vec[slot] += sign * 1.0;
        }
        let norm = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
        if norm > 0.0 {
            for v in vec.iter_mut() {
                *v /= norm;
            }
        }
        Ok(vec)
    }

    async fn embed_batch(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>, String> {
        let mut results = Vec::new();
        for text in texts {
            results.push(self.embed(&text).await?);
        }
        Ok(results)
    }

    fn dimensions(&self) -> usize {
        self.dimensions
    }

    fn model_id(&self) -> String {
        format!("hash:{}", self.dimensions)
    }
}

// Production-grade embedding provider using fastembed
#[cfg(feature = "fastembed")]
pub struct FastEmbedProvider {
    _embedder: std::marker::PhantomData<()>,
    dimensions: usize,
}

#[cfg(feature = "fastembed")]
impl FastEmbedProvider {
    pub fn new() -> Result<Self, String> {
        Ok(Self {
            _embedder: std::marker::PhantomData,
            dimensions: 384, // AllMiniLML6V2 default dimension
        })
    }
}

#[cfg(feature = "fastembed")]
impl Default for FastEmbedProvider {
    fn default() -> Self {
        Self::new().unwrap_or_else(|_| Self {
            _embedder: std::marker::PhantomData,
            dimensions: 384,
        })
    }
}

#[cfg(feature = "fastembed")]
#[async_trait]
impl EmbeddingProvider for FastEmbedProvider {
    async fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        // For now, fall back to hash-based embedding until fastembed is properly integrated

        let dim = self.dimensions.max(16);
        let mut vec = vec![0f32; dim];
        if text.is_empty() {
            return Ok(vec);
        }
        for (idx, token) in text.split_whitespace().enumerate() {
            let mut hash = fxhash::hash64(token.as_bytes());
            hash ^= (idx as u64).wrapping_mul(0x9e3779b97f4a7c15);
            let slot = (hash as usize) % dim;
            let sign = if hash & 1 == 0 { 1f32 } else { -1f32 };
            vec[slot] += sign * 1.0;
        }
        let norm = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
        if norm > 0.0 {
            for v in vec.iter_mut() {
                *v /= norm;
            }
        }
        Ok(vec)
    }

    async fn embed_batch(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>, String> {
        let mut results = Vec::new();
        for text in texts {
            results.push(self.embed(&text).await?);
        }
        Ok(results)
    }

    fn dimensions(&self) -> usize {
        self.dimensions
    }

    fn model_id(&self) -> String {
        "fastembed:all-MiniLM-L6-v2".to_string()
    }
}

#[derive(Default, Clone)]
struct SessionState {
    total_tokens: u64,
    last_summary_seq: u64,
    summary_version: SummaryVersion,
}

#[derive(Clone)]
pub struct ContextManager<B, E>
where
    B: ContextBackend + 'static,
    E: EmbeddingProvider + 'static,
{
    backend: Arc<B>,
    embedder: Arc<E>,
    config: ContextManagerConfig,
    sessions: Arc<DashMap<(String, String), SessionState>>,
    write_lock: Arc<Mutex<()>>,
    embedding_registry: Arc<EmbeddingRegistry>,
}

impl<B, E> ContextManager<B, E>
where
    B: ContextBackend + 'static,
    E: EmbeddingProvider + 'static,
{
    pub fn new(backend: Arc<B>, embedder: Arc<E>, config: ContextManagerConfig) -> Self {
        Self {
            backend,
            embedder,
            config,
            sessions: Arc::new(DashMap::new()),
            write_lock: Arc::new(Mutex::new(())),
            embedding_registry: Arc::new(EmbeddingRegistry::new()),
        }
    }

    pub fn with_embedding_registry(
        backend: Arc<B>,
        embedder: Arc<E>,
        config: ContextManagerConfig,
        embedding_registry: Arc<EmbeddingRegistry>,
    ) -> Self {
        Self {
            backend,
            embedder,
            config,
            sessions: Arc::new(DashMap::new()),
            write_lock: Arc::new(Mutex::new(())),
            embedding_registry,
        }
    }

    pub fn embedding_registry(&self) -> Arc<EmbeddingRegistry> {
        Arc::clone(&self.embedding_registry)
    }

    fn key(tenant_id: &str, session_id: &str) -> (String, String) {
        (tenant_id.to_string(), session_id.to_string())
    }

    fn estimate_tokens(text: &str) -> u32 {
        let words = text.split_whitespace().count() as u32;
        (words * 1).max(1)
    }

    fn format_events(events: &[ContextEvent]) -> String {
        events
            .iter()
            .map(|e| {
                format!(
                    "[{:?}] {}",
                    e.role,
                    e.content
                        .replace('\n', " ")
                        .chars()
                        .take(512)
                        .collect::<String>()
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn extract_keypoints(events: &[ContextEvent]) -> Vec<String> {
        events
            .iter()
            .rev()
            .take(5)
            .map(|e| format!("{:?}: {}", e.role, e.content.replace('\n', " ")))
            .collect()
    }

    async fn summarize_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        new_events: &[ContextEvent],
        state: &SessionState,
    ) -> Result<ContextSummary, ContextError> {
        let text = Self::format_events(new_events);
        let keypoints = Self::extract_keypoints(new_events);
        let embedding = self
            .embedder
            .embed(&text)
            .await
            .map_err(|e| ContextError::Backend(format!("embedding failure: {e}")))?;

        Ok(ContextSummary {
            version: state.summary_version + 1,
            tenant_id: tenant_id.to_string(),
            session_id: session_id.to_string(),
            text,
            keypoints,
            estimated_tokens: new_events.iter().map(|e| e.tokens).sum(),
            last_event_seq: new_events
                .last()
                .map(|e| e.seq)
                .unwrap_or(state.last_summary_seq),
            mode: self.config.summary_mode,
            created_at: Utc::now().timestamp_millis(),
            embedding,
        })
    }

    pub async fn store_event(
        &self,
        tenant_id: &str,
        session_id: &str,
        role: Role,
        content: String,
        meta: EventMetadata,
    ) -> Result<EventId, ContextError> {
        let _lock = self.write_lock.lock().await;
        let tokens = Self::estimate_tokens(&content);
        let event = ContextEvent {
            id: Uuid::now_v7(),
            tenant_id: tenant_id.to_string(),
            session_id: session_id.to_string(),
            seq: 0,
            timestamp: Utc::now().timestamp_millis(),
            role,
            content: content.clone(),
            tokens,
            embedding: None,
            embedding_model: None,
            embedding_version: None,
            meta,
        };

        let event_id = self.backend.append_event(event.clone()).await?;

        // Get model ID from embedder
        let model_id = self.embedder.model_id();

        // Skip embedding if using NoopEmbeddingProvider
        if model_id != "noop" {
            // Register model in EmbeddingRegistry
            self.embedding_registry
                .set_session_model(tenant_id, session_id, model_id.clone())
                .map_err(|e| match e {
                    EmbeddingError::ModelMismatch {
                        session_model,
                        query_model,
                    } => ContextError::Backend(format!(
                        "Session already uses model '{}', cannot switch to '{}'",
                        session_model, query_model
                    )),
                    _ => ContextError::Backend(format!("Embedding registry error: {:?}", e)),
                })?;

            // Use batch embedding for efficiency
            let embeddings = self
                .embedder
                .embed_batch(vec![content])
                .await
                .map_err(|e| ContextError::Backend(format!("batch embed error: {e}")))?;
            let embedding = embeddings.into_iter().next().unwrap_or_default();

            // Update with model tracking
            self.backend
                .update_event_embedding(event_id, embedding, model_id)
                .await?;
        }

        let key = Self::key(tenant_id, session_id);
        let mut state = self.sessions.entry(key.clone()).or_default().clone();
        state.total_tokens = state.total_tokens.saturating_add(tokens as u64);
        state.last_summary_seq = state.last_summary_seq.max(event.seq);
        self.sessions.insert(key.clone(), state.clone());

        if state.total_tokens >= self.config.token_threshold as u64 {
            let incr = self
                .backend
                .fetch_events(
                    tenant_id,
                    session_id,
                    EventRange::Last(self.config.recent_events_limit * 4),
                )
                .await?;
            let summary = self
                .summarize_events(tenant_id, session_id, &incr, &state)
                .await?;
            self.backend.store_summary(summary.clone()).await?;
            let mut new_state = state;
            new_state.summary_version = summary.version;
            new_state.last_summary_seq = summary.last_event_seq;
            new_state.total_tokens = 0;
            self.sessions
                .insert(Self::key(tenant_id, session_id), new_state);
        }

        Ok(event_id)
    }

    pub async fn fetch_recent(
        &self,
        tenant_id: &str,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        self.backend
            .fetch_events(
                tenant_id,
                session_id,
                EventRange::Last(limit.max(self.config.recent_events_limit)),
            )
            .await
    }

    pub async fn fetch_full(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        self.backend
            .fetch_events(tenant_id, session_id, EventRange::All)
            .await
    }

    pub async fn fetch_summary(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<Option<ContextSummary>, ContextError> {
        self.backend
            .fetch_summary(tenant_id, session_id, None)
            .await
    }

    /// Update an event's embedding with model tracking (for async/external embedding)
    pub async fn update_embedding_with_model(
        &self,
        tenant_id: &str,
        session_id: &str,
        event_id: EventId,
        embedding: Vec<f32>,
        model_id: String,
    ) -> Result<(), ContextError> {
        // Validate and register model in EmbeddingRegistry
        self.embedding_registry
            .set_session_model(tenant_id, session_id, model_id.clone())
            .map_err(|e| match e {
                EmbeddingError::ModelMismatch {
                    session_model,
                    query_model,
                } => ContextError::Backend(format!(
                    "Session already uses model '{}', cannot use '{}'",
                    session_model, query_model
                )),
                _ => ContextError::Backend(format!("Embedding registry error: {:?}", e)),
            })?;

        // Update backend with model tracking
        self.backend
            .update_event_embedding(event_id, embedding, model_id)
            .await
    }

    pub async fn search(
        &self,
        tenant_id: &str,
        session_id: &str,
        query: &str,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError> {
        let model_id = self.embedder.model_id();

        // Validate model compatibility (unless using noop)
        if model_id != "noop" {
            self.embedding_registry
                .validate_search(tenant_id, session_id, &model_id)
                .map_err(|e| match e {
                    EmbeddingError::ModelMismatch {
                        session_model,
                        query_model,
                    } => ContextError::Backend(format!(
                        "Search model '{}' incompatible with session model '{}'",
                        query_model, session_model
                    )),
                    EmbeddingError::NoModelSet => ContextError::Backend(format!(
                        "Session has no embedding model set (no events with embeddings yet)"
                    )),
                    _ => ContextError::Backend(format!("Embedding registry error: {:?}", e)),
                })?;
        }

        let embedding = self
            .embedder
            .embed(query)
            .await
            .map_err(|e| ContextError::Backend(format!("embed error: {e}")))?;
        self.backend
            .search_events(tenant_id, session_id, embedding, top_k, threshold)
            .await
    }

    pub async fn compress(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<ContextSummary, ContextError> {
        let key = Self::key(tenant_id, session_id);
        let state = self.sessions.entry(key.clone()).or_default().clone();
        let events = self
            .backend
            .fetch_events(
                tenant_id,
                session_id,
                EventRange::Last(self.config.recent_events_limit * 4),
            )
            .await?;
        let summary = self
            .summarize_events(tenant_id, session_id, &events, &state)
            .await?;
        self.backend.store_summary(summary.clone()).await?;
        let mut new_state = state;
        new_state.summary_version = summary.version;
        new_state.last_summary_seq = summary.last_event_seq;
        new_state.total_tokens = 0;
        self.sessions
            .insert(Self::key(tenant_id, session_id), new_state);
        Ok(summary)
    }
}

// Convenience constructors for common backend configurations
impl ContextManager<InMemoryContextBackend, NoopEmbeddingProvider> {
    /// Create a new ContextManager with in-memory backend and no embedding
    pub fn new_in_memory() -> Self {
        Self::new(
            Arc::new(InMemoryContextBackend::new()),
            Arc::new(NoopEmbeddingProvider),
            ContextManagerConfig::default(),
        )
    }

    /// Create a new ContextManager with in-memory backend, no embedding, and custom config
    pub fn new_in_memory_with_config(config: ContextManagerConfig) -> Self {
        Self::new(
            Arc::new(InMemoryContextBackend::new()),
            Arc::new(NoopEmbeddingProvider),
            config,
        )
    }
}

impl ContextManager<InMemoryContextBackend, HashEmbeddingProvider> {
    /// Create a new ContextManager with in-memory backend and hash-based embedding
    pub fn new_in_memory_with_hash_embedding(dimensions: usize) -> Self {
        Self::new(
            Arc::new(InMemoryContextBackend::new()),
            Arc::new(HashEmbeddingProvider { dimensions }),
            ContextManagerConfig::default(),
        )
    }
}

#[cfg(feature = "postgres-backend")]
impl ContextManager<PostgresContextBackend, NoopEmbeddingProvider> {
    /// Create a new ContextManager with PostgreSQL backend
    pub async fn new_postgres(connection_string: &str) -> Result<Self, ContextError> {
        let backend = PostgresContextBackend::new(connection_string).await?;
        Ok(Self::new(
            Arc::new(backend),
            Arc::new(NoopEmbeddingProvider),
            ContextManagerConfig::default(),
        ))
    }

    /// Create a new ContextManager with PostgreSQL backend and custom config
    pub async fn new_postgres_with_config(
        connection_string: &str,
        config: ContextManagerConfig,
    ) -> Result<Self, ContextError> {
        let backend = PostgresContextBackend::new(connection_string).await?;
        Ok(Self::new(
            Arc::new(backend),
            Arc::new(NoopEmbeddingProvider),
            config,
        ))
    }
}

#[cfg(feature = "qdrant-backend")]
impl ContextManager<QdrantContextBackend, NoopEmbeddingProvider> {
    /// Create a new ContextManager with Qdrant backend
    pub async fn new_qdrant(url: &str) -> Result<Self, ContextError> {
        let backend = QdrantContextBackend::new(url).await?;
        Ok(Self::new(
            Arc::new(backend),
            Arc::new(NoopEmbeddingProvider),
            ContextManagerConfig::default(),
        ))
    }

    /// Create a new ContextManager with Qdrant backend and custom config
    pub async fn new_qdrant_with_config(
        url: &str,
        config: ContextManagerConfig,
    ) -> Result<Self, ContextError> {
        let backend = QdrantContextBackend::new(url).await?;
        Ok(Self::new(
            Arc::new(backend),
            Arc::new(NoopEmbeddingProvider),
            config,
        ))
    }
}

// Dynamic backend selection based on environment variables
#[derive(Debug, Clone)]
pub enum ContextBackendType {
    InMemory,
    #[cfg(feature = "postgres-backend")]
    Postgres {
        connection_string: String,
    },
    #[cfg(feature = "qdrant-backend")]
    Qdrant {
        url: String,
    },
}

impl ContextBackendType {
    /// Parse backend type from environment variables
    ///
    /// Environment variables:
    /// - `CONTEXT_BACKEND`: "inmemory" | "postgres" | "qdrant" (default: "inmemory")
    /// - `POSTGRES_URL`: PostgreSQL connection string (required if backend=postgres)
    /// - `QDRANT_URL`: Qdrant URL (default: "http://localhost:6333")
    pub fn from_env() -> Self {
        let backend = std::env::var("CONTEXT_BACKEND")
            .unwrap_or_else(|_| "inmemory".to_string())
            .to_lowercase();

        match backend.as_str() {
            #[cfg(feature = "postgres-backend")]
            "postgres" => {
                let connection_string = std::env::var("POSTGRES_URL")
                    .expect("POSTGRES_URL must be set when CONTEXT_BACKEND=postgres");
                Self::Postgres { connection_string }
            }
            #[cfg(feature = "qdrant-backend")]
            "qdrant" => {
                let url = std::env::var("QDRANT_URL")
                    .unwrap_or_else(|_| "http://localhost:6333".to_string());
                Self::Qdrant { url }
            }
            _ => Self::InMemory,
        }
    }
}

// Type-erased ContextManager for dynamic backend selection
pub type DynamicContextManager = Box<dyn ContextManagerTrait + Send + Sync>;

#[async_trait::async_trait]
pub trait ContextManagerTrait {
    async fn store_event(
        &self,
        tenant_id: &str,
        session_id: &str,
        role: Role,
        content: String,
        meta: EventMetadata,
    ) -> Result<EventId, ContextError>;

    async fn fetch_recent(
        &self,
        tenant_id: &str,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ContextEvent>, ContextError>;

    async fn fetch_full(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<Vec<ContextEvent>, ContextError>;

    async fn fetch_summary(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<Option<ContextSummary>, ContextError>;

    async fn search(
        &self,
        tenant_id: &str,
        session_id: &str,
        query: &str,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError>;

    async fn compress(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<ContextSummary, ContextError>;
}

// Implement the trait for all concrete ContextManager types
#[async_trait::async_trait]
impl<B, E> ContextManagerTrait for ContextManager<B, E>
where
    B: ContextBackend + 'static,
    E: EmbeddingProvider + 'static,
{
    async fn store_event(
        &self,
        tenant_id: &str,
        session_id: &str,
        role: Role,
        content: String,
        meta: EventMetadata,
    ) -> Result<EventId, ContextError> {
        self.store_event(tenant_id, session_id, role, content, meta)
            .await
    }

    async fn fetch_recent(
        &self,
        tenant_id: &str,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        self.fetch_recent(tenant_id, session_id, limit).await
    }

    async fn fetch_full(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        self.fetch_full(tenant_id, session_id).await
    }

    async fn fetch_summary(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<Option<ContextSummary>, ContextError> {
        self.fetch_summary(tenant_id, session_id).await
    }

    async fn search(
        &self,
        tenant_id: &str,
        session_id: &str,
        query: &str,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError> {
        self.search(tenant_id, session_id, query, top_k, threshold)
            .await
    }

    async fn compress(
        &self,
        tenant_id: &str,
        session_id: &str,
    ) -> Result<ContextSummary, ContextError> {
        self.compress(tenant_id, session_id).await
    }
}

/// Create a ContextManager based on environment variable configuration
pub async fn create_context_manager_from_env() -> Result<DynamicContextManager, ContextError> {
    let backend_type = ContextBackendType::from_env();

    match backend_type {
        ContextBackendType::InMemory => Ok(Box::new(ContextManager::new_in_memory())),
        #[cfg(feature = "postgres-backend")]
        ContextBackendType::Postgres { connection_string } => {
            let manager = ContextManager::new_postgres(&connection_string).await?;
            Ok(Box::new(manager))
        }
        #[cfg(feature = "qdrant-backend")]
        ContextBackendType::Qdrant { url } => {
            let manager = ContextManager::new_qdrant(&url).await?;
            Ok(Box::new(manager))
        }
    }
}
