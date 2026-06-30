// Qdrant backend for Context Manager
// Provides vector-first storage with HNSW indexing and tenant/session filtering

use crate::context_backend::*;
use async_trait::async_trait;
use dashmap::DashMap;
use qdrant_client::qdrant::{
    with_payload_selector::SelectorOptions, Condition, CreateCollection,
    CreateFieldIndexCollectionBuilder, DeletePointsBuilder, Distance, FieldCondition, FieldType,
    Filter, GetPointsBuilder, Match, PointStruct, PointsIdsList, SearchPoints, UpsertPointsBuilder,
    Value, VectorParams, VectorsConfig, WithPayloadSelector,
};
use qdrant_client::{Payload, Qdrant};
use serde_json::{json, Map as JsonMap};
use std::sync::Arc;
use uuid::Uuid;

const COLLECTION_NAME: &str = "utcp_context_events";
const SUMMARIES_COLLECTION: &str = "utcp_context_summaries";
const VECTOR_SIZE: u64 = 384;

pub struct QdrantContextBackend {
    client: Qdrant,
    // Sequence number cache (tenant, session) -> next seq
    seq_cache: Arc<DashMap<(String, String), u64>>,
}

fn value_as_str(value: &Value) -> Option<&str> {
    value.as_str().map(|s| s.as_str())
}

fn event_payload(event: &ContextEvent) -> Payload {
    let mut payload = JsonMap::new();
    payload.insert("id".into(), json!(event.id.to_string()));
    payload.insert("tenant_id".into(), json!(event.tenant_id));
    payload.insert("session_id".into(), json!(event.session_id));
    payload.insert("seq".into(), json!(event.seq as i64));
    payload.insert("timestamp".into(), json!(event.timestamp));
    payload.insert("role".into(), json!(format!("{:?}", event.role)));
    payload.insert("content".into(), json!(event.content));
    payload.insert("tokens".into(), json!(event.tokens));
    payload.insert("metadata".into(), json!(event.meta));

    if let Some(model) = &event.embedding_model {
        payload.insert("embedding_model".into(), json!(model));
    }
    if let Some(version) = &event.embedding_version {
        payload.insert("embedding_version".into(), json!(version));
    }

    Payload::from(payload)
}

fn summary_payload(summary: &ContextSummary) -> Payload {
    let mut payload = JsonMap::new();
    payload.insert("tenant_id".into(), json!(summary.tenant_id));
    payload.insert("session_id".into(), json!(summary.session_id));
    payload.insert("version".into(), json!(summary.version));
    payload.insert("text".into(), json!(summary.text));
    payload.insert("keypoints".into(), json!(summary.keypoints));
    payload.insert("estimated_tokens".into(), json!(summary.estimated_tokens));
    payload.insert("last_event_seq".into(), json!(summary.last_event_seq));
    payload.insert("mode".into(), json!(format!("{:?}", summary.mode)));
    payload.insert("created_at".into(), json!(summary.created_at));

    Payload::from(payload)
}

impl QdrantContextBackend {
    /// Create new Qdrant backend
    /// url: Qdrant server URL (e.g., "http://localhost:6333")
    pub async fn new(url: &str) -> Result<Self, ContextError> {
        let client = Qdrant::from_url(url)
            .build()
            .map_err(|e| ContextError::Backend(format!("Failed to connect to Qdrant: {}", e)))?;

        // Initialize collections
        Self::init_collections(&client).await?;

        Ok(Self {
            client,
            seq_cache: Arc::new(DashMap::new()),
        })
    }

    async fn init_collections(client: &Qdrant) -> Result<(), ContextError> {
        // Create events collection if not exists
        let collections = client
            .list_collections()
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to list collections: {}", e)))?;

        let events_exists = collections
            .collections
            .iter()
            .any(|c| c.name == COLLECTION_NAME);

        if !events_exists {
            client
                .create_collection(CreateCollection {
                    collection_name: COLLECTION_NAME.to_string(),
                    vectors_config: Some(VectorsConfig {
                        config: Some(qdrant_client::qdrant::vectors_config::Config::Params(
                            VectorParams {
                                size: VECTOR_SIZE,
                                distance: Distance::Cosine.into(),
                                hnsw_config: Some(qdrant_client::qdrant::HnswConfigDiff {
                                    m: Some(16),
                                    ef_construct: Some(200),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            },
                        )),
                    }),
                    ..Default::default()
                })
                .await
                .map_err(|e| {
                    ContextError::Backend(format!("Failed to create events collection: {}", e))
                })?;

            tracing::info!("Created Qdrant collection: {}", COLLECTION_NAME);
        }

        // Create summaries collection if not exists
        let summaries_exists = collections
            .collections
            .iter()
            .any(|c| c.name == SUMMARIES_COLLECTION);

        if !summaries_exists {
            client
                .create_collection(CreateCollection {
                    collection_name: SUMMARIES_COLLECTION.to_string(),
                    vectors_config: Some(VectorsConfig {
                        config: Some(qdrant_client::qdrant::vectors_config::Config::Params(
                            VectorParams {
                                size: VECTOR_SIZE,
                                distance: Distance::Cosine.into(),
                                ..Default::default()
                            },
                        )),
                    }),
                    ..Default::default()
                })
                .await
                .map_err(|e| {
                    ContextError::Backend(format!("Failed to create summaries collection: {}", e))
                })?;

            tracing::info!("Created Qdrant collection: {}", SUMMARIES_COLLECTION);
        }

        // Create payload indexes for filtering
        client
            .create_field_index(
                CreateFieldIndexCollectionBuilder::new(
                    COLLECTION_NAME,
                    "tenant_id",
                    FieldType::Keyword,
                )
                .wait(true),
            )
            .await
            .ok(); // Ignore if already exists

        client
            .create_field_index(
                CreateFieldIndexCollectionBuilder::new(
                    COLLECTION_NAME,
                    "session_id",
                    FieldType::Keyword,
                )
                .wait(true),
            )
            .await
            .ok();

        client
            .create_field_index(
                CreateFieldIndexCollectionBuilder::new(COLLECTION_NAME, "seq", FieldType::Integer)
                    .wait(true),
            )
            .await
            .ok();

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

        // Query Qdrant for max sequence in this session
        let filter = Filter {
            must: vec![
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "tenant_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        tenant_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "session_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        session_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
            ],
            ..Default::default()
        };

        let scroll_result = self
            .client
            .scroll(qdrant_client::qdrant::ScrollPoints {
                collection_name: COLLECTION_NAME.to_string(),
                filter: Some(filter),
                limit: Some(1),
                with_payload: Some(WithPayloadSelector {
                    selector_options: Some(SelectorOptions::Enable(true)),
                }),
                ..Default::default()
            })
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to query sequences: {}", e)))?;

        let max_seq = scroll_result
            .result
            .iter()
            .filter_map(|point| point.payload.get("seq")?.as_integer())
            .max()
            .unwrap_or(0) as u64;

        let next_seq = max_seq + 1;
        self.seq_cache.insert(key, next_seq);
        Ok(next_seq)
    }

    fn event_to_point(event: &ContextEvent) -> Result<PointStruct, ContextError> {
        let embedding = event
            .embedding
            .clone()
            .unwrap_or_else(|| vec![0.0; VECTOR_SIZE as usize]);

        Ok(PointStruct::new(
            event.id.to_string(),
            embedding,
            event_payload(event),
        ))
    }

    fn point_to_event(
        point: &qdrant_client::qdrant::RetrievedPoint,
    ) -> Result<ContextEvent, ContextError> {
        let payload = &point.payload;

        let id = Uuid::parse_str(
            payload
                .get("id")
                .and_then(value_as_str)
                .ok_or_else(|| ContextError::Backend("Missing id".to_string()))?,
        )
        .map_err(|e| ContextError::Backend(format!("Invalid UUID: {}", e)))?;

        let role_str = payload
            .get("role")
            .and_then(value_as_str)
            .ok_or_else(|| ContextError::Backend("Missing role".to_string()))?;

        let role = match role_str {
            "User" => Role::User,
            "Assistant" => Role::Assistant,
            "System" => Role::System,
            "Tool" => Role::Tool,
            _ => Role::User,
        };

        let meta = payload
            .get("metadata")
            .cloned()
            .map(|value| serde_json::from_value::<EventMetadata>(value.into()))
            .transpose()
            .map_err(|e| ContextError::Backend(format!("Failed to decode metadata: {}", e)))?
            .unwrap_or_default();

        Ok(ContextEvent {
            id,
            tenant_id: payload
                .get("tenant_id")
                .and_then(value_as_str)
                .unwrap_or("")
                .to_string(),
            session_id: payload
                .get("session_id")
                .and_then(value_as_str)
                .unwrap_or("")
                .to_string(),
            seq: payload.get("seq").and_then(|v| v.as_integer()).unwrap_or(0) as u64,
            timestamp: payload
                .get("timestamp")
                .and_then(|v| v.as_integer())
                .unwrap_or(0),
            role,
            content: payload
                .get("content")
                .and_then(value_as_str)
                .unwrap_or("")
                .to_string(),
            tokens: payload
                .get("tokens")
                .and_then(|v| v.as_integer())
                .unwrap_or(0) as u32,
            embedding: None, // Don't include embedding in retrieved events to save memory
            embedding_model: payload
                .get("embedding_model")
                .and_then(value_as_str)
                .map(String::from),
            embedding_version: payload
                .get("embedding_version")
                .and_then(value_as_str)
                .map(String::from),
            meta,
        })
    }
}

#[async_trait]
impl ContextBackend for QdrantContextBackend {
    async fn append_event(&self, mut event: ContextEvent) -> Result<EventId, ContextError> {
        // Generate sequence number if not set
        if event.seq == 0 {
            event.seq = self
                .get_next_seq(&event.tenant_id, &event.session_id)
                .await?;
        }

        let point = Self::event_to_point(&event)?;

        self.client
            .upsert_points(UpsertPointsBuilder::new(COLLECTION_NAME, vec![point]).wait(true))
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to append event: {}", e)))?;

        Ok(event.id)
    }

    async fn fetch_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        range: EventRange,
    ) -> Result<Vec<ContextEvent>, ContextError> {
        let filter = Filter {
            must: vec![
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "tenant_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        tenant_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "session_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        session_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
            ],
            ..Default::default()
        };

        let scroll_result = self
            .client
            .scroll(qdrant_client::qdrant::ScrollPoints {
                collection_name: COLLECTION_NAME.to_string(),
                filter: Some(filter),
                limit: Some(1000), // Fetch up to 1000 events
                with_payload: Some(WithPayloadSelector {
                    selector_options: Some(SelectorOptions::Enable(true)),
                }),
                ..Default::default()
            })
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to fetch events: {}", e)))?;

        let mut events: Vec<ContextEvent> = scroll_result
            .result
            .iter()
            .filter_map(|point| Self::point_to_event(point).ok())
            .collect();

        // Sort by sequence
        events.sort_by_key(|e| e.seq);

        // Apply range filtering
        let result = match range {
            EventRange::All => events,
            EventRange::Since(seq) => events.into_iter().filter(|e| e.seq > seq).collect(),
            EventRange::Last(n) => events.into_iter().rev().take(n).rev().collect(),
            EventRange::TimeRange { start, end } => events
                .into_iter()
                .filter(|e| e.timestamp >= start && e.timestamp <= end)
                .collect(),
        };

        Ok(result)
    }

    async fn search_events(
        &self,
        tenant_id: &str,
        session_id: &str,
        query_embedding: Vec<f32>,
        top_k: usize,
        threshold: f32,
    ) -> Result<Vec<SearchResult>, ContextError> {
        let filter = Filter {
            must: vec![
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "tenant_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        tenant_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "session_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        session_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
            ],
            ..Default::default()
        };

        let search_result = self
            .client
            .search_points(SearchPoints {
                collection_name: COLLECTION_NAME.to_string(),
                vector: query_embedding,
                filter: Some(filter),
                limit: top_k as u64,
                score_threshold: Some(threshold),
                with_payload: Some(WithPayloadSelector {
                    selector_options: Some(SelectorOptions::Enable(true)),
                }),
                ..Default::default()
            })
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to search events: {}", e)))?;

        let results: Vec<SearchResult> = search_result
            .result
            .iter()
            .enumerate()
            .filter_map(|(rank, scored_point)| {
                let retrieved_point = qdrant_client::qdrant::RetrievedPoint {
                    id: scored_point.id.clone(),
                    payload: scored_point.payload.clone(),
                    vectors: None,
                    shard_key: scored_point.shard_key.clone(),
                    order_value: scored_point.order_value.clone(),
                };

                let event = Self::point_to_event(&retrieved_point).ok()?;

                let snippet = if event.content.len() > 200 {
                    format!("{}...", &event.content[..200])
                } else {
                    event.content.clone()
                };

                Some(SearchResult {
                    event,
                    similarity: scored_point.score,
                    rank,
                    snippet,
                    hybrid_score: None,
                })
            })
            .collect();

        Ok(results)
    }

    async fn store_summary(&self, summary: ContextSummary) -> Result<SummaryVersion, ContextError> {
        let point_id = format!(
            "{}:{}:{}",
            summary.tenant_id, summary.session_id, summary.version
        );

        let point = PointStruct::new(
            point_id,
            summary.embedding.clone(),
            summary_payload(&summary),
        );

        self.client
            .upsert_points(UpsertPointsBuilder::new(SUMMARIES_COLLECTION, vec![point]).wait(true))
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
        let filter = Filter {
            must: vec![
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "tenant_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        tenant_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
                Condition {
                    condition_one_of: Some(
                        qdrant_client::qdrant::condition::ConditionOneOf::Field(FieldCondition {
                            key: "session_id".to_string(),
                            r#match: Some(Match {
                                match_value: Some(
                                    qdrant_client::qdrant::r#match::MatchValue::Keyword(
                                        session_id.to_string(),
                                    ),
                                ),
                            }),
                            ..Default::default()
                        }),
                    ),
                },
            ],
            ..Default::default()
        };

        let scroll_result = self
            .client
            .scroll(qdrant_client::qdrant::ScrollPoints {
                collection_name: SUMMARIES_COLLECTION.to_string(),
                filter: Some(filter),
                limit: Some(100),
                with_payload: Some(WithPayloadSelector {
                    selector_options: Some(SelectorOptions::Enable(true)),
                }),
                ..Default::default()
            })
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to fetch summaries: {}", e)))?;

        let mut summaries: Vec<ContextSummary> = scroll_result
            .result
            .iter()
            .filter_map(|point| {
                let payload = &point.payload;
                let mode_str = value_as_str(payload.get("mode")?)?;
                let mode = match mode_str {
                    "General" => SummaryMode::General,
                    "ActionItems" => SummaryMode::ActionItems,
                    "Technical" => SummaryMode::Technical,
                    "Keypoints" => SummaryMode::Keypoints,
                    _ => SummaryMode::General,
                };

                Some(ContextSummary {
                    version: payload.get("version")?.as_integer()? as u32,
                    tenant_id: value_as_str(payload.get("tenant_id")?)?.to_string(),
                    session_id: value_as_str(payload.get("session_id")?)?.to_string(),
                    text: value_as_str(payload.get("text")?)?.to_string(),
                    keypoints: serde_json::from_value::<Vec<String>>(
                        payload.get("keypoints")?.clone().into(),
                    )
                    .ok()?,
                    estimated_tokens: payload.get("estimated_tokens")?.as_integer()? as u32,
                    last_event_seq: payload.get("last_event_seq")?.as_integer()? as u64,
                    mode,
                    created_at: payload.get("created_at")?.as_integer()?,
                    embedding: vec![], // Don't include embedding
                })
            })
            .collect();

        if let Some(v) = version {
            Ok(summaries.into_iter().find(|s| s.version == v))
        } else {
            // Return latest version
            summaries.sort_by_key(|s| s.version);
            Ok(summaries.into_iter().last())
        }
    }

    async fn batch_embed(
        &self,
        items: Vec<(EventId, Vec<f32>)>,
    ) -> Result<Vec<(EventId, Vec<f32>)>, ContextError> {
        // Qdrant client doesn't have batch embed - this is typically done externally
        // Return items as-is
        Ok(items)
    }

    async fn update_event_embedding(
        &self,
        event_id: EventId,
        embedding: Vec<f32>,
        model_used: String,
    ) -> Result<(), ContextError> {
        // Fetch the existing event
        let point_id = event_id.to_string();

        let get_result = self
            .client
            .get_points(
                GetPointsBuilder::new(COLLECTION_NAME, vec![point_id.clone().into()])
                    .with_payload(true)
                    .with_vectors(true),
            )
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to get point: {}", e)))?;

        if get_result.result.is_empty() {
            return Err(ContextError::NotFound(format!(
                "Event {} not found",
                event_id
            )));
        }

        let mut payload = get_result.result[0].payload.clone();
        payload.insert("embedding_model".to_string(), json!(model_used).into());
        payload.insert("embedding_version".to_string(), json!("v1").into());

        let point = PointStruct::new(point_id, embedding, payload);

        self.client
            .upsert_points(UpsertPointsBuilder::new(COLLECTION_NAME, vec![point]).wait(true))
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to update embedding: {}", e)))?;

        Ok(())
    }

    async fn prune_session(
        &self,
        tenant_id: &str,
        session_id: &str,
        keep_last: usize,
    ) -> Result<usize, ContextError> {
        // Fetch all events for this session
        let events = self
            .fetch_events(tenant_id, session_id, EventRange::All)
            .await?;

        if events.len() <= keep_last {
            return Ok(0);
        }

        // Delete oldest events
        let to_delete = events.len() - keep_last;
        let point_ids: Vec<String> = events
            .iter()
            .take(to_delete)
            .map(|e| e.id.to_string())
            .collect();

        let selector =
            qdrant_client::qdrant::points_selector::PointsSelectorOneOf::Points(PointsIdsList {
                ids: point_ids.iter().cloned().map(|id| id.into()).collect(),
            });

        self.client
            .delete_points(
                DeletePointsBuilder::new(COLLECTION_NAME)
                    .points(selector)
                    .wait(true),
            )
            .await
            .map_err(|e| ContextError::Backend(format!("Failed to prune session: {}", e)))?;

        Ok(to_delete)
    }
}
