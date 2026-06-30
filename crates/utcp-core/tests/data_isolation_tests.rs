/// Data Isolation Tests for Context Backends
///
/// Verifies that agent/tenant/session isolation works correctly across
/// all backend implementations (InMemory, Postgres, Qdrant).
use utcp_core::context_backend::*;

/// Helper to create test event
fn create_event(tenant_id: &str, session_id: &str, content: &str, seq: u64) -> ContextEvent {
    ContextEvent {
        id: uuid::Uuid::nil(),
        tenant_id: tenant_id.to_string(),
        session_id: session_id.to_string(),
        seq,
        timestamp: chrono::Utc::now().timestamp(),
        role: Role::User,
        content: content.to_string(),
        tokens: 1,
        embedding: None,
        embedding_model: None,
        embedding_version: None,
        meta: EventMetadata::default(),
    }
}

// ============================================================================
// InMemory Backend Tests
// ============================================================================

#[tokio::test]
async fn inmemory_agent_isolation() {
    let backend = InMemoryContextBackend::new();

    // Agent A stores event
    let event_a = create_event("agent_A", "session_1", "Secret A", 0);
    backend.append_event(event_a).await.unwrap();

    // Agent B stores event
    let event_b = create_event("agent_B", "session_1", "Secret B", 0);
    backend.append_event(event_b).await.unwrap();

    // Verify Agent A can only see their own data
    let events_a = backend
        .fetch_events("agent_A", "session_1", EventRange::All)
        .await
        .unwrap();
    assert_eq!(events_a.len(), 1);
    assert_eq!(events_a[0].content, "Secret A");

    // Verify Agent B can only see their own data
    let events_b = backend
        .fetch_events("agent_B", "session_1", EventRange::All)
        .await
        .unwrap();
    assert_eq!(events_b.len(), 1);
    assert_eq!(events_b[0].content, "Secret B");
}

#[tokio::test]
async fn inmemory_session_isolation() {
    let backend = InMemoryContextBackend::new();

    // Same agent, different sessions
    let event_s1 = create_event("agent_A", "session_1", "Session 1 data", 0);
    backend.append_event(event_s1).await.unwrap();

    let event_s2 = create_event("agent_A", "session_2", "Session 2 data", 0);
    backend.append_event(event_s2).await.unwrap();

    // Verify session 1 isolation
    let events_s1 = backend
        .fetch_events("agent_A", "session_1", EventRange::All)
        .await
        .unwrap();
    assert_eq!(events_s1.len(), 1);
    assert_eq!(events_s1[0].content, "Session 1 data");

    // Verify session 2 isolation
    let events_s2 = backend
        .fetch_events("agent_A", "session_2", EventRange::All)
        .await
        .unwrap();
    assert_eq!(events_s2.len(), 1);
    assert_eq!(events_s2[0].content, "Session 2 data");
}

#[tokio::test]
async fn inmemory_search_isolation() {
    let backend = InMemoryContextBackend::new();

    // Agent A stores event with embedding
    let mut event_a = create_event("agent_A", "session_1", "I love pizza", 0);
    let id_a = backend.append_event(event_a).await.unwrap();
    backend
        .batch_embed(vec![(id_a, vec![1.0, 0.0, 0.0])])
        .await
        .unwrap();

    // Agent B stores similar event with similar embedding
    let mut event_b = create_event("agent_B", "session_1", "I love pizza", 0);
    let id_b = backend.append_event(event_b).await.unwrap();
    backend
        .batch_embed(vec![(id_b, vec![1.0, 0.0, 0.0])])
        .await
        .unwrap();

    // Search for agent A - should only find agent A's event
    let results_a = backend
        .search_events("agent_A", "session_1", vec![1.0, 0.0, 0.0], 10, 0.0)
        .await
        .unwrap();
    assert_eq!(results_a.len(), 1);
    assert_eq!(results_a[0].event.tenant_id, "agent_A");

    // Search for agent B - should only find agent B's event
    let results_b = backend
        .search_events("agent_B", "session_1", vec![1.0, 0.0, 0.0], 10, 0.0)
        .await
        .unwrap();
    assert_eq!(results_b.len(), 1);
    assert_eq!(results_b[0].event.tenant_id, "agent_B");
}

#[tokio::test]
async fn inmemory_summary_isolation() {
    let backend = InMemoryContextBackend::new();

    // Agent A stores summary
    let summary_a = ContextSummary {
        version: 1,
        tenant_id: "agent_A".to_string(),
        session_id: "session_1".to_string(),
        text: "Summary A".to_string(),
        keypoints: vec!["point A".to_string()],
        estimated_tokens: 10,
        last_event_seq: 1,
        mode: SummaryMode::General,
        created_at: 0,
        embedding: vec![],
    };
    backend.store_summary(summary_a).await.unwrap();

    // Agent B stores summary
    let summary_b = ContextSummary {
        version: 1,
        tenant_id: "agent_B".to_string(),
        session_id: "session_1".to_string(),
        text: "Summary B".to_string(),
        keypoints: vec!["point B".to_string()],
        estimated_tokens: 10,
        last_event_seq: 1,
        mode: SummaryMode::General,
        created_at: 0,
        embedding: vec![],
    };
    backend.store_summary(summary_b).await.unwrap();

    // Verify isolation
    let fetched_a = backend
        .fetch_summary("agent_A", "session_1", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched_a.text, "Summary A");

    let fetched_b = backend
        .fetch_summary("agent_B", "session_1", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched_b.text, "Summary B");
}

#[tokio::test]
async fn inmemory_prune_isolation() {
    let backend = InMemoryContextBackend::new();

    // Agent A stores 3 events
    for i in 0..3 {
        let event = create_event("agent_A", "session_1", &format!("Event A{}", i), i);
        backend.append_event(event).await.unwrap();
    }

    // Agent B stores 3 events
    for i in 0..3 {
        let event = create_event("agent_B", "session_1", &format!("Event B{}", i), i);
        backend.append_event(event).await.unwrap();
    }

    // Prune agent A (keep 1)
    let pruned = backend
        .prune_session("agent_A", "session_1", 1)
        .await
        .unwrap();
    assert_eq!(pruned, 2); // 2 events removed

    // Verify agent A has 1 event
    let events_a = backend
        .fetch_events("agent_A", "session_1", EventRange::All)
        .await
        .unwrap();
    assert_eq!(events_a.len(), 1);

    // Verify agent B still has all 3 events (unaffected by agent A's prune)
    let events_b = backend
        .fetch_events("agent_B", "session_1", EventRange::All)
        .await
        .unwrap();
    assert_eq!(events_b.len(), 3);
}

// ============================================================================
// Qdrant Backend Tests (if qdrant-backend feature is enabled)
// ============================================================================

#[cfg(feature = "qdrant-backend")]
#[tokio::test]
#[ignore] // Requires Qdrant server running
async fn qdrant_agent_isolation() {
    use utcp_core::context_backend_qdrant::QdrantContextBackend;

    let backend = QdrantContextBackend::new("http://localhost:6333")
        .await
        .unwrap();

    // Agent A stores event
    let event_a = create_event("agent_A_qdrant", "session_1", "Secret A", 0);
    backend.append_event(event_a).await.unwrap();

    // Agent B stores event
    let event_b = create_event("agent_B_qdrant", "session_1", "Secret B", 0);
    backend.append_event(event_b).await.unwrap();

    // Verify Agent A can only see their own data
    let events_a = backend
        .fetch_events("agent_A_qdrant", "session_1", EventRange::All)
        .await
        .unwrap();
    assert!(events_a.iter().all(|e| e.tenant_id == "agent_A_qdrant"));
    assert!(events_a.iter().any(|e| e.content == "Secret A"));

    // Verify Agent B can only see their own data
    let events_b = backend
        .fetch_events("agent_B_qdrant", "session_1", EventRange::All)
        .await
        .unwrap();
    assert!(events_b.iter().all(|e| e.tenant_id == "agent_B_qdrant"));
    assert!(events_b.iter().any(|e| e.content == "Secret B"));
}

#[cfg(feature = "qdrant-backend")]
#[tokio::test]
#[ignore] // Requires Qdrant server running
async fn qdrant_search_isolation() {
    use utcp_core::context_backend_qdrant::QdrantContextBackend;

    let backend = QdrantContextBackend::new("http://localhost:6333")
        .await
        .unwrap();

    // Agent A stores event with embedding
    let event_a = create_event("agent_A_search", "session_1", "I love pasta", 0);
    let id_a = backend.append_event(event_a).await.unwrap();
    let embedding_a = vec![0.5; 384]; // Qdrant uses 384-dim vectors
    backend
        .batch_embed(vec![(id_a, embedding_a.clone())])
        .await
        .unwrap();

    // Agent B stores similar event with same embedding
    let event_b = create_event("agent_B_search", "session_1", "I love pasta", 0);
    let id_b = backend.append_event(event_b).await.unwrap();
    backend
        .batch_embed(vec![(id_b, embedding_a.clone())])
        .await
        .unwrap();

    // Search for agent A - should only find agent A's event
    let results_a = backend
        .search_events("agent_A_search", "session_1", embedding_a.clone(), 10, 0.0)
        .await
        .unwrap();
    assert!(results_a
        .iter()
        .all(|r| r.event.tenant_id == "agent_A_search"));

    // Search for agent B - should only find agent B's event
    let results_b = backend
        .search_events("agent_B_search", "session_1", embedding_a, 10, 0.0)
        .await
        .unwrap();
    assert!(results_b
        .iter()
        .all(|r| r.event.tenant_id == "agent_B_search"));
}

// ============================================================================
// PostgreSQL Backend Tests (if postgres-backend feature is enabled)
// ============================================================================

#[cfg(feature = "postgres-backend")]
#[tokio::test]
#[ignore] // Requires PostgreSQL server running
async fn postgres_agent_isolation() {
    use utcp_core::context_backend::PostgresContextBackend;

    let backend = PostgresContextBackend::new("postgresql://utcp:utcp@localhost:5432/utcp")
        .await
        .unwrap();

    // Agent A stores event
    let event_a = create_event("agent_A_pg", "session_1", "Secret A", 0);
    backend.append_event(event_a).await.unwrap();

    // Agent B stores event
    let event_b = create_event("agent_B_pg", "session_1", "Secret B", 0);
    backend.append_event(event_b).await.unwrap();

    // Verify Agent A can only see their own data
    let events_a = backend
        .fetch_events("agent_A_pg", "session_1", EventRange::All)
        .await
        .unwrap();
    assert!(events_a.iter().all(|e| e.tenant_id == "agent_A_pg"));

    // Verify Agent B can only see their own data
    let events_b = backend
        .fetch_events("agent_B_pg", "session_1", EventRange::All)
        .await
        .unwrap();
    assert!(events_b.iter().all(|e| e.tenant_id == "agent_B_pg"));
}
