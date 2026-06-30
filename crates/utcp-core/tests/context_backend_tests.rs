use utcp_core::context_backend::*;

fn v(v: f32) -> Vec<f32> {
    vec![v; 4]
}

#[tokio::test]
async fn in_memory_append_fetch_search_prune() {
    let be = InMemoryContextBackend::new();
    let tenant = "t1";
    let session = "s1";

    // Append three events
    let mut ids = vec![];
    for (i, content) in ["hello", "world", "hello world"].iter().enumerate() {
        let ev = ContextEvent {
            id: uuid::Uuid::nil(),
            tenant_id: tenant.into(),
            session_id: session.into(),
            seq: 0,
            timestamp: i as i64,
            role: Role::User,
            content: content.to_string(),
            tokens: 1,
            embedding: None,
            embedding_model: None,
            embedding_version: None,
            meta: EventMetadata::default(),
        };
        let id = be.append_event(ev).await.unwrap();
        ids.push(id);
    }

    // Attach simple embeddings
    be.batch_embed(vec![(ids[0], v(0.1)), (ids[1], v(0.2)), (ids[2], v(0.9))])
        .await
        .unwrap();

    // Search close to last event
    let results = be
        .search_events(tenant, session, v(0.9), 5, 0.0)
        .await
        .unwrap();
    assert!(!results.is_empty());

    // Store/fetch summary
    let ver = be
        .store_summary(ContextSummary {
            version: 1,
            tenant_id: tenant.into(),
            session_id: session.into(),
            text: "sum".into(),
            keypoints: vec!["k".into()],
            estimated_tokens: 10,
            last_event_seq: 3,
            mode: SummaryMode::General,
            created_at: 0,
            embedding: vec![],
        })
        .await
        .unwrap();
    assert_eq!(ver, 1);
    let fetched = be.fetch_summary(tenant, session, None).await.unwrap();
    assert!(fetched.is_some());

    // Prune keep last 2
    let pruned = be.prune_session(tenant, session, 2).await.unwrap();
    assert_eq!(pruned, 1);
    let evs = be
        .fetch_events(tenant, session, EventRange::All)
        .await
        .unwrap();
    assert_eq!(evs.len(), 2);
}
