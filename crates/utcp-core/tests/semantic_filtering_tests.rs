use std::net::SocketAddr;
use std::time::{Duration, SystemTime};

use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;

use utcp_core::mesh;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::*;
use utcp_core::utcp::{self};
use utcp_core::{CtxStore, Gateway, MeshHub, Registry};

/// Helper function to start a gateway server for testing
async fn start_test_gateway(addr: SocketAddr) -> (Registry, MeshHub) {
    let reg = Registry::new(&utcp_core::GatewayConfig::default());
    let mesh_hub = MeshHub::new(reg.clone());
    reg.set_mesh(mesh_hub.clone());
    let gateway = Gateway::with(reg.clone(), mesh_hub.clone());
    let ctx = CtxStore::default();

    let mesh_hub_clone = mesh_hub.clone();
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(utcp::v1::utcp_service_v1_server::UtcpServiceV1Server::new(
                gateway.clone(),
            ))
            .add_service(utcp::v1::context_store_v1_server::ContextStoreV1Server::new(ctx.clone()))
            .add_service(mesh::v1::mesh_gossip_v1_server::MeshGossipV1Server::new(
                mesh_hub_clone,
            ))
            .add_service(utcp::v1::tool_runtime_v1_server::ToolRuntimeV1Server::new(
                gateway.clone(),
            ))
            .serve(addr)
            .await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    (reg, mesh_hub)
}

/// Helper function to create a tool worker with rich metadata
async fn spawn_test_worker(
    gateway_url: &str,
    tool_name: &str,
    categories: Vec<String>,
    keywords: Vec<String>,
    use_cases: Vec<String>,
    tags: Vec<String>,
    description: &str,
    invocation_count: u64,
) {
    let channel = tonic::transport::Channel::from_shared(gateway_url.to_string())
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut client = ToolRuntimeV1Client::new(channel);

    let (tx, rx) = tokio::sync::mpsc::channel::<WorkerClientMsg>(16);
    let outbound = ReceiverStream::new(rx);

    // Hello with rich metadata
    let hello = WorkerClientMsg {
        msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
            tool: Some(ToolInfo {
                name: tool_name.into(),
                version: "1.0".into(),
                capabilities: Some(ToolCapabilities {
                    supports_streaming: false,
                    supports_cancellation: false,
                    supports_batch: false,
                    stateful: false,
                    requires_auth: false,
                    max_batch_size: 0,
                    max_concurrency: 1,
                    queue_capacity: 16,
                    drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                    priority_support: false,
                }),
                interface: Some(ToolInterface {
                    input_params: vec![],
                    output_params: vec![],
                    examples: vec![],
                    error_guides: vec![],
                    description: description.into(),
                }),
                metadata: Default::default(),
                tags,
                safety_tags: vec![],
                cost_model: None,
                provider: String::new(),
                access: Some(AccessPolicy {
                    visibility: access_policy::Visibility::Public as i32,
                    allow_tenants: vec![],
                    required_keys: vec![],
                }),
                metadata_v2: Some(ToolMetadataV2 {
                    categories,
                    keywords,
                    use_cases,
                    invocation_count,
                    avg_success_rate: 0.95,
                    last_used: Some(prost_types::Timestamp {
                        seconds: SystemTime::now()
                            .duration_since(SystemTime::UNIX_EPOCH)
                            .unwrap()
                            .as_secs() as i64,
                        nanos: 0,
                    }),
                }),
            }),
            instance_id: format!("worker-{}", tool_name),
            max_concurrency: 1,
            lease_seconds: 30,
            endpoint_hint: String::new(),
        })),
    };
    tx.send(hello).await.ok();

    tokio::spawn(async move {
        let mut inbound = client.work(outbound).await.unwrap().into_inner();
        while let Some(_msg) = inbound.message().await.unwrap() {
            // Keep worker alive
        }
    });
}

#[tokio::test]
async fn test_semantic_query_use_case_matching() {
    let addr: SocketAddr = "127.0.0.1:50053".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with different use cases
    spawn_test_worker(
        "http://127.0.0.1:50053",
        "image_search.v1",
        vec!["search".into(), "images".into()],
        vec!["google".into(), "bing".into(), "pictures".into()],
        vec![
            "Search for images on the web".into(),
            "Find pictures online".into(),
        ],
        vec!["search".into(), "images".into()],
        "Search for images",
        100,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50053",
        "text_search.v1",
        vec!["search".into(), "text".into()],
        vec!["google".into(), "bing".into()],
        vec![
            "Search for text on the web".into(),
            "Find articles online".into(),
        ],
        vec!["search".into(), "text".into()],
        "Search for text",
        50,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50053",
        "calculator.v1",
        vec!["math".into(), "utilities".into()],
        vec!["calculate".into(), "arithmetic".into()],
        vec!["Perform mathematical calculations".into()],
        vec!["math".into()],
        "Calculator tool",
        200,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test semantic query for images
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50053")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: "find pictures online".into(),
            max_results: 3,
            ranking: RankingStrategy::RelevanceScore as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert!(response.results.len() > 0, "Should find matching tools");

    // First result should be image_search.v1 (highest use_case match)
    let first = &response.results[0];
    assert_eq!(first.tool.as_ref().unwrap().name, "image_search.v1");
    assert!(
        first.relevance_score > 0.5,
        "Should have high relevance score"
    );
    assert!(
        first.match_reason.contains("use_case"),
        "Should match on use_case"
    );
}

#[tokio::test]
async fn test_ranking_by_usage_frequency() {
    let addr: SocketAddr = "127.0.0.1:50054".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with different invocation counts
    spawn_test_worker(
        "http://127.0.0.1:50054",
        "tool_low_usage.v1",
        vec!["utilities".into()],
        vec!["test".into()],
        vec!["Test tool".into()],
        vec![],
        "Low usage tool",
        10, // Low count
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50054",
        "tool_high_usage.v1",
        vec!["utilities".into()],
        vec!["test".into()],
        vec!["Test tool".into()],
        vec![],
        "High usage tool",
        1000, // High count
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50054",
        "tool_medium_usage.v1",
        vec!["utilities".into()],
        vec!["test".into()],
        vec!["Test tool".into()],
        vec![],
        "Medium usage tool",
        100, // Medium count
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test ranking by usage frequency
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50054")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: String::new(),
            max_results: 10,
            ranking: RankingStrategy::UsageFrequency as i32,
            include_usage_stats: true,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 3, "Should return all 3 tools");

    // Verify ordering: high → medium → low
    assert_eq!(
        response.results[0].tool.as_ref().unwrap().name,
        "tool_high_usage.v1"
    );
    assert_eq!(
        response.results[1].tool.as_ref().unwrap().name,
        "tool_medium_usage.v1"
    );
    assert_eq!(
        response.results[2].tool.as_ref().unwrap().name,
        "tool_low_usage.v1"
    );

    // Verify usage stats are included
    let high_usage_tool = &response.results[0].tool.as_ref().unwrap();
    assert_eq!(
        high_usage_tool
            .metadata_v2
            .as_ref()
            .unwrap()
            .invocation_count,
        1000
    );
}

#[tokio::test]
async fn test_ranking_alphabetical() {
    let addr: SocketAddr = "127.0.0.1:50055".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with names that should sort alphabetically
    spawn_test_worker(
        "http://127.0.0.1:50055",
        "charlie.v1",
        vec!["test".into()],
        vec![],
        vec![],
        vec![],
        "Charlie tool",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50055",
        "alpha.v1",
        vec!["test".into()],
        vec![],
        vec![],
        vec![],
        "Alpha tool",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50055",
        "bravo.v1",
        vec!["test".into()],
        vec![],
        vec![],
        vec![],
        "Bravo tool",
        0,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test alphabetical ranking
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50055")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: String::new(),
            max_results: 10,
            ranking: RankingStrategy::Alphabetical as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 3, "Should return all 3 tools");

    // Verify alphabetical ordering
    assert_eq!(response.results[0].tool.as_ref().unwrap().name, "alpha.v1");
    assert_eq!(response.results[1].tool.as_ref().unwrap().name, "bravo.v1");
    assert_eq!(
        response.results[2].tool.as_ref().unwrap().name,
        "charlie.v1"
    );
}

#[tokio::test]
async fn test_max_results_limiting() {
    let addr: SocketAddr = "127.0.0.1:50056".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn 5 workers
    for i in 1..=5 {
        spawn_test_worker(
            "http://127.0.0.1:50056",
            &format!("tool_{}.v1", i),
            vec!["test".into()],
            vec![],
            vec![],
            vec![],
            &format!("Tool {}", i),
            0,
        )
        .await;
    }

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test max_results = 3
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50056")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: String::new(),
            max_results: 3,
            ranking: RankingStrategy::Alphabetical as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 3, "Should return only 3 tools");
    assert_eq!(
        response.total_available, 5,
        "Should report 5 total available"
    );
}

#[tokio::test]
async fn test_tag_filtering_include_exclude() {
    let addr: SocketAddr = "127.0.0.1:50057".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with different tags
    spawn_test_worker(
        "http://127.0.0.1:50057",
        "llm_tool.v1",
        vec!["ai".into()],
        vec![],
        vec![],
        vec!["llm".into(), "ai".into()],
        "LLM tool",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50057",
        "search_tool.v1",
        vec!["search".into()],
        vec![],
        vec![],
        vec!["search".into(), "web".into()],
        "Search tool",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50057",
        "deprecated_llm.v1",
        vec!["ai".into()],
        vec![],
        vec![],
        vec!["llm".into(), "deprecated".into()],
        "Deprecated LLM",
        0,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test include_tags = ["llm"], exclude_tags = ["deprecated"]
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50057")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec!["llm".into()],
            exclude_tags: vec!["deprecated".into()],
            semantic_query: String::new(),
            max_results: 10,
            ranking: RankingStrategy::Alphabetical as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 1, "Should return only llm_tool.v1");
    assert_eq!(
        response.results[0].tool.as_ref().unwrap().name,
        "llm_tool.v1"
    );
}

#[tokio::test]
async fn test_keyword_search_basic() {
    let addr: SocketAddr = "127.0.0.1:50058".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with different keywords
    spawn_test_worker(
        "http://127.0.0.1:50058",
        "calculator.v1",
        vec!["math".into()],
        vec!["calculate".into(), "arithmetic".into(), "math".into()],
        vec![],
        vec![],
        "Calculator tool",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50058",
        "translator.v1",
        vec!["language".into()],
        vec!["translate".into(), "language".into()],
        vec![],
        vec![],
        "Translator tool",
        0,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test query for "calculate"
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50058")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: "calculate".into(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: String::new(),
            max_results: 10,
            ranking: RankingStrategy::RelevanceScore as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 1, "Should find calculator.v1");
    assert_eq!(
        response.results[0].tool.as_ref().unwrap().name,
        "calculator.v1"
    );
    assert!(
        response.results[0].match_reason.contains("keyword"),
        "Should match on keyword"
    );
}

#[tokio::test]
async fn test_hierarchical_category_matching() {
    let addr: SocketAddr = "127.0.0.1:50059".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with hierarchical categories
    spawn_test_worker(
        "http://127.0.0.1:50059",
        "google_images.v1",
        vec!["search".into(), "web".into(), "images".into()],
        vec![],
        vec![],
        vec![],
        "Google image search",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50059",
        "bing_images.v1",
        vec!["search".into(), "web".into(), "images".into()],
        vec![],
        vec![],
        vec![],
        "Bing image search",
        0,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50059",
        "file_search.v1",
        vec!["search".into(), "local".into(), "files".into()],
        vec![],
        vec![],
        vec![],
        "Local file search",
        0,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test semantic query that matches web image search categories
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50059")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: "images".into(), // Match the "images" category
            max_results: 10,
            ranking: RankingStrategy::RelevanceScore as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    // Should find google_images.v1 and bing_images.v1, but not file_search.v1
    assert_eq!(
        response.results.len(),
        2,
        "Should find 2 web image search tools"
    );

    // Both should have category matches
    for result in &response.results {
        assert!(
            result.match_reason.contains("category"),
            "Should match on category"
        );
    }
}

#[tokio::test]
async fn test_combined_filters_semantic_and_tags() {
    let addr: SocketAddr = "127.0.0.1:50060".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn workers with various combinations
    spawn_test_worker(
        "http://127.0.0.1:50060",
        "gpt4_vision.v1",
        vec!["ai".into(), "vision".into()],
        vec!["analyze".into(), "image".into()],
        vec!["Analyze images with AI".into()],
        vec!["llm".into(), "vision".into(), "premium".into()],
        "GPT-4 Vision",
        500,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50060",
        "claude_vision.v1",
        vec!["ai".into(), "vision".into()],
        vec!["analyze".into(), "image".into()],
        vec!["Analyze images with AI".into()],
        vec!["llm".into(), "vision".into()],
        "Claude Vision",
        300,
    )
    .await;

    spawn_test_worker(
        "http://127.0.0.1:50060",
        "simple_ocr.v1",
        vec!["ocr".into()],
        vec!["read".into(), "text".into()],
        vec!["Extract text from images".into()],
        vec!["ocr".into()],
        "Simple OCR",
        1000,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test combined: semantic_query + include_tags + max_results + ranking
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50060")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec!["llm".into()],
            exclude_tags: vec![],
            semantic_query: "analyze images with AI".into(),
            max_results: 2,
            ranking: RankingStrategy::UsageFrequency as i32,
            include_usage_stats: true,
        })
        .await
        .unwrap()
        .into_inner();

    // Should return only LLM vision tools, ranked by usage, limited to 2
    assert_eq!(
        response.results.len(),
        2,
        "Should return 2 LLM vision tools"
    );

    // First should be gpt4_vision.v1 (higher usage count)
    assert_eq!(
        response.results[0].tool.as_ref().unwrap().name,
        "gpt4_vision.v1"
    );
    assert_eq!(
        response.results[1].tool.as_ref().unwrap().name,
        "claude_vision.v1"
    );

    // Both should have high relevance scores (semantic match)
    for result in &response.results {
        assert!(
            result.relevance_score > 0.5,
            "Should have high semantic relevance"
        );
        assert!(
            result.match_reason.contains("use_case"),
            "Should match on use_case"
        );
    }
}

#[tokio::test]
async fn test_available_only_filtering() {
    let addr: SocketAddr = "127.0.0.1:50061".parse().unwrap();
    let (reg, _mesh) = start_test_gateway(addr).await;

    // Spawn one worker
    spawn_test_worker(
        "http://127.0.0.1:50061",
        "active_tool.v1",
        vec!["test".into()],
        vec![],
        vec![],
        vec![],
        "Active tool",
        0,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Verify tool is listed
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50061")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel.clone());

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: String::new(),
            max_results: 10,
            ranking: RankingStrategy::Alphabetical as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 1, "Should find active_tool.v1");
    assert_eq!(
        response.results[0].tool.as_ref().unwrap().name,
        "active_tool.v1"
    );

    // Manually remove worker from registry (simulating disconnect)
    reg.workers.remove("active_tool.v1");
    reg.tools.remove("active_tool.v1");
    reg.instances.remove("active_tool.v1");

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify tool is no longer listed
    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: String::new(),
            max_results: 10,
            ranking: RankingStrategy::Alphabetical as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        response.results.len(),
        0,
        "Should not find disconnected tool"
    );
    assert_eq!(response.total_available, 0, "Should report 0 available");
}

#[tokio::test]
async fn test_relevance_score_normalization() {
    let addr: SocketAddr = "127.0.0.1:50062".parse().unwrap();
    start_test_gateway(addr).await;

    // Spawn worker with all matching fields
    spawn_test_worker(
        "http://127.0.0.1:50062",
        "perfect_match.v1",
        vec!["search".into(), "images".into()],
        vec!["search".into(), "find".into(), "images".into()],
        vec!["Search for images".into()],
        vec!["search".into()],
        "Search for images online",
        0,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Test semantic query that matches everything
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50062")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let response = svc
        .list_tools(ListToolsRequest {
            query: String::new(),
            include_tags: vec![],
            exclude_tags: vec![],
            semantic_query: "search for images".into(),
            max_results: 10,
            ranking: RankingStrategy::RelevanceScore as i32,
            include_usage_stats: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(response.results.len(), 1, "Should find perfect_match.v1");

    let result = &response.results[0];

    // Score should be normalized between 0.0 and 1.0
    assert!(
        result.relevance_score >= 0.0 && result.relevance_score <= 1.0,
        "Relevance score should be normalized: {}",
        result.relevance_score
    );

    // Should have high score due to multiple matches
    // Note: The normalization is score/3.0, so expect scores in the 0.5-1.0 range for good matches
    assert!(
        result.relevance_score > 0.5,
        "Should have high score for perfect match: {}",
        result.relevance_score
    );

    // Should list all match reasons
    assert!(result.match_reason.contains("use_case"));
    assert!(result.match_reason.contains("keyword"));
    assert!(result.match_reason.contains("category"));
}
