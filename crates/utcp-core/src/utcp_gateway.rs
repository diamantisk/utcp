//! UTCP Gateway Implementation
//!
//! This module contains the core implementation of the UTCP gateway service,
//! including the service handlers for tool registration, discovery, and invocation.

use std::time::{Duration, SystemTime};

use futures::StreamExt;
use tonic::{Request, Response, Status};
use tracing::warn;

use prost_types::Timestamp;

// Prometheus metrics
use lazy_static::lazy_static;
use prometheus::{register_histogram_vec, register_int_gauge_vec, HistogramVec, IntGaugeVec};

use crate::jwt_session::extract_backend_id_from_token;
use crate::resumable_backend::{json_value_to_prost, InMemoryBackend, ResumableBackend};
use crate::utcp_mesh::MeshHub;
use crate::utcp_registry::{
    scope_from_metadata, scope_from_start, scope_from_tags, Queued, Registry,
};

/// Mesh operating mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeshMode {
    /// Full mesh mode: accepts incoming connections, participates in routing
    Full,
    /// Edge mode: client-only, no incoming connections, routes via initial peers
    /// (ideal for NAT/firewalled nodes)
    Edge,
}

// Use protobuf modules from crate root (`crate::utcp`, `crate::mesh`)

lazy_static! {
    // Queue depth per tool
    static ref QUEUE_DEPTH: IntGaugeVec = register_int_gauge_vec!(
        "utcp_queue_depth",
        "Number of queued invocations per tool",
        &["tool"]
    ).unwrap();

    // Worker count per tool
    static ref WORKER_COUNT: IntGaugeVec = register_int_gauge_vec!(
        "utcp_worker_count",
        "Number of connected workers per tool",
        &["tool"]
    ).unwrap();

    // Total tools registered
    static ref TOOLS_REGISTERED: IntGaugeVec = register_int_gauge_vec!(
        "utcp_tools_registered",
        "Total number of registered tools",
        &["status"]
    ).unwrap();

    // Invocation latency histogram
    static ref INVOCATION_DURATION: HistogramVec = register_histogram_vec!(
        "utcp_invocation_duration_seconds",
        "Invocation duration in seconds",
        &["tool", "status"],
        vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0]
    ).unwrap();

    // Mesh peers
    static ref MESH_PEERS: IntGaugeVec = register_int_gauge_vec!(
        "utcp_mesh_peers",
        "Number of mesh peers",
        &["status"]
    ).unwrap();
}

// Centralized configuration with environment variable defaults
#[derive(Clone, Debug)]
pub struct GatewayConfig {
    // Validation
    pub strict_validation: bool,
    // Queue management
    pub queue_capacity_default: usize,
    pub queue_drop_strategy: i32, // 0=REJECT, 1=DROP_OLDEST, 2=DROP_LOW_PRIORITY
    // Timeouts
    pub worker_start_timeout_ms: u64,
    pub worker_heartbeat_timeout_secs: u64,
    // Mesh
    pub mesh_seen_ttl_secs: u64,
    pub mesh_mode: MeshMode,
    // Routing
    pub remote_routing_max_retries: usize,
    // Default timeouts for Invoke when client omits timeout_ms
    pub invoke_default_timeout_ms: u64,
    // Sweepers
    pub queue_sweep_interval_secs: u64,
    pub registry_sweep_interval_secs: u64,
    pub mesh_sweep_interval_secs: u64,
    // Broadcast channels
    pub tool_events_channel_capacity: usize,
    pub worker_upstream_channel_capacity: usize,
    pub mesh_channel_capacity: usize,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            strict_validation: std::env::var("UTCP_VALIDATION_STRICT")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            queue_capacity_default: std::env::var("UTCP_QUEUE_CAPACITY_DEFAULT")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            queue_drop_strategy: match std::env::var("UTCP_QUEUE_DROP_STRATEGY").ok().as_deref() {
                Some("DROP_OLDEST") => 1,
                Some("DROP_LOW_PRIORITY") => 2,
                _ => 0,
            },
            worker_start_timeout_ms: std::env::var("UTCP_WORKER_START_TIMEOUT_MS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(5000),
            worker_heartbeat_timeout_secs: std::env::var("UTCP_WORKER_HEARTBEAT_TIMEOUT_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(90),
            mesh_seen_ttl_secs: std::env::var("UTCP_MESH_SEEN_TTL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(600),
            mesh_mode: match std::env::var("UTCP_MESH_MODE").ok().as_deref() {
                Some("edge") | Some("Edge") | Some("EDGE") => MeshMode::Edge,
                _ => MeshMode::Full,
            },
            remote_routing_max_retries: std::env::var("UTCP_REMOTE_ROUTING_MAX_RETRIES")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(10),
            invoke_default_timeout_ms: std::env::var("UTCP_INVOKE_DEFAULT_TIMEOUT_MS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(60_000),
            queue_sweep_interval_secs: std::env::var("UTCP_QUEUE_SWEEP_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(5),
            registry_sweep_interval_secs: std::env::var("UTCP_REGISTRY_SWEEP_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(30),
            mesh_sweep_interval_secs: std::env::var("UTCP_MESH_SWEEP_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(300),
            tool_events_channel_capacity: std::env::var("UTCP_TOOL_EVENTS_CHANNEL_CAPACITY")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(512),
            worker_upstream_channel_capacity: std::env::var(
                "UTCP_WORKER_UPSTREAM_CHANNEL_CAPACITY",
            )
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(512),
            mesh_channel_capacity: std::env::var("UTCP_MESH_CHANNEL_CAPACITY")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(2048),
        }
    }
}

// Backward-compatible helper (feature flag)
pub fn feature_strict_validation() -> bool {
    GatewayConfig::default().strict_validation
}

use crate::utcp::v1::{
    context_store_v1_server::ContextStoreV1, tool_runtime_v1_server::ToolRuntimeV1,
    utcp_service_v1_server::UtcpServiceV1, *,
};
use std::pin::Pin;

#[derive(Clone)]
pub struct Gateway {
    pub reg: Registry,
    pub mesh: MeshHub,
    pub resumable: std::sync::Arc<dyn ResumableBackend>,
}

impl Gateway {
    pub fn with(reg: Registry, mesh: MeshHub) -> Self {
        // Create in-memory backend for resumable workflows and spawn a sweeper
        let backend_id = format!("backend-{}", mesh.node_id());
        let backend = std::sync::Arc::new(InMemoryBackend::new(backend_id));
        // Configurable cleanup interval (default 300s)
        let cleanup_secs = std::env::var("UTCP_RESUMABLE_CLEANUP_INTERVAL_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(300);
        backend.clone().spawn_sweeper(cleanup_secs);

        Self {
            reg,
            mesh,
            resumable: backend,
        }
    }

    /// Semantic matching: check if tool matches query/semantic_query
    /// Returns: (matches, relevance_score, match_reason)
    fn semantic_match(&self, tool: &ToolInfo, req: &ListToolsRequest) -> (bool, f64, String) {
        let mut score = 0.0_f64;
        let mut reasons = Vec::new();

        // If no query/semantic_query, match all (score = 1.0)
        if req.query.is_empty() && req.semantic_query.is_empty() {
            return (true, 1.0, "all".to_string());
        }

        let query_lower = req.query.to_lowercase();
        let semantic_lower = req.semantic_query.to_lowercase();

        // Check tool name
        if !req.query.is_empty() && tool.name.to_lowercase().contains(&query_lower) {
            score += 1.0;
            reasons.push("name");
        }

        // Check description
        let desc = tool
            .interface
            .as_ref()
            .map(|i| i.description.as_str())
            .unwrap_or("");
        if !req.query.is_empty() && desc.to_lowercase().contains(&query_lower) {
            score += 0.8;
            reasons.push("description");
        }

        // Semantic matching against metadata_v2
        if let Some(meta) = &tool.metadata_v2 {
            // Check categories
            for category in &meta.categories {
                if !semantic_lower.is_empty() && category.to_lowercase().contains(&semantic_lower) {
                    score += 0.9;
                    reasons.push("category");
                    break;
                }
            }

            // Check keywords
            for keyword in &meta.keywords {
                let kw_lower = keyword.to_lowercase();
                if (!semantic_lower.is_empty() && semantic_lower.contains(&kw_lower))
                    || (!query_lower.is_empty() && kw_lower.contains(&query_lower))
                {
                    score += 0.7;
                    reasons.push("keyword");
                    break;
                }
            }

            // Check use_cases (strongest semantic signal)
            for use_case in &meta.use_cases {
                let uc_lower = use_case.to_lowercase();
                if !semantic_lower.is_empty()
                    && (uc_lower.contains(&semantic_lower) || semantic_lower.contains(&uc_lower))
                {
                    score += 1.2;
                    reasons.push("use_case");
                    break;
                }
            }
        }

        // Check tags (weaker signal)
        for tag in &tool.tags {
            if tag.starts_with("scope:") {
                continue; // Skip scope tags
            }
            let tag_lower = tag.to_lowercase();
            if (!semantic_lower.is_empty() && tag_lower.contains(&semantic_lower))
                || (!query_lower.is_empty() && tag_lower.contains(&query_lower))
            {
                score += 0.5;
                reasons.push("tag");
                break;
            }
        }

        // Normalize score to 0.0-1.0
        let normalized_score = (score / 3.0).min(1.0);
        let matches = normalized_score > 0.0;
        let reason = if reasons.is_empty() {
            "none".to_string()
        } else {
            reasons.join(", ")
        };

        (matches, normalized_score, reason)
    }

    /// Apply ranking strategy to results
    fn rank_results(&self, results: &mut Vec<ToolResult>, strategy: i32) {
        use crate::utcp::v1::RankingStrategy;

        let strategy_enum =
            RankingStrategy::try_from(strategy).unwrap_or(RankingStrategy::default());

        match strategy_enum {
            RankingStrategy::Alphabetical => {
                results.sort_by(|a, b| {
                    let name_a = a.tool.as_ref().map(|t| t.name.as_str()).unwrap_or("");
                    let name_b = b.tool.as_ref().map(|t| t.name.as_str()).unwrap_or("");
                    name_a.cmp(&name_b)
                });
            }
            RankingStrategy::UsageFrequency => {
                results.sort_by(|a, b| {
                    let count_a = a
                        .tool
                        .as_ref()
                        .and_then(|t| t.metadata_v2.as_ref())
                        .map(|m| m.invocation_count)
                        .unwrap_or(0);
                    let count_b = b
                        .tool
                        .as_ref()
                        .and_then(|t| t.metadata_v2.as_ref())
                        .map(|m| m.invocation_count)
                        .unwrap_or(0);
                    count_b.cmp(&count_a) // Descending
                });
            }
            RankingStrategy::LastUsed => {
                results.sort_by(|a, b| {
                    let time_a = a
                        .tool
                        .as_ref()
                        .and_then(|t| t.metadata_v2.as_ref())
                        .and_then(|m| m.last_used.as_ref());
                    let time_b = b
                        .tool
                        .as_ref()
                        .and_then(|t| t.metadata_v2.as_ref())
                        .and_then(|m| m.last_used.as_ref());
                    // Compare by seconds, then nanos
                    match (time_b, time_a) {
                        (Some(tb), Some(ta)) => tb
                            .seconds
                            .cmp(&ta.seconds)
                            .then_with(|| tb.nanos.cmp(&ta.nanos)),
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    }
                });
            }
            RankingStrategy::RelevanceScore | RankingStrategy::RankingUnspecified => {
                results.sort_by(|a, b| {
                    b.relevance_score
                        .partial_cmp(&a.relevance_score)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            }
        }
    }
}

// Timestamp helper
pub(crate) fn now_ts() -> Timestamp {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    }
}

// Scope helpers live in utcp_registry.rs

// Simple in-memory Context Store implementation
#[derive(Clone, Default)]
pub struct CtxStore {
    store: std::sync::Arc<dashmap::DashMap<(String, String), prost_types::Struct>>,
}

// Stub implementations to make the server compile; real logic lives elsewhere.
#[tonic::async_trait]
impl UtcpServiceV1 for Gateway {
    type WatchToolsStream =
        Pin<Box<dyn futures::Stream<Item = Result<ToolEvent, Status>> + Send + 'static>>;
    type InvokeStream =
        Pin<Box<dyn futures::Stream<Item = Result<InvokeServerMsg, Status>> + Send + 'static>>;

    async fn register_tool(
        &self,
        request: Request<RegisterToolRequest>,
    ) -> Result<Response<RegisterToolResponse>, Status> {
        let req = request.into_inner();
        let tool = req
            .tool
            .ok_or_else(|| Status::invalid_argument("missing tool"))?;
        let tool_name = tool.name.clone();

        // Upsert tool info
        let existed = self.reg.tools.contains_key(&tool_name);
        self.reg.tools.insert(tool_name.clone(), tool.clone());

        // Upsert instance
        let per_tool = self.reg.instances.entry(tool_name.clone()).or_default();
        let exp = SystemTime::now() + std::time::Duration::from_secs(req.lease_seconds as u64);
        let inst = crate::utcp_registry::ToolInstanceInfo {
            info: tool.clone(),
            instance_id: req.instance_id.clone(),
            endpoint: req.endpoint.clone(),
            lease_expires_at: exp,
        };
        per_tool.insert(req.instance_id.clone(), inst.clone());

        // Broadcast tool event
        let _ = self.reg.tool_events_tx.send(ToolEvent {
            r#type: if existed {
                tool_event::Type::Updated as i32
            } else {
                tool_event::Type::Added as i32
            },
            tool: Some(tool.clone()),
            instance_id: req.instance_id.clone(),
        });

        // Gossip
        self.mesh.broadcast_tool_upsert(&inst, req.lease_seconds);

        Ok(Response::new(RegisterToolResponse {
            assigned_instance_id: req.instance_id,
            lease_seconds: req.lease_seconds,
            expires_at: Some(now_ts()),
        }))
    }

    async fn renew_lease(
        &self,
        request: Request<RenewLeaseRequest>,
    ) -> Result<Response<RenewLeaseResponse>, Status> {
        let req = request.into_inner();
        let mut found = false;
        let exp = SystemTime::now() + std::time::Duration::from_secs(req.lease_seconds as u64);
        for per_tool in self.reg.instances.iter() {
            if let Some(mut inst) = per_tool.value().get_mut(&req.instance_id) {
                inst.lease_expires_at = exp;
                found = true;
                break;
            }
        }
        if !found {
            // create a placeholder under unknown tool? ignore and succeed to be lenient
        }
        Ok(Response::new(RenewLeaseResponse {
            expires_at: Some(now_ts()),
        }))
    }

    async fn deregister_tool(
        &self,
        request: Request<DeregisterToolRequest>,
    ) -> Result<Response<DeregisterToolResponse>, Status> {
        let req = request.into_inner();
        let mut removed: Option<(String, crate::utcp_registry::ToolInstanceInfo)> = None;
        for per_tool in self.reg.instances.iter() {
            if let Some((_, v)) = per_tool.value().remove(&req.instance_id) {
                removed = Some((per_tool.key().clone(), v));
                break;
            }
        }
        if let Some((tool_name, inst)) = removed {
            self.reg
                .remove_workers_by_instance(&tool_name, &inst.instance_id);
            self.mesh
                .broadcast_tool_remove(&tool_name, &inst.instance_id);
            let _ = self.reg.tool_events_tx.send(ToolEvent {
                r#type: tool_event::Type::Removed as i32,
                tool: Some(inst.info),
                instance_id: req.instance_id,
            });
        }
        Ok(Response::new(DeregisterToolResponse {}))
    }

    async fn list_tools(
        &self,
        request: Request<ListToolsRequest>,
    ) -> Result<Response<ListToolsResponse>, Status> {
        use crate::utcp::v1::ToolResult;

        // Extract scope from metadata
        let scope = request
            .metadata()
            .get("x-utcp-scope")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let req = request.into_inner();

        // Helper: filter and score tools
        let filter_and_score = || -> Vec<ToolResult> {
            let mut results = Vec::new();

            for entry in self.reg.tools.iter() {
                let t = entry.value().clone();

                // 1. Scope validation (security)
                if let Some(s) = scope.as_deref() {
                    let scoped = t.tags.iter().find_map(|tag| tag.strip_prefix("scope:"));
                    if let Some(required) = scoped {
                        if required != s {
                            continue; // Skip tools with different scope
                        }
                    }
                }

                // 2. Tag filtering
                if !req.include_tags.is_empty()
                    && !req.include_tags.iter().all(|tag| t.tags.contains(tag))
                {
                    continue;
                }
                if !req.exclude_tags.is_empty()
                    && req.exclude_tags.iter().any(|tag| t.tags.contains(tag))
                {
                    continue;
                }

                // 3. Semantic matching with scoring
                let (matches, score, reason) = self.semantic_match(&t, &req);
                if !matches {
                    continue;
                }

                results.push(ToolResult {
                    tool: Some(t),
                    relevance_score: score,
                    match_reason: reason,
                });
            }

            results
        };

        let mut results = filter_and_score();
        let total_available = results.len() as u32;

        // If empty and mesh available, refresh and retry
        if results.is_empty() && self.mesh.connected_peers() > 0 {
            let _ = self.mesh.refresh_membership_now().await;
            results = filter_and_score();
        }

        // 4. Apply ranking strategy
        self.rank_results(&mut results, req.ranking);

        // 5. Apply max_results limit
        if req.max_results > 0 && results.len() > req.max_results as usize {
            results.truncate(req.max_results as usize);
        }

        Ok(Response::new(ListToolsResponse {
            results,
            total_available,
        }))
    }

    async fn get_tool_info(
        &self,
        request: Request<GetToolInfoRequest>,
    ) -> Result<Response<ToolInfo>, Status> {
        let name = request.into_inner().tool_name;
        if let Some(t) = self.reg.tools.get(&name) {
            Ok(Response::new(t.value().clone()))
        } else {
            Err(Status::not_found("tool not found"))
        }
    }

    async fn watch_tools(
        &self,
        _request: Request<WatchToolsRequest>,
    ) -> Result<Response<Self::WatchToolsStream>, Status> {
        let mut rx = self.reg.tool_events_tx.subscribe();
        let stream = async_stream::try_stream! {
            while let Ok(evt) = rx.recv().await {
                yield evt;
            }
        };
        Ok(Response::new(Box::pin(stream) as Self::WatchToolsStream))
    }

    async fn invoke(
        &self,
        request: Request<tonic::Streaming<InvokeClientMsg>>,
    ) -> Result<Response<Self::InvokeStream>, Status> {
        // Extract scope from request metadata for later validation
        let req_scope = scope_from_metadata(request.metadata());

        let mut inbound = request.into_inner();
        // Outbound to client
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<InvokeServerMsg, Status>>(
            GatewayConfig::default().worker_upstream_channel_capacity,
        );
        let reg = self.reg.clone();

        tokio::spawn(async move {
            let invocation_id = uuid::Uuid::now_v7().to_string();
            let mut started = false;
            let mut tool_name = String::new();

            // Helper to remove from queue if still queued
            async fn try_remove_queued(reg: &Registry, tool: &str, invocation_id: &str) {
                if let Some(q_ref) = reg.queues.get(tool) {
                    let q_arc = q_ref.value().clone();
                    drop(q_ref);
                    let mut q = q_arc.lock().await;
                    if let Some(pos) = q.iter().position(|j| j.invocation_id == invocation_id) {
                        q.remove(pos);
                    }
                }
            }

            while let Ok(opt) = inbound.message().await {
                let Some(msg) = opt else {
                    break;
                };
                match msg.msg {
                    Some(invoke_client_msg::Msg::Start(mut start)) if !started => {
                        started = true;
                        tool_name = start.tool_name.clone();

                        // SECURITY: Validate scope for private tools
                        // Check if tool requires scope and validate access
                        let tool_scope =
                            reg.tools.get(&tool_name).and_then(|t| scope_from_tags(&t));
                        if let Some(required_scope) = tool_scope.as_deref() {
                            // Check scope from: 1) metadata header, 2) parameters, 3) start.tenant field
                            let scope_from_params = scope_from_start(&start);
                            let provided_scope = req_scope
                                .as_deref()
                                .or_else(|| scope_from_params.as_deref())
                                .or_else(|| {
                                    if !start.tenant.is_empty() {
                                        Some(start.tenant.as_str())
                                    } else {
                                        None
                                    }
                                });

                            if provided_scope != Some(required_scope) {
                                tracing::warn!(
                                    tool = %tool_name,
                                    required_scope = %required_scope,
                                    provided = ?provided_scope,
                                    "scope validation failed"
                                );
                                let _ = tx
                                    .send(Ok(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Failure(Failure {
                                            error: Some(Error {
                                                r#type: error::ErrorType::Unauthorized as i32,
                                                message: format!(
                                                    "Tool '{}' requires scope '{}' but none provided or mismatch",
                                                    tool_name, required_scope
                                                ),
                                                details: vec![],
                                                code: "SCOPE_REQUIRED".into(),
                                            }),
                                        })),
                                    }))
                                    .await;
                                break; // Reject invocation
                            }
                            tracing::debug!(
                                tool = %tool_name,
                                scope = %required_scope,
                                "scope validation passed"
                            );
                        }

                        // ensure runtime structures
                        reg.ensure_tool_runtime(&tool_name);
                        reg.ensure_dispatcher(&tool_name);
                        reg.ensure_queue_sweeper(&tool_name);

                        // Apply server-side default timeout if client omitted it
                        if start.timeout_ms == 0 {
                            let def = GatewayConfig::default().invoke_default_timeout_ms;
                            start.timeout_ms = def.min(u64::from(u32::MAX)) as u32;
                        }

                        // determine capacity and drop strategy
                        let (mut cap, mut drop_strategy) = (
                            GatewayConfig::default().queue_capacity_default,
                            GatewayConfig::default().queue_drop_strategy,
                        );
                        if let Some(t) = reg.tools.get(&tool_name) {
                            if let Some(c) = t.capabilities.as_ref() {
                                if c.queue_capacity != 0 {
                                    cap = c.queue_capacity as usize;
                                }
                                drop_strategy = c.drop_strategy;
                            }
                        }
                        if cap == 0 {
                            cap = 128;
                        } // 0=unlimited -> 128 default

                        // enqueue with priority
                        // Preserve tenant field for remote routing (used for scope propagation)
                        let tenant_value = if start.tenant.is_empty() {
                            req_scope.clone().unwrap_or_default()
                        } else {
                            start.tenant.clone()
                        };
                        let queued = Queued {
                            invocation_id: invocation_id.clone(),
                            start: StartInvocation {
                                idempotency_key: String::new(),
                                trace_id: String::new(),
                                tenant: tenant_value,
                                ..start.clone()
                            },
                            tx: tx.clone(),
                            enqueued_at: SystemTime::now(),
                            invocation_start: std::time::Instant::now(),
                        };
                        if let Some(q_ref) = reg.queues.get(&tool_name) {
                            let q_arc = q_ref.value().clone();
                            drop(q_ref);
                            let mut q = q_arc.lock().await;
                            if q.len() >= cap {
                                match drop_strategy {
                                    1 => {
                                        q.pop_front();
                                    }
                                    2 => {
                                        if let Some((idx, _)) = q
                                            .iter()
                                            .enumerate()
                                            .max_by_key(|(_, j)| j.start.priority)
                                        {
                                            q.remove(idx);
                                        }
                                    }
                                    _ => {
                                        let _ = tx
                                            .send(Ok(InvokeServerMsg {
                                                msg: Some(invoke_server_msg::Msg::Failure(
                                                    Failure {
                                                        error: Some(Error {
                                                            r#type: error::ErrorType::RateLimited
                                                                as i32,
                                                            message: "queue full".into(),
                                                            details: vec![],
                                                            code: "QUEUE_FULL".into(),
                                                        }),
                                                    },
                                                )),
                                            }))
                                            .await;
                                        break;
                                    }
                                }
                            }
                            // priority insert (lower number = higher priority)
                            let pos = q
                                .iter()
                                .position(|j| queued.start.priority < j.start.priority)
                                .unwrap_or(q.len());
                            if pos == q.len() {
                                q.push_back(queued);
                            } else {
                                q.insert(pos, queued);
                            }
                        }
                        reg.signal_available(&tool_name);
                    }
                    Some(invoke_client_msg::Msg::Upload(u)) => {
                        if let Some(txw) = reg.get_inv_route(&invocation_id) {
                            let _ = txw
                                .send(WorkerServerMsg {
                                    msg: Some(worker_server_msg::Msg::Upload(u)),
                                })
                                .await;
                        }
                    }
                    Some(invoke_client_msg::Msg::Cancel(c)) => {
                        if let Some(txw) = reg.get_inv_route(&invocation_id) {
                            let _ = txw
                                .send(WorkerServerMsg {
                                    msg: Some(worker_server_msg::Msg::Cancel(c)),
                                })
                                .await;
                        } else if started {
                            // still in queue -> remove
                            try_remove_queued(&reg, &tool_name, &invocation_id).await;
                        }
                        break; // terminate stream
                    }
                    Some(invoke_client_msg::Msg::Hb(_)) => {
                        // ignore for now or forward when route established
                        if let Some(txw) = reg.get_inv_route(&invocation_id) {
                            let _ = txw
                                .send(WorkerServerMsg {
                                    msg: Some(worker_server_msg::Msg::Hb(Heartbeat {
                                        at_millis: SystemTime::now()
                                            .duration_since(SystemTime::UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_millis()
                                            as u64,
                                    })),
                                })
                                .await;
                        }
                    }
                    _ => {}
                }
            }

            // Client request stream ended. Do NOT treat as cancel.
            // Many clients (e.g., grpcurl) send a single Start frame and close the
            // request stream while keeping the response stream open. We keep the
            // invocation active and let the dispatcher/worker drive terminal events.
        });

        Ok(Response::new(
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx)) as Self::InvokeStream,
        ))
    }

    async fn resume_invocation(
        &self,
        request: Request<ResumeInvocationRequest>,
    ) -> Result<Response<ResumeInvocationResponse>, Status> {
        let req = request.into_inner();
        let token = req.resume_token.clone();

        // Route to appropriate gateway if backend differs
        match extract_backend_id_from_token(&token) {
            Ok(backend_id) => {
                if backend_id != self.resumable.backend_id() {
                    if let Some(endpoint) = self.mesh.find_gateway_with_backend(&backend_id) {
                        // Forward ResumeInvocation to the owning gateway
                        let chan = tonic::transport::Channel::from_shared(endpoint.clone())
                            .map_err(|e| Status::internal(format!("bad endpoint {endpoint}: {e}")))?
                            .connect_timeout(Duration::from_secs(5))
                            .tcp_keepalive(Some(Duration::from_secs(30)))
                            .http2_keep_alive_interval(Duration::from_secs(20))
                            .keep_alive_timeout(Duration::from_secs(10))
                            .keep_alive_while_idle(true)
                            .connect()
                            .await
                            .map_err(|e| {
                                Status::unavailable(format!("peer unreachable {endpoint}: {e}"))
                            })?;

                        let mut client =
                            crate::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client::new(chan);
                        let resp = client
                            .resume_invocation(crate::utcp::v1::ResumeInvocationRequest {
                                resume_token: token,
                                resume_data: req.resume_data,
                            })
                            .await
                            .map_err(|e| Status::internal(format!("forward resume failed: {e}")))?;
                        return Ok(resp);
                    }
                }
            }
            Err(_) => {
                // Fall through to local attempt
            }
        }

        // Lookup resumable state locally
        let state = self
            .resumable
            .fetch_state(&token)
            .await
            .map_err(|e| Status::internal(format!("backend error: {e}")))?;

        let Some(state) = state else {
            return Ok(Response::new(ResumeInvocationResponse {
                success: false,
                message: "resume token not found or expired".into(),
                invocation_id: String::new(),
            }));
        };

        // Resume invocation: create new invocation with original tool + session + resume data

        // Prepare a new invocation using the original tool + session
        let tool_name = state.tool_name.clone();
        let session_id = state.session_id.clone();

        // Build StartInvocation for the resumed step
        let mut parameters: std::collections::HashMap<String, prost_types::Value> = state
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), json_value_to_prost(v)))
            .collect();

        if !req.resume_data.is_empty() {
            // Attach resume_data as a nested struct at "$resume"
            let fields_bt: std::collections::BTreeMap<_, _> =
                req.resume_data.clone().into_iter().collect();
            parameters.insert(
                "$resume".to_string(),
                prost_types::Value {
                    kind: Some(prost_types::value::Kind::StructValue(prost_types::Struct {
                        fields: fields_bt,
                    })),
                },
            );
        }

        let start = StartInvocation {
            tool_name: tool_name.clone(),
            session_id: session_id.clone(),
            parameters,
            idempotency_key: String::new(),
            trace_id: String::new(),
            tenant: String::new(),
            timeout_ms: 0, // apply default on enqueue
            priority: 0,
            tool_key: String::new(),
        };

        // Enqueue job similar to Invoke path
        self.reg.ensure_tool_runtime(&tool_name);
        self.reg.ensure_dispatcher(&tool_name);
        self.reg.ensure_queue_sweeper(&tool_name);

        let invocation_id = uuid::Uuid::now_v7().to_string();
        let (tx, _rx) = tokio::sync::mpsc::channel::<Result<InvokeServerMsg, Status>>(
            GatewayConfig::default().worker_upstream_channel_capacity,
        );

        // Determine capacity and strategy
        let (mut cap, mut drop_strategy) = (
            GatewayConfig::default().queue_capacity_default,
            GatewayConfig::default().queue_drop_strategy,
        );
        if let Some(t) = self.reg.tools.get(&tool_name) {
            if let Some(c) = t.capabilities.as_ref() {
                if c.queue_capacity != 0 {
                    cap = c.queue_capacity as usize;
                }
                drop_strategy = c.drop_strategy;
            }
        }
        if cap == 0 {
            cap = 128;
        }

        let queued = Queued {
            invocation_id: invocation_id.clone(),
            start,
            tx,
            enqueued_at: SystemTime::now(),
            invocation_start: std::time::Instant::now(),
        };

        if let Some(q_ref) = self.reg.queues.get(&tool_name) {
            let q_arc = q_ref.value().clone();
            drop(q_ref);
            let mut q = q_arc.lock().await;
            if q.len() >= cap {
                match drop_strategy {
                    1 => {
                        q.pop_front();
                    }
                    2 => {
                        if let Some((idx, _)) =
                            q.iter().enumerate().max_by_key(|(_, j)| j.start.priority)
                        {
                            q.remove(idx);
                        }
                    }
                    _ => {
                        return Ok(Response::new(ResumeInvocationResponse {
                            success: false,
                            message: "queue full".into(),
                            invocation_id: String::new(),
                        }));
                    }
                }
            }
            // priority insert (same as invoke: lower number first)
            let pos = q
                .iter()
                .position(|j| queued.start.priority < j.start.priority)
                .unwrap_or(q.len());
            if pos == q.len() {
                q.push_back(queued);
            } else {
                q.insert(pos, queued);
            }
        }
        self.reg.signal_available(&tool_name);

        // Delete the resumable state after resuming
        if let Err(e) = self.resumable.delete_state(&token).await {
            warn!(token=%token, error=%e, "Failed to delete resumable state after resume");
        }

        Ok(Response::new(ResumeInvocationResponse {
            success: true,
            message: String::new(),
            invocation_id,
        }))
    }

    async fn get_invocation_status(
        &self,
        request: Request<GetInvocationStatusRequest>,
    ) -> Result<Response<InvocationStatus>, Status> {
        let req = request.into_inner();
        let token = req.resume_token;

        let state = self
            .resumable
            .fetch_state(&token)
            .await
            .map_err(|e| Status::internal(format!("backend error: {e}")))?;

        if let Some(state) = state {
            let meta: std::collections::HashMap<String, prost_types::Value> = state
                .metadata
                .iter()
                .map(|(k, v)| (k.clone(), json_value_to_prost(v)))
                .collect();

            let to_ts = |secs: u64| {
                Some(Timestamp {
                    seconds: secs as i64,
                    nanos: 0,
                })
            };
            Ok(Response::new(InvocationStatus {
                state: invocation_status::State::Deferred as i32,
                tool_name: state.tool_name,
                deferred_at: to_ts(state.deferred_at),
                expires_at: to_ts(state.expires_at),
                metadata: meta,
            }))
        } else {
            Ok(Response::new(InvocationStatus {
                state: invocation_status::State::Expired as i32,
                tool_name: String::new(),
                deferred_at: None,
                expires_at: None,
                metadata: Default::default(),
            }))
        }
    }
}

#[tonic::async_trait]
impl ToolRuntimeV1 for Gateway {
    type WorkStream =
        Pin<Box<dyn futures::Stream<Item = Result<WorkerServerMsg, Status>> + Send + 'static>>;

    async fn work(
        &self,
        request: Request<tonic::Streaming<WorkerClientMsg>>,
    ) -> Result<Response<Self::WorkStream>, Status> {
        let mut inbound = request.into_inner();
        // Server->worker channel
        let (tx_to_tool, rx_to_tool) = tokio::sync::mpsc::channel::<WorkerServerMsg>(
            GatewayConfig::default().worker_upstream_channel_capacity,
        );
        let reg = self.reg.clone();
        let mesh = self.mesh.clone();

        // Expect Hello first
        let hello = match inbound.message().await {
            Ok(Some(WorkerClientMsg {
                msg: Some(worker_client_msg::Msg::Hello(h)),
            })) => h,
            _ => return Err(Status::invalid_argument("first frame must be WorkerHello")),
        };
        let tool = hello
            .tool
            .ok_or_else(|| Status::invalid_argument("hello.tool missing"))?;
        let tool_name = tool.name.clone();
        let instance_id = hello.instance_id.clone();

        // Upsert tool + instance
        let existed = reg.tools.contains_key(&tool_name);
        reg.tools.insert(tool_name.clone(), tool.clone());
        let per_tool = reg.instances.entry(tool_name.clone()).or_default();
        let exp = SystemTime::now() + std::time::Duration::from_secs(hello.lease_seconds as u64);
        let inst = crate::utcp_registry::ToolInstanceInfo {
            info: tool.clone(),
            instance_id: instance_id.clone(),
            endpoint: "worker".into(),
            lease_expires_at: exp,
        };
        per_tool.insert(instance_id.clone(), inst.clone());
        // Broadcast upsert to mesh immediately so peers learn about this instance
        self.mesh.broadcast_tool_upsert(&inst, hello.lease_seconds);
        let _ = reg.tool_events_tx.send(ToolEvent {
            r#type: if existed {
                tool_event::Type::Updated as i32
            } else {
                tool_event::Type::Added as i32
            },
            tool: Some(tool.clone()),
            instance_id: instance_id.clone(),
        });

        // Broadcast to mesh with mesh:node-id format
        let mesh_inst = crate::utcp_registry::ToolInstanceInfo {
            info: tool.clone(),
            instance_id: instance_id.clone(),
            endpoint: format!("mesh:{id}", id = mesh.node_id()),
            lease_expires_at: exp,
        };
        mesh.broadcast_tool_upsert(&mesh_inst, hello.lease_seconds);

        // Worker upstream bus (tool->server->client)
        let (up_tx, _up_rx) = tokio::sync::broadcast::channel::<InvokeServerMsg>(
            GatewayConfig::default().worker_upstream_channel_capacity,
        );
        // Register worker
        let wr = crate::utcp_registry::WorkerRef {
            id: uuid::Uuid::now_v7().to_string(),
            instance_id: instance_id.clone(),
            tool_name: tool_name.clone(),
            tx_to_tool: tx_to_tool.clone(),
            up_tx: up_tx.clone(),
            busy: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_heartbeat: std::sync::Arc::new(parking_lot::Mutex::new(SystemTime::now())),
        };
        reg.add_worker(&tool_name, wr.clone());
        reg.ensure_dispatcher(&tool_name);
        reg.ensure_queue_sweeper(&tool_name);

        // Reader: tool -> server: broadcast upstream events; update heartbeat
        let reg2 = reg.clone();
        let mesh2 = mesh.clone();
        let tool_name2 = tool_name.clone();
        let instance_id2 = instance_id.clone();
        tokio::spawn(async move {
            while let Ok(opt) = inbound.message().await {
                let Some(msg) = opt else {
                    break;
                };
                match msg.msg {
                    // Ignore extra Hello frames on an established stream (single tool per client instance)
                    Some(worker_client_msg::Msg::Hello(_)) => {}
                    Some(worker_client_msg::Msg::Hb(_)) => {
                        *wr.last_heartbeat.lock() = SystemTime::now();
                    }
                    Some(worker_client_msg::Msg::Started(s)) => {
                        let _ = up_tx.send(InvokeServerMsg {
                            msg: Some(invoke_server_msg::Msg::Started(s)),
                        });
                    }
                    Some(worker_client_msg::Msg::Partial(p)) => {
                        let _ = up_tx.send(InvokeServerMsg {
                            msg: Some(invoke_server_msg::Msg::Partial(p)),
                        });
                    }
                    Some(worker_client_msg::Msg::Log(l)) => {
                        let _ = up_tx.send(InvokeServerMsg {
                            msg: Some(invoke_server_msg::Msg::Log(l)),
                        });
                    }
                    Some(worker_client_msg::Msg::Output(o)) => {
                        let _ = up_tx.send(InvokeServerMsg {
                            msg: Some(invoke_server_msg::Msg::Output(o)),
                        });
                    }
                    Some(worker_client_msg::Msg::Failure(f)) => {
                        let _ = up_tx.send(InvokeServerMsg {
                            msg: Some(invoke_server_msg::Msg::Failure(f)),
                        });
                    }
                    Some(worker_client_msg::Msg::Metrics(m)) => {
                        let _ = up_tx.send(InvokeServerMsg {
                            msg: Some(invoke_server_msg::Msg::Metrics(m)),
                        });
                    }
                    _ => {}
                }
            }
            // cleanup on disconnect: local + mesh broadcast
            reg2.remove_workers_by_instance(&tool_name2, &instance_id2);
            if let Some(map) = reg2.instances.get(&tool_name2) {
                map.value().remove(&instance_id2);
            }
            let _ = reg2.tool_events_tx.send(ToolEvent {
                r#type: tool_event::Type::Removed as i32,
                tool: Some(tool.clone()),
                instance_id: instance_id.clone(),
            });

            // Broadcast removal to mesh peers (instant deregistration)
            mesh2.broadcast_tool_remove(&tool_name2, &instance_id2);
            tracing::info!(tool=%tool_name2, instance_id=%instance_id2, "worker disconnected, broadcasted removal to mesh");
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx_to_tool).map(Ok);
        Ok(Response::new(Box::pin(stream) as Self::WorkStream))
    }
}

#[tonic::async_trait]
impl ContextStoreV1 for CtxStore {
    async fn park_context(
        &self,
        request: Request<ParkContextRequest>,
    ) -> Result<Response<ParkContextResponse>, Status> {
        let req = request.into_inner();
        let key = (req.session_id, req.key);
        if let Some(data) = req.data {
            self.store.insert(key, data);
            Ok(Response::new(ParkContextResponse {
                success: true,
                message: String::new(),
            }))
        } else {
            Ok(Response::new(ParkContextResponse {
                success: false,
                message: "missing data".into(),
            }))
        }
    }

    async fn fetch_context(
        &self,
        request: Request<FetchContextRequest>,
    ) -> Result<Response<FetchContextResponse>, Status> {
        let req = request.into_inner();
        let key = (req.session_id, req.key);
        if let Some(v) = self.store.get(&key) {
            Ok(Response::new(FetchContextResponse {
                found: true,
                data: Some(v.value().clone()),
                message: String::new(),
            }))
        } else {
            Ok(Response::new(FetchContextResponse {
                found: false,
                data: None,
                message: String::new(),
            }))
        }
    }

    async fn delete_context(
        &self,
        request: Request<DeleteContextRequest>,
    ) -> Result<Response<DeleteContextResponse>, Status> {
        let req = request.into_inner();
        let key = (req.session_id, req.key);
        let removed = self.store.remove(&key).is_some();
        Ok(Response::new(DeleteContextResponse {
            success: removed,
            message: String::new(),
        }))
    }
}
