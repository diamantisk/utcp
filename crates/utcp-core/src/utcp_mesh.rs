//! UTCP Mesh Implementation
//!
//! This module contains the mesh gossip implementation for distributed tool discovery
//! and routing across multiple gateway nodes.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use dashmap::DashMap;
use futures::stream::StreamExt as _;
use tokio::{
    sync::{broadcast, mpsc},
    time::sleep,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::mesh_routing::RoutingTable;
use crate::utcp_gateway::{now_ts, GatewayConfig, MeshMode};
use crate::utcp_registry::Registry;

#[derive(Clone)]
pub struct MeshHub {
    node_id: String,
    reg: Registry,
    peers: Arc<DashMap<String, crate::mesh::v1::Peer>>,
    tx: broadcast::Sender<crate::mesh::v1::MeshMessage>,
    seen: Arc<DashMap<String, std::time::Instant>>,
    public_endpoint: String,
    /// Persistent gRPC channels per peer (for remote invoke routing)
    channels: Arc<DashMap<String, tonic::transport::Channel>>,
    /// Backend ID → gateway node_ids mapping (for resumable routing)
    backend_to_gateways: Arc<DashMap<String, Vec<String>>>,
    /// Storage backend IDs this gateway hosts
    local_backend_ids: Vec<String>,
    /// Multi-hop routing table
    routing_table: Arc<RoutingTable>,
    /// Mesh operating mode (full vs edge)
    mesh_mode: MeshMode,
}

impl MeshHub {
    pub fn new(reg: Registry) -> Self {
        let config = GatewayConfig::default();
        let (tx, _rx) = broadcast::channel(config.mesh_channel_capacity);
        let node_id = std::env::var("UTCP_NODE_ID")
            .unwrap_or_else(|_| format!("node-{}", uuid::Uuid::now_v7()));
        let public_endpoint = std::env::var("UTCP_PUBLIC_ENDPOINT").unwrap_or_else(|_| {
            // derive from UTCP_ADDR for local demos
            let addr = std::env::var("UTCP_ADDR").unwrap_or_else(|_| "0.0.0.0:50051".to_string());
            let ep = if addr.starts_with("http://") || addr.starts_with("https://") {
                addr
            } else {
                format!("http://{addr}")
            };
            ep.replace("0.0.0.0", "127.0.0.1")
        });

        // Parse local backend IDs from UTCP_STORAGE_BACKEND_IDS (comma-separated)
        let local_backend_ids = std::env::var("UTCP_STORAGE_BACKEND_IDS")
            .unwrap_or_else(|_| format!("backend-{node_id}"))
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let routing_table = Arc::new(RoutingTable::new(node_id.clone()));
        let mesh_mode = config.mesh_mode;

        info!(
            node_id=%node_id,
            endpoint=%public_endpoint,
            mode=?mesh_mode,
            "mesh hub initialized"
        );

        Self {
            node_id,
            reg,
            peers: Default::default(),
            tx,
            seen: Default::default(),
            public_endpoint,
            channels: Default::default(),
            backend_to_gateways: Default::default(),
            local_backend_ids,
            routing_table,
            mesh_mode,
        }
    }

    /// Get routing table for multi-hop routing
    pub fn routing_table(&self) -> &Arc<RoutingTable> {
        &self.routing_table
    }

    /// Get mesh operating mode
    pub fn mesh_mode(&self) -> MeshMode {
        self.mesh_mode
    }

    /// Apply a membership snapshot (peers + tool instances) into local state
    fn apply_membership_snapshot(&self, snapshot: &crate::mesh::v1::MembershipSnapshot) {
        // Update backend mapping + peers
        for p in &snapshot.peers {
            if p.node_id != self.node_id {
                self.update_backend_mapping(p);
                self.peers.insert(p.node_id.clone(), p.clone());
            }
        }

        // Apply tool instances into registry
        for ti in &snapshot.tool_instances {
            let tool_name = ti.tool_name.clone();
            let tool_info = self
                .reg
                .tools
                .get(&tool_name)
                .map(|e| e.clone())
                .unwrap_or_else(|| crate::utcp::v1::ToolInfo {
                    name: tool_name.clone(),
                    version: ti.version.clone(),
                    provider: ti.dc.clone(),
                    tags: ti.tags.clone(),
                    ..Default::default()
                });
            self.reg.tools.insert(tool_name.clone(), tool_info.clone());
            let per_tool = self.reg.instances.entry(tool_name.clone()).or_default();
            let exp = SystemTime::now() + Duration::from_secs(300);
            per_tool.insert(
                ti.instance_id.clone(),
                crate::utcp_registry::ToolInstanceInfo {
                    info: tool_info,
                    instance_id: ti.instance_id.clone(),
                    endpoint: ti.endpoint.clone(),
                    lease_expires_at: exp,
                },
            );
            self.reg.signal_available(&tool_name);
        }
    }

    pub fn broadcast_tool_upsert(
        &self,
        inst: &crate::utcp_registry::ToolInstanceInfo,
        lease_seconds: u32,
    ) {
        use crate::mesh::v1::{MeshMessage, ToolInstance, ToolUpsert};
        let msg_id = uuid::Uuid::now_v7().to_string();
        let m = MeshMessage {
            msg_id,
            origin_id: self.node_id.clone(),
            msg: Some(crate::mesh::v1::mesh_message::Msg::ToolUpsert(ToolUpsert {
                instance: Some(ToolInstance {
                    tool_name: inst.info.name.clone(),
                    instance_id: inst.instance_id.clone(),
                    // Always advertise via mesh routing endpoint so remotes can route
                    endpoint: format!("mesh:{}", self.node_id),
                    version: inst.info.version.clone(),
                    dc: inst.info.provider.clone(), // reuse provider if dc is not tracked
                    zone: String::new(),
                    max_concurrency: inst
                        .info
                        .capabilities
                        .as_ref()
                        .map(|c| c.max_concurrency)
                        .unwrap_or(0),
                    stateful: false,
                    tags: inst.info.tags.clone(),
                    lease_expires_at: Some(now_ts()),
                    endpoint_kind: crate::mesh::v1::tool_instance::EndpointKind::Gateway as i32,
                }),
                lease_seconds,
            })),
        };
        let _ = self.tx.send(m);
    }

    pub fn broadcast_tool_remove(&self, tool_name: &str, instance_id: &str) {
        use crate::mesh::v1::{MeshMessage, ToolRemove};
        let msg_id = uuid::Uuid::now_v7().to_string();
        let m = MeshMessage {
            msg_id,
            origin_id: self.node_id.clone(),
            msg: Some(crate::mesh::v1::mesh_message::Msg::ToolRemove(ToolRemove {
                tool_name: tool_name.to_string(),
                instance_id: instance_id.to_string(),
            })),
        };
        let _ = self.tx.send(m);
    }

    pub fn node_id(&self) -> String {
        self.node_id.clone()
    }
    pub fn public_ep(&self) -> String {
        self.public_endpoint.clone()
    }

    /// Get persistent channel for a peer node (for remote routing)
    pub fn get_peer_channel(&self, peer_node_id: &str) -> Option<tonic::transport::Channel> {
        self.channels.get(peer_node_id).map(|e| e.value().clone())
    }

    /// Number of currently connected peers (channels established)
    pub fn connected_peers(&self) -> usize {
        self.channels.len()
    }

    /// Best-effort, on-demand membership refresh from connected peers.
    /// Returns the number of tool instances seen in the last applied snapshot.
    ///
    /// This is used as a lazy anti-entropy mechanism for discovery calls
    /// (e.g., ListTools) to converge quickly after join in constrained envs.
    pub async fn refresh_membership_now(&self) -> usize {
        let mut applied = 0usize;
        for entry in self.channels.iter() {
            let node_id = entry.key().clone();
            let ch = entry.value().clone();
            let mut client =
                crate::mesh::v1::mesh_gossip_v1_client::MeshGossipV1Client::new(ch.clone());
            match client
                .get_membership(crate::mesh::v1::GetMembershipRequest {})
                .await
            {
                Ok(resp) => {
                    let snapshot = resp.into_inner();
                    applied = snapshot.tool_instances.len();
                    self.apply_membership_snapshot(&snapshot);
                    tracing::info!(peer=%node_id, tools=%applied, peers=%snapshot.peers.len(), "mesh: lazy membership refresh applied");
                    break; // one peer is enough to converge for discovery
                }
                Err(e) => {
                    tracing::warn!(peer=%node_id, error=%e.to_string(), "mesh: lazy membership refresh failed");
                    continue;
                }
            }
        }
        applied
    }

    /// Get local storage backend IDs this gateway hosts
    pub fn local_backend_ids(&self) -> Vec<String> {
        self.local_backend_ids.clone()
    }

    /// Find gateway node that hosts a specific storage backend
    ///
    /// Returns the endpoint of a gateway that hosts the given backend_id.
    /// Used for routing resume requests without sticky sessions.
    pub fn find_gateway_with_backend(&self, backend_id: &str) -> Option<String> {
        if let Some(gateways) = self.backend_to_gateways.get(backend_id) {
            // Return first available gateway (could add load balancing later)
            for node_id in gateways.value() {
                if let Some(peer) = self.peers.get(node_id) {
                    return Some(peer.endpoint.clone());
                }
            }
        }
        None
    }

    /// Update backend→gateway mapping when receiving peer info
    ///
    /// Called when processing NodeHello or JoinResponse messages.
    fn update_backend_mapping(&self, peer: &crate::mesh::v1::Peer) {
        let node_id = &peer.node_id;

        // Remove this node from all backend mappings (cleanup)
        for mut entry in self.backend_to_gateways.iter_mut() {
            entry.value_mut().retain(|id| id != node_id);
        }

        // Add node to each backend it advertises
        for backend_id in &peer.storage_backend_ids {
            self.backend_to_gateways
                .entry(backend_id.clone())
                .or_default()
                .push(node_id.clone());
        }
    }

    /// Cleanup stale entries from mesh seen cache (TTL-based eviction)
    pub fn start_seen_cleanup(&self) {
        let seen = self.seen.clone();
        tokio::spawn(async move {
            let config = crate::utcp_gateway::GatewayConfig::default();
            let ttl = Duration::from_secs(config.mesh_seen_ttl_secs);
            loop {
                sleep(Duration::from_secs(config.mesh_sweep_interval_secs)).await;
                let now = std::time::Instant::now();
                let mut removed = 0;
                seen.retain(|_k, v| {
                    let age = now.duration_since(*v);
                    if age > ttl {
                        removed += 1;
                        false
                    } else {
                        true
                    }
                });
                if removed > 0 {
                    tracing::info!(removed=%removed, "mesh: swept stale seen cache entries");
                }
            }
        });
    }

    /// Periodic refresh of local tools to mesh peers (prevents expiration)
    pub fn start_periodic_tool_refresh(&self) {
        let reg = self.reg.clone();
        let tx = self.tx.clone();
        let node_id = self.node_id.clone();

        tokio::spawn(async move {
            // Refresh every 2 minutes (lease is 5 minutes, so we have 3min buffer)
            let refresh_interval = Duration::from_secs(120);
            loop {
                sleep(refresh_interval).await;

                let mut refreshed = 0;
                for per_tool in reg.instances.iter() {
                    for inst in per_tool.value().iter() {
                        if inst.endpoint == "worker" {
                            // Broadcast tool refresh to mesh
                            use crate::mesh::v1::{MeshMessage, ToolInstance, ToolUpsert};
                            let msg_id = uuid::Uuid::now_v7().to_string();
                            let m = MeshMessage {
                                msg_id,
                                origin_id: node_id.clone(),
                                msg: Some(crate::mesh::v1::mesh_message::Msg::ToolUpsert(ToolUpsert {
                                    instance: Some(ToolInstance {
                                        tool_name: inst.info.name.clone(),
                                        instance_id: inst.instance_id.clone(),
                                        endpoint: format!("mesh:{node_id}"),
                                        version: inst.info.version.clone(),
                                        dc: inst.info.provider.clone(),
                                        zone: String::new(),
                                        max_concurrency: inst.info.capabilities.as_ref().map(|c| c.max_concurrency).unwrap_or(0),
                                        stateful: false,
                                        tags: inst.info.tags.clone(),
                                        lease_expires_at: Some(now_ts()),
                                        endpoint_kind: crate::mesh::v1::tool_instance::EndpointKind::Gateway as i32,
                                    }),
                                    lease_seconds: 300, // 5 min lease refresh
                                })),
                            };
                            let _ = tx.send(m);
                            refreshed += 1;
                        }
                    }
                }

                if refreshed > 0 {
                    tracing::debug!(tools=%refreshed, "mesh: refreshed tool leases");
                }
            }
        });
    }

    /// Apply ToolUpsert/ToolRemove from mesh bus to local registry
    pub fn start_apply_loop(&self) {
        let mut rx = self.tx.subscribe();
        let reg = self.reg.clone();
        let mesh_routing_table = self.routing_table.clone();
        let mesh_hub = self.clone();
        let node_id = self.node_id.clone();
        tokio::spawn(async move {
            use crate::mesh::v1::mesh_message::Msg;
            while let Ok(m) = rx.recv().await {
                match m.msg {
                    Some(Msg::Hello(h)) => {
                        // NodeHello: a peer has joined the mesh
                        // Skip if this message originated from us (prevent broadcast loops)
                        if m.origin_id == node_id {
                            continue;
                        }

                        if let Some(peer) = h.self_ {
                            if peer.node_id != node_id
                                && mesh_hub.mesh_mode() == MeshMode::Full
                                && mesh_hub.channels.get(&peer.node_id).is_none()
                            {
                                // Auto-connect to the new peer
                                tracing::info!(
                                    peer=%peer.node_id,
                                    endpoint=%peer.endpoint,
                                    from=%m.origin_id,
                                    "mesh: received NodeHello - auto-connecting to new peer"
                                );
                                mesh_hub.spawn_peer(peer.endpoint.clone());
                            }
                        }
                    }
                    Some(Msg::ToolUpsert(u)) => {
                        if let Some(inst) = u.instance {
                            let tool_name = inst.tool_name.clone();
                            // Upsert ToolInfo
                            let tool_info = reg
                                .tools
                                .get(&tool_name)
                                .map(|e| e.clone())
                                .unwrap_or_else(|| crate::utcp::v1::ToolInfo {
                                    name: tool_name.clone(),
                                    version: inst.version.clone(),
                                    provider: inst.dc.clone(),
                                    tags: inst.tags.clone(),
                                    ..Default::default()
                                });
                            reg.tools.insert(tool_name.clone(), tool_info.clone());
                            // Upsert instance with lease
                            let per_tool = reg.instances.entry(tool_name.clone()).or_default();
                            let exp =
                                SystemTime::now() + Duration::from_secs(u.lease_seconds as u64);
                            per_tool.insert(
                                inst.instance_id.clone(),
                                crate::utcp_registry::ToolInstanceInfo {
                                    info: tool_info,
                                    instance_id: inst.instance_id.clone(),
                                    endpoint: inst.endpoint.clone(), // gateway URL of remote node
                                    lease_expires_at: exp,
                                },
                            );
                            reg.signal_available(&tool_name);
                        }
                    }
                    Some(Msg::ToolRemove(r)) => {
                        if let Some(map) = reg.instances.get(&r.tool_name) {
                            map.value().remove(&r.instance_id);
                        }
                    }
                    Some(Msg::RoutingUpdate(u)) => {
                        // Update our distance-vector routing table
                        mesh_routing_table.process_update(&u.from_node, u.routes);
                    }

                    _ => {}
                }
            }
        });
    }

    /// Connect to peers from env UTCP_PEERS (comma-separated URLs), Join + Gossip bidi streams
    pub fn start_from_env(&self) {
        if let Ok(list) = std::env::var("UTCP_PEERS") {
            for ep in list.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
                self.spawn_peer(ep.to_string());
            }
        }
    }

    pub fn spawn_peer(&self, endpoint: String) {
        let node_id = self.node_id.clone();
        let tx_bus = self.tx.clone();
        let public_ep = self.public_endpoint.clone();
        let reg = self.reg.clone();
        let channels = self.channels.clone();
        let peers = self.peers.clone();
        let local_backends = self.local_backend_ids.clone();
        let mesh_hub = self.clone();

        tokio::spawn(async move {
            let mut backoff_ms: u64 = 1000;
            loop {
                match tonic::transport::Channel::from_shared(endpoint.clone()) {
                    Ok(builder) => {
                        match builder
                            .connect_timeout(Duration::from_secs(5))
                            .tcp_keepalive(Some(Duration::from_secs(30)))
                            .http2_keep_alive_interval(Duration::from_secs(20))
                            .keep_alive_while_idle(true)
                            .keep_alive_timeout(Duration::from_secs(10))
                            .connect()
                            .await
                        {
                            Ok(channel) => {
                                let mut client =
                                    crate::mesh::v1::mesh_gossip_v1_client::MeshGossipV1Client::new(
                                        channel.clone(),
                                    );

                                // Join to get peer info
                                let (peer_node_id, join_peers) = match client
                                    .join(crate::mesh::v1::JoinRequest {
                                        node_id: node_id.clone(),
                                        endpoint: public_ep.clone(),
                                        version: "1".into(),
                                        dc: String::new(),
                                        zone: String::new(),
                                        storage_backend_ids: local_backends.clone(),
                                    })
                                    .await
                                {
                                    Ok(resp) => {
                                        // Extract the actual peer's node_id by finding the peer whose endpoint matches what we connected to
                                        let peer_list = resp.into_inner().peers;

                                        // Update backend mappings for all received peers
                                        for received_peer in &peer_list {
                                            if received_peer.node_id != node_id {
                                                mesh_hub.update_backend_mapping(received_peer);
                                                peers.insert(
                                                    received_peer.node_id.clone(),
                                                    received_peer.clone(),
                                                );
                                            }
                                        }

                                        let peer_opt =
                                            peer_list.iter().find(|p| p.endpoint == endpoint);

                                        let peer_node_id = if let Some(found_peer) = peer_opt {
                                            // Found the peer in the response - use its actual node_id
                                            found_peer.node_id.clone()
                                        } else {
                                            // Fallback: use endpoint as key if not found
                                            tracing::warn!(endpoint=%endpoint, "mesh: could not find peer node_id in Join response, using endpoint as fallback");
                                            endpoint.clone()
                                        };

                                        (peer_node_id, peer_list)
                                    }
                                    Err(_) => {
                                        tracing::warn!(endpoint=%endpoint, "mesh: join failed");
                                        continue;
                                    }
                                };

                                // Store persistent channel
                                channels.insert(peer_node_id.clone(), channel);
                                tracing::info!(endpoint=%endpoint, peer_node_id=%peer_node_id, "mesh: connected to peer, stored channel");

                                // Add direct route to routing table
                                mesh_hub
                                    .routing_table
                                    .add_direct_route(peer_node_id.clone());

                                // Eager membership sync: fetch peer's snapshot and apply locally
                                match client
                                    .get_membership(crate::mesh::v1::GetMembershipRequest {})
                                    .await
                                {
                                    Ok(resp) => {
                                        let snapshot = resp.into_inner();
                                        mesh_hub.apply_membership_snapshot(&snapshot);
                                        tracing::info!(endpoint=%endpoint, tools=%snapshot.tool_instances.len(), peers=%snapshot.peers.len(), "mesh: applied membership snapshot");
                                    }
                                    Err(e) => {
                                        tracing::warn!(endpoint=%endpoint, error=%e.to_string(), "mesh: get_membership failed");
                                    }
                                }

                                // Eager membership sync: fetch peer's snapshot and apply locally
                                match client
                                    .get_membership(crate::mesh::v1::GetMembershipRequest {})
                                    .await
                                {
                                    Ok(resp) => {
                                        let snapshot = resp.into_inner();
                                        // Update backend mapping for peers
                                        for p in &snapshot.peers {
                                            if p.node_id != node_id {
                                                mesh_hub.update_backend_mapping(p);
                                                peers.insert(p.node_id.clone(), p.clone());
                                            }
                                        }
                                        // Apply tool instances
                                        for ti in &snapshot.tool_instances {
                                            let tool_name = ti.tool_name.clone();
                                            let tool_info = reg
                                                .tools
                                                .get(&tool_name)
                                                .map(|e| e.clone())
                                                .unwrap_or_else(|| crate::utcp::v1::ToolInfo {
                                                    name: tool_name.clone(),
                                                    version: ti.version.clone(),
                                                    provider: ti.dc.clone(),
                                                    tags: ti.tags.clone(),
                                                    ..Default::default()
                                                });
                                            reg.tools.insert(tool_name.clone(), tool_info.clone());
                                            let per_tool =
                                                reg.instances.entry(tool_name.clone()).or_default();
                                            let exp = SystemTime::now() + Duration::from_secs(300);
                                            per_tool.insert(
                                                ti.instance_id.clone(),
                                                crate::utcp_registry::ToolInstanceInfo {
                                                    info: tool_info,
                                                    instance_id: ti.instance_id.clone(),
                                                    endpoint: ti.endpoint.clone(),
                                                    lease_expires_at: exp,
                                                },
                                            );
                                            reg.signal_available(&tool_name);
                                        }
                                        tracing::info!(endpoint=%endpoint, tools=%snapshot.tool_instances.len(), peers=%snapshot.peers.len(), "mesh: applied membership snapshot");
                                    }
                                    Err(e) => {
                                        tracing::warn!(endpoint=%endpoint, error=%e.to_string(), "mesh: get_membership failed");
                                    }
                                }

                                // In Full mode, auto-connect to any other peers from the join response
                                if mesh_hub.mesh_mode() == crate::utcp_gateway::MeshMode::Full {
                                    for p in join_peers.iter() {
                                        if p.node_id != node_id
                                            && channels.get(&p.node_id).is_none()
                                        {
                                            tracing::info!(peer=%p.node_id, endpoint=%p.endpoint, "mesh: auto-connecting to discovered peer");
                                            mesh_hub.spawn_peer(p.endpoint.clone());
                                        }
                                    }
                                }

                                // Initial sync: broadcast all local tools to this peer
                                for per_tool in reg.instances.iter() {
                                    for inst in per_tool.value().iter() {
                                        if inst.endpoint == "worker" {
                                            // Broadcast local worker tools
                                            use crate::mesh::v1::{
                                                MeshMessage, ToolInstance, ToolUpsert,
                                            };
                                            let msg_id = uuid::Uuid::now_v7().to_string();
                                            let m = MeshMessage {
                                                msg_id,
                                                origin_id: node_id.clone(),
                                                msg: Some(crate::mesh::v1::mesh_message::Msg::ToolUpsert(ToolUpsert {
                                                    instance: Some(ToolInstance {
                                                        tool_name: inst.info.name.clone(),
                                                        instance_id: inst.instance_id.clone(),
                                                        endpoint: format!("mesh:{node_id}"), // mesh:node-id format
                                                        version: inst.info.version.clone(),
                                                        dc: inst.info.provider.clone(),
                                                        zone: String::new(),
                                                        max_concurrency: inst.info.capabilities.as_ref().map(|c| c.max_concurrency).unwrap_or(0),
                                                        stateful: false,
                                                        tags: inst.info.tags.clone(),
                                                        lease_expires_at: Some(now_ts()),
                                                        endpoint_kind: crate::mesh::v1::tool_instance::EndpointKind::Gateway as i32,
                                                    }),
                                                    lease_seconds: 300, // 5 min initial lease
                                                })),
                                            };
                                            let _ = tx_bus.send(m);
                                        }
                                    }
                                }
                                tracing::info!(endpoint=%endpoint, "mesh: sent initial tool sync");

                                // Local-origin messages -> peer
                                let (out_tx, out_rx) =
                                    mpsc::channel::<crate::mesh::v1::MeshMessage>(256);
                                let mut sub = tx_bus.subscribe();
                                tokio::spawn(async move {
                                    while let Ok(m) = sub.recv().await {
                                        // Forward all messages (dedup + loop prevention handled by msg_id on receivers)
                                        if out_tx.send(m).await.is_err() {
                                            break;
                                        }
                                    }
                                });
                                let outgoing = ReceiverStream::new(out_rx);

                                // Open bidi gossip
                                match client.gossip(outgoing).await {
                                    Ok(resp) => {
                                        let mut inbound = resp.into_inner();
                                        while let Ok(opt) = inbound.message().await {
                                            if let Some(m) = opt {
                                                if m.origin_id != node_id {
                                                    let _ = tx_bus.send(m);
                                                }
                                            } else {
                                                break;
                                            }
                                        }
                                        tracing::warn!(endpoint=%endpoint, "mesh: gossip stream ended");
                                    }
                                    Err(e) => {
                                        tracing::warn!(endpoint=%endpoint, error=%e.to_string(), "mesh: gossip failed");
                                    }
                                }

                                // Connection lost - remove channel and cleanup peer's tools
                                channels.remove(&peer_node_id);

                                // Remove routes that used this peer as next_hop (including direct route)
                                mesh_hub.routing_table.remove_routes_via(&peer_node_id);

                                // Remove all tool instances from this peer (instant cleanup)
                                let peer_endpoint = format!("mesh:{peer_node_id}");
                                let mut removed_count = 0;
                                for per_tool in reg.instances.iter() {
                                    let tool_name = per_tool.key().clone();
                                    let instances_to_remove: Vec<String> = per_tool
                                        .value()
                                        .iter()
                                        .filter(|entry| entry.value().endpoint == peer_endpoint)
                                        .map(|entry| entry.key().clone())
                                        .collect();

                                    for instance_id in instances_to_remove {
                                        per_tool.value().remove(&instance_id);
                                        removed_count += 1;
                                        tracing::debug!(tool=%tool_name, instance_id=%instance_id, peer=%peer_node_id, "removed peer tool instance");
                                    }
                                }

                                if removed_count > 0 {
                                    tracing::info!(endpoint=%endpoint, peer=%peer_node_id, removed=%removed_count, "mesh: disconnected, cleaned up peer tools");
                                } else {
                                    tracing::info!(endpoint=%endpoint, peer=%peer_node_id, "mesh: disconnected, will reconnect");
                                }
                                backoff_ms = 1000; // Reset backoff on successful connection
                            }
                            Err(e) => {
                                tracing::warn!(endpoint=%endpoint, error=%e.to_string(), "mesh: connect failed, will retry");
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(endpoint=%endpoint, error=%e.to_string(), "mesh: invalid endpoint");
                        return; // Don't retry invalid endpoints
                    }
                }
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(20_000);
            }
        });
    }

    /// Periodic anti-entropy: reconcile state with connected peers
    pub fn start_anti_entropy(&self) {
        let channels = self.channels.clone();
        let mesh = self.clone();
        // Read interval from env; 0 disables
        let interval_secs = std::env::var("UTCP_MESH_ANTI_ENTROPY_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        if interval_secs == 0 {
            return;
        }
        tokio::spawn(async move {
            let dur = Duration::from_secs(interval_secs);
            loop {
                sleep(dur).await;
                for entry in channels.iter() {
                    let node_id = entry.key().clone();
                    let ch = entry.value().clone();
                    let mut client =
                        crate::mesh::v1::mesh_gossip_v1_client::MeshGossipV1Client::new(ch.clone());
                    if let Ok(resp) = client
                        .get_membership(crate::mesh::v1::GetMembershipRequest {})
                        .await
                    {
                        let snapshot = resp.into_inner();
                        mesh.apply_membership_snapshot(&snapshot);
                        tracing::debug!(peer=%node_id, tools=%snapshot.tool_instances.len(), peers=%snapshot.peers.len(), "mesh: anti-entropy applied");
                    }
                }
            }
        });
    }
}

use async_stream::try_stream;
use futures::Stream;
use std::pin::Pin;

#[tonic::async_trait]
impl crate::mesh::v1::mesh_gossip_v1_server::MeshGossipV1 for MeshHub {
    async fn join(
        &self,
        request: Request<crate::mesh::v1::JoinRequest>,
    ) -> Result<Response<crate::mesh::v1::JoinResponse>, Status> {
        let j = request.into_inner();
        let peer = crate::mesh::v1::Peer {
            node_id: j.node_id.clone(),
            endpoint: j.endpoint.clone(),
            version: j.version,
            dc: j.dc,
            zone: j.zone,
            seen_at: Some(now_ts()),
            storage_backend_ids: j.storage_backend_ids.clone(),
        };

        // Update backend→gateway mapping
        self.update_backend_mapping(&peer);

        self.peers.insert(j.node_id.clone(), peer.clone());

        // Broadcast NodeHello to inform other connected peers about this new peer
        // so they can auto-connect in Full mode
        if self.mesh_mode == MeshMode::Full {
            use crate::mesh::v1::{MeshMessage, NodeHello};
            let msg_id = uuid::Uuid::now_v7().to_string();
            let hello_msg = MeshMessage {
                msg_id,
                origin_id: self.node_id.clone(),
                msg: Some(crate::mesh::v1::mesh_message::Msg::Hello(NodeHello {
                    self_: Some(peer.clone()),
                    tools: vec![], // Will be announced via ToolUpsert later
                })),
            };
            let _ = self.tx.send(hello_msg);
            tracing::info!(peer=%j.node_id, "mesh: broadcasting NodeHello for new peer");
        }

        // Collect all known peers and add ourselves to the response
        let mut peers: Vec<_> = self.peers.iter().map(|e| e.value().clone()).collect();

        // Include ourselves in the response so clients can identify us by endpoint
        let self_peer = crate::mesh::v1::Peer {
            node_id: self.node_id.clone(),
            endpoint: self.public_endpoint.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            dc: String::new(),
            zone: String::new(),
            seen_at: Some(now_ts()),
            storage_backend_ids: self.local_backend_ids.clone(),
        };
        peers.push(self_peer);

        Ok(Response::new(crate::mesh::v1::JoinResponse { peers }))
    }

    type GossipStream = Pin<
        Box<
            dyn Stream<Item = Result<crate::mesh::v1::MeshMessage, Status>> + Send + Sync + 'static,
        >,
    >;
    async fn gossip(
        &self,
        request: Request<tonic::Streaming<crate::mesh::v1::MeshMessage>>,
    ) -> Result<Response<Self::GossipStream>, Status> {
        let mut inbound = request.into_inner();
        let mut rx = self.tx.subscribe();
        // Use separate clones for the spawned reader and the outbound stream to avoid move errors
        let node_id_spawn = self.node_id.clone();
        let _node_id_stream = self.node_id.clone();
        let tx = self.tx.clone();
        let seen = self.seen.clone();

        // Reader task: dedup by msg_id and rebroadcast
        tokio::spawn(async move {
            while let Some(next) = inbound.next().await {
                match next {
                    Ok(msg) => {
                        if msg.origin_id == node_id_spawn {
                            continue;
                        }
                        let key = msg.msg_id.clone();
                        let first_seen = seen
                            .insert(key.clone(), std::time::Instant::now())
                            .is_none();
                        if first_seen {
                            let _ = tx.send(msg);
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        // Outbound stream to this peer
        let stream = try_stream! {
            loop {
                match rx.recv().await {
                    Ok(m) => {
                        // Forward all messages; peers deduplicate via msg_id on receive
                        yield m;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(lag=n, "mesh gossip stream lagged");
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        };
        Ok(Response::new(Box::pin(stream) as Self::GossipStream))
    }

    async fn get_membership(
        &self,
        _request: Request<crate::mesh::v1::GetMembershipRequest>,
    ) -> Result<Response<crate::mesh::v1::MembershipSnapshot>, Status> {
        let peers: Vec<_> = self.peers.iter().map(|e| e.value().clone()).collect();
        // Snapshot tool instances from registry
        let mut tool_instances: Vec<crate::mesh::v1::ToolInstance> = Vec::new();
        for per_tool in self.reg.instances.iter() {
            for inst in per_tool.value().iter() {
                let ti = crate::mesh::v1::ToolInstance {
                    tool_name: inst.info.name.clone(),
                    instance_id: inst.instance_id.clone(),
                    endpoint: inst.endpoint.clone(),
                    version: inst.info.version.clone(),
                    dc: inst.info.provider.clone(),
                    zone: String::new(),
                    max_concurrency: inst
                        .info
                        .capabilities
                        .as_ref()
                        .map(|c| c.max_concurrency)
                        .unwrap_or(0),
                    stateful: false,
                    tags: inst.info.tags.clone(),
                    lease_expires_at: Some(now_ts()),
                    endpoint_kind: crate::mesh::v1::tool_instance::EndpointKind::Gateway as i32,
                };
                tool_instances.push(ti);
            }
        }
        Ok(Response::new(crate::mesh::v1::MembershipSnapshot {
            peers,
            tool_instances,
        }))
    }
}

impl MeshHub {
    /// Periodically broadcast routing updates (distance vector) to peers
    pub fn start_routing_broadcasts(&self) {
        let tx = self.tx.clone();
        let node_id = self.node_id.clone();
        let rt = self.routing_table.clone();
        tokio::spawn(async move {
            let interval = Duration::from_secs(5);
            loop {
                tokio::time::sleep(interval).await;
                let routes = rt
                    .get_all_routes()
                    .into_iter()
                    .map(|r| crate::mesh::v1::RouteEntry {
                        node_id: r.node_id,
                        distance: r.distance,
                        next_hop: r.next_hop,
                    })
                    .collect::<Vec<_>>();

                let msg = crate::mesh::v1::MeshMessage {
                    msg_id: uuid::Uuid::now_v7().to_string(),
                    origin_id: node_id.clone(),
                    msg: Some(crate::mesh::v1::mesh_message::Msg::RoutingUpdate(
                        crate::mesh::v1::RoutingUpdate {
                            from_node: node_id.clone(),
                            routes,
                        },
                    )),
                };
                let _ = tx.send(msg);
            }
        });
    }

    /// Resolve a channel for a target node using direct channel or next-hop via routing table
    pub fn get_channel_for_target(
        &self,
        target_node_id: &str,
    ) -> Option<(String, tonic::transport::Channel)> {
        // Prefer direct channel
        if let Some(ch) = self.get_peer_channel(target_node_id) {
            return Some((target_node_id.to_string(), ch));
        }
        // Fall back to next-hop from routing table
        if let Some(next) = self.routing_table.get_next_hop(target_node_id) {
            if let Some(ch) = self.get_peer_channel(&next) {
                return Some((next, ch));
            }
        }
        None
    }
}
