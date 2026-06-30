use std::collections::VecDeque;
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use dashmap::DashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{broadcast, mpsc, Mutex, Notify};
use tonic::Status;

use crate::utcp::v1::*;
use crate::GatewayConfig;

// Prometheus metrics
use lazy_static::lazy_static;
use prometheus::{register_int_gauge_vec, IntGaugeVec};

lazy_static! {
    // Worker count per tool
    pub static ref WORKER_COUNT: IntGaugeVec = register_int_gauge_vec!(
        "utcp_worker_count",
        "Number of connected workers per tool",
        &["tool"]
    ).unwrap();
}

/// Central in-memory state registry
#[derive(Clone)]
pub struct Registry {
    // tool_name -> ToolInfo (last seen)
    pub tools: Arc<DashMap<String, ToolInfo>>,
    // tool_name -> instance_id -> ToolInstanceInfo
    pub instances: Arc<DashMap<String, DashMap<String, ToolInstanceInfo>>>,
    // (tool_name, session_id) -> instance_id
    pub sessions: Arc<DashMap<(String, String), String>>,
    // broadcast channel for ToolEvent
    pub tool_events_tx: broadcast::Sender<ToolEvent>,
    pub workers: Arc<DashMap<String, Vec<WorkerRef>>>,
    pub rr_cursors: Arc<DashMap<String, std::sync::atomic::AtomicUsize>>,
    // per-tool queue & availability notifier
    pub queues: Arc<DashMap<String, Arc<Mutex<VecDeque<Queued>>>>>,
    pub notify_available: Arc<DashMap<String, Arc<Notify>>>,
    pub dispatcher_started: Arc<DashMap<String, Arc<AtomicBool>>>,
    // invocation_id -> tx_to_tool (for forwarding client Upload/Cancel)
    pub inv_routes: Arc<DashMap<String, mpsc::Sender<WorkerServerMsg>>>,
    // Optional mesh hub reference for remote routing (set after MeshHub creation)
    pub mesh: std::sync::Arc<parking_lot::RwLock<Option<crate::MeshHub>>>,
}

#[derive(Clone, Debug)]
pub struct ToolInstanceInfo {
    pub info: ToolInfo,
    pub instance_id: String,
    pub endpoint: String,
    pub lease_expires_at: SystemTime,
}

#[derive(Clone)]
pub struct WorkerRef {
    pub id: String,
    pub instance_id: String,
    pub tool_name: String,
    pub tx_to_tool: mpsc::Sender<WorkerServerMsg>,
    pub up_tx: broadcast::Sender<InvokeServerMsg>,
    pub busy: Arc<AtomicBool>,
    pub last_heartbeat: Arc<parking_lot::Mutex<SystemTime>>,
}

#[derive(Clone)]
pub struct Queued {
    pub invocation_id: String,
    pub start: StartInvocation,
    pub tx: mpsc::Sender<Result<InvokeServerMsg, Status>>,
    pub enqueued_at: SystemTime,
    pub invocation_start: std::time::Instant, // For latency tracking
}

impl Registry {
    pub fn new(config: &GatewayConfig) -> Self {
        let (tx, _rx) = broadcast::channel(config.tool_events_channel_capacity);
        Self {
            tools: Default::default(),
            instances: Default::default(),
            sessions: Default::default(),
            tool_events_tx: tx,
            workers: Default::default(),
            rr_cursors: Default::default(),
            queues: Default::default(),
            notify_available: Default::default(),
            dispatcher_started: Default::default(),
            inv_routes: Default::default(),
            mesh: std::sync::Arc::new(parking_lot::RwLock::new(None)),
        }
    }

    pub fn set_mesh(&self, mesh: crate::MeshHub) {
        *self.mesh.write() = Some(mesh);
    }

    pub fn ensure_tool_runtime(&self, tool: &str) {
        self.queues
            .entry(tool.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(VecDeque::new())));
        self.notify_available
            .entry(tool.to_string())
            .or_insert_with(|| Arc::new(Notify::new()));
        self.rr_cursors
            .entry(tool.to_string())
            .or_insert_with(|| std::sync::atomic::AtomicUsize::new(0));
        self.dispatcher_started
            .entry(tool.to_string())
            .or_insert_with(|| Arc::new(AtomicBool::new(false)));
    }

    pub fn set_inv_route(&self, invocation_id: &str, tx: mpsc::Sender<WorkerServerMsg>) {
        self.inv_routes.insert(invocation_id.to_string(), tx);
    }

    pub fn remove_inv_route(&self, invocation_id: &str) {
        self.inv_routes.remove(invocation_id);
    }

    pub fn get_inv_route(&self, invocation_id: &str) -> Option<mpsc::Sender<WorkerServerMsg>> {
        self.inv_routes
            .get(invocation_id)
            .map(|e| e.value().clone())
    }

    pub fn signal_available(&self, tool: &str) {
        if let Some(n) = self.notify_available.get(tool) {
            n.value().notify_one();
        }
    }

    pub fn add_worker(&self, tool_name: &str, wr: WorkerRef) {
        let mut vec = self.workers.entry(tool_name.to_string()).or_default();
        vec.push(wr);
        self.ensure_tool_runtime(tool_name);
        self.signal_available(tool_name);
    }

    pub fn acquire_worker(&self, tool_name: &str) -> Option<WorkerRef> {
        // snapshot the list to avoid holding the guard while touching other structures
        let snapshot: Vec<WorkerRef> = match self.workers.get(tool_name) {
            Some(entry) => entry.value().clone(),
            None => return None,
        };
        let n = snapshot.len();
        if n == 0 {
            return None;
        }

        let cursor = self
            .rr_cursors
            .entry(tool_name.to_string())
            .or_insert_with(|| std::sync::atomic::AtomicUsize::new(0));
        let start = cursor.fetch_add(1, Ordering::SeqCst) % n;

        for i in 0..n {
            let idx = (start + i) % n;
            let wr = &snapshot[idx];
            if wr
                .busy
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                tracing::info!(tool_name=%tool_name, worker_id=%wr.id, "worker acquired (rr)");
                return Some(wr.clone());
            }
        }
        None
    }

    pub fn release_worker(&self, tool_name: &str, id: &str) {
        if let Some(vec) = self.workers.get(tool_name) {
            for wr in vec.value().iter() {
                if wr.id == id {
                    wr.busy.store(false, Ordering::SeqCst);
                    self.signal_available(tool_name);
                    break;
                }
            }
        }
    }

    pub fn remove_worker(&self, tool_name: &str, id: &str) {
        if let Some(mut entry) = self.workers.get_mut(tool_name) {
            entry.retain(|w| w.id != id);
        }
    }

    pub fn remove_workers_by_instance(&self, tool_name: &str, instance_id: &str) {
        if let Some(mut entry) = self.workers.get_mut(tool_name) {
            entry.retain(|w| w.instance_id != instance_id);
            tracing::info!(tool_name=%tool_name, instance_id=%instance_id, "removed workers for stale instance");
        }
    }

    // Worker-related metrics are updated from dispatcher.update_metrics()

    pub fn sweep_stale(&self) {
        let now = SystemTime::now();
        // collect first
        let mut expired: Vec<(String, String)> = Vec::new();
        for per_tool in self.instances.iter() {
            let tool_name = per_tool.key().clone();
            for inst in per_tool.value().iter() {
                if inst.endpoint == "worker" {
                    continue;
                }
                if inst.lease_expires_at <= now {
                    expired.push((tool_name.clone(), inst.instance_id.clone()));
                }
            }
        }
        // remove without holding the outer iterator guard
        for (tool_name, iid) in expired {
            if let Some(map) = self.instances.get(&tool_name) {
                map.value().remove(&iid);
            }
            self.remove_workers_by_instance(&tool_name, &iid);
            tracing::warn!(tool_name=%tool_name, instance_id=%iid, "swept expired instance");
        }
    }

    pub fn sweep_stale_workers(&self) {
        let now = SystemTime::now();
        let timeout = Duration::from_secs(GatewayConfig::default().worker_heartbeat_timeout_secs);
        let mut to_remove: Vec<(String, String)> = Vec::new();

        for entry in self.workers.iter() {
            let tool_name = entry.key().clone();
            for w in entry.value().iter() {
                let last_hb = *w.last_heartbeat.lock();
                if let Ok(elapsed) = now.duration_since(last_hb) {
                    if elapsed > timeout {
                        to_remove.push((tool_name.clone(), w.id.clone()));
                    }
                }
            }
        }

        for (tool_name, worker_id) in to_remove {
            self.remove_worker(&tool_name, &worker_id);
            tracing::warn!(tool=%tool_name, worker_id=%worker_id, "swept stale worker (heartbeat timeout)");
        }
    }

    // Αν το εργαλείο είναι private (scope:KEY), απαιτούμε ίδιο scope από caller
    pub fn acquire_worker_scoped(
        &self,
        tool_name: &str,
        req_scope: Option<&str>,
    ) -> Option<WorkerRef> {
        let tool_scope = self.tools.get(tool_name).and_then(|t| scope_from_tags(&t));
        if let Some(ts) = tool_scope.as_deref() {
            match req_scope {
                Some(r) if r == ts => {}
                _ => return None,
            }
        }
        if let Some(vec) = self.workers.get(tool_name) {
            for wr in vec.value().iter() {
                if wr
                    .busy
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    return Some(wr.clone());
                }
            }
        }
        None
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::new(&GatewayConfig::default())
    }
}

// Helper functions for private tool scope
pub fn scope_from_tags(tool: &ToolInfo) -> Option<String> {
    tool.tags
        .iter()
        .find_map(|t| t.strip_prefix("scope:").map(|s| s.to_string()))
}

pub fn scope_from_metadata(meta: &tonic::metadata::MetadataMap) -> Option<String> {
    meta.get("x-utcp-scope")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

pub fn scope_from_start(start: &StartInvocation) -> Option<String> {
    if let Some(prost_types::Value {
        kind: Some(prost_types::value::Kind::StringValue(s)),
    }) = start.parameters.get("scope")
    {
        Some(s.clone())
    } else {
        None
    }
}

impl Registry {
    pub fn health_summary(&self) -> (usize, usize, Vec<(String, usize)>) {
        let tool_count = self.tools.len();
        let worker_count: usize = self.workers.iter().map(|e| e.value().len()).sum();
        let queue_depths: Vec<_> = self
            .queues
            .iter()
            .map(|e| {
                let q = e.value().clone();
                // Best-effort lock (skip if locked)
                let len = q.try_lock().map(|q| q.len()).unwrap_or(0);
                (e.key().clone(), len)
            })
            .collect();
        (tool_count, worker_count, queue_depths)
    }

    pub fn is_ready(&self) -> bool {
        !self.workers.is_empty()
    }

    /// Main dispatch loop for a specific tool (legacy; superseded by utcp_dispatcher)
    #[allow(dead_code)]
    async fn dispatch_tool(&self, tool_name: String) {
        use std::time::Duration;
        use tokio::time::interval;
        use tracing::warn;

        let mut ticker = interval(Duration::from_millis(10)); // 100 Hz check

        loop {
            ticker.tick().await;

            // Check for available work
            if let Some(queue_ref) = self.queues.get(&tool_name) {
                let queue_arc = queue_ref.value().clone();
                drop(queue_ref);

                // Try to acquire a worker
                if let Some(worker) = self.acquire_worker(&tool_name) {
                    // Lock the queue to get the next job
                    let mut queue = queue_arc.lock().await;
                    if let Some(queued) = queue.pop_front() {
                        // Release the lock before sending to worker
                        drop(queue);

                        // Send job to worker
                        match worker
                            .tx_to_tool
                            .send(crate::utcp::v1::WorkerServerMsg {
                                msg: Some(crate::utcp::v1::worker_server_msg::Msg::Assign(
                                    crate::utcp::v1::WorkerAssign {
                                        invocation_id: queued.invocation_id.clone(),
                                        start: Some(queued.start.clone()),
                                    },
                                )),
                            })
                            .await
                        {
                            Ok(_) => {
                                // Track the route for this invocation
                                self.set_inv_route(
                                    &queued.invocation_id,
                                    worker.tx_to_tool.clone(),
                                );

                                // Send started message to client
                                let _ = queued
                                    .tx
                                    .send(Ok(crate::utcp::v1::InvokeServerMsg {
                                        msg: Some(
                                            crate::utcp::v1::invoke_server_msg::Msg::Started(
                                                crate::utcp::v1::Started {
                                                    invocation_id: queued.invocation_id.clone(),
                                                    session_id: queued.start.session_id.clone(),
                                                },
                                            ),
                                        ),
                                    }))
                                    .await;
                            }
                            Err(e) => {
                                warn!(tool=%tool_name, worker=%worker.id, error=%e, "Failed to send job to worker");
                                // Put the job back in the queue or handle error
                                let mut queue = queue_arc.lock().await;
                                queue.push_front(queued);
                            }
                        }

                        // Release worker after processing
                        self.release_worker(&tool_name, &worker.id);
                    } else {
                        // No work found, release worker back
                        self.release_worker(&tool_name, &worker.id);
                    }
                }
            }
        }
    }
}
