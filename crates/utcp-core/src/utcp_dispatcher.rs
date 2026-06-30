//! UTCP Dispatcher Implementation
//!
//! This module contains the dispatcher logic for managing job queues and worker assignment.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use std::sync::atomic::{AtomicBool, Ordering};
use tokio::{sync::broadcast, time::sleep};

use crate::utcp::v1::*;
use crate::utcp_gateway::GatewayConfig;
use crate::utcp_registry::{scope_from_start, Queued, Registry};

// Prometheus metrics
use crate::utcp_registry::WORKER_COUNT;
use lazy_static::lazy_static;
use prometheus::{register_histogram_vec, register_int_gauge_vec, HistogramVec, IntGaugeVec};

lazy_static! {
    // Queue depth per tool
    static ref QUEUE_DEPTH: IntGaugeVec = register_int_gauge_vec!(
        "utcp_queue_depth",
        "Number of queued invocations per tool",
        &["tool"]
    ).unwrap();

    // Total tools registered
    static ref TOOLS_REGISTERED: IntGaugeVec = register_int_gauge_vec!(
        "utcp_tools_registered",
        "Total number of registered tools",
        &["status"]
    ).unwrap();

    // Mesh peers
    static ref MESH_PEERS: IntGaugeVec = register_int_gauge_vec!(
        "utcp_mesh_peers",
        "Number of mesh peers",
        &["status"]
    ).unwrap();

    // Invocation latency histogram
    static ref INVOCATION_DURATION: HistogramVec = register_histogram_vec!(
        "utcp_invocation_duration_seconds",
        "Invocation duration in seconds",
        &["tool", "status"],
        vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0]
    ).unwrap();
}

impl Registry {
    pub fn ensure_dispatcher(&self, tool: &str) {
        let key = tool.to_string();
        let started = self
            .dispatcher_started
            .entry(key.clone())
            .or_insert_with(|| Arc::new(AtomicBool::new(false)));
        if started.load(Ordering::SeqCst) {
            return;
        }
        if started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        let reg = self.clone();
        tokio::spawn(async move {
            loop {
                let notify_opt = reg.notify_available.get(&key).map(|r| r.value().clone());
                if let Some(n) = notify_opt {
                    n.notified().await;
                } else {
                    sleep(Duration::from_millis(10)).await;
                    continue;
                }

                loop {
                    // pop job
                    let job_opt = if let Some(q_ref) = reg.queues.get(&key) {
                        let q_arc = q_ref.value().clone();
                        drop(q_ref);
                        let mut q = q_arc.lock().await;
                        q.pop_front()
                    } else {
                        None
                    };
                    let Some(job) = job_opt else {
                        break;
                    };

                    // acquire worker with scope validation; if none, try remote routing
                    // Extract scope from tenant field or parameters for scoped worker acquisition
                    let scope_from_params = scope_from_start(&job.start);
                    let job_scope = if !job.start.tenant.is_empty() {
                        Some(job.start.tenant.as_str())
                    } else {
                        scope_from_params.as_deref()
                    };
                    let worker_opt = reg.acquire_worker_scoped(&key, job_scope);

                    if worker_opt.is_none() {
                        // Try remote routing via mesh (prefer nearest remote instance)
                        let mut routed = false;

                        // Quick readiness backoff (2 short attempts) if we have peers but
                        // haven't observed the remote instance yet (join racing gossip).
                        // Keeps latency low while avoiding immediate queue timeouts.
                        let mesh_opt = reg.mesh.read().clone();
                        let mut attempts = 0;
                        while attempts < 2 {
                            if let Some(target_node_id) = find_nearest_remote_instance(&reg, &key) {
                                if let Some(mesh) = mesh_opt.clone() {
                                    if let Some((hop_node_id, channel)) =
                                        mesh.get_channel_for_target(&target_node_id)
                                    {
                                        spawn_remote_routing(
                                            reg.clone(),
                                            key.clone(),
                                            job.clone(),
                                            hop_node_id,
                                            channel,
                                        )
                                        .await;
                                        routed = true;
                                        break; // forwarded
                                    } else {
                                        tracing::warn!(tool=%key, target=%target_node_id, "mesh: no channel to target or next hop");
                                    }
                                }
                            } else if let Some(mesh) = mesh_opt.clone() {
                                // If peers are connected, opportunistically refresh membership once
                                if mesh.connected_peers() > 0 {
                                    // Best-effort; ignore result
                                    mesh.refresh_membership_now().await;
                                }
                            }

                            attempts += 1;
                            if attempts < 2 {
                                tokio::time::sleep(Duration::from_millis(200)).await;
                            }
                        }

                        if routed {
                            continue; // Job forwarded to remote; pick next
                        }

                        // No local or remote worker available, push back and re-notify
                        if let Some(q_ref) = reg.queues.get(&key) {
                            let q_arc = q_ref.value().clone();
                            drop(q_ref);
                            let mut q = q_arc.lock().await;
                            q.push_front(job);
                        }
                        // Wake the dispatcher again so we retry when mesh/instances arrive
                        reg.signal_available(&key);
                        break;
                    }

                    let worker = worker_opt.unwrap();

                    // queue-timeout
                    if job.start.timeout_ms > 0 {
                        if let Ok(elapsed) = SystemTime::now().duration_since(job.enqueued_at) {
                            if elapsed.as_millis() as u64 >= job.start.timeout_ms as u64 {
                                let _ = job
                                    .tx
                                    .send(Ok(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Failure(Failure {
                                            error: Some(Error {
                                                r#type: error::ErrorType::Timeout as i32,
                                                message: "queue timeout".into(),
                                                details: vec![],
                                                code: "QUEUE_TIMEOUT".into(),
                                            }),
                                        })),
                                    }))
                                    .await;
                                reg.release_worker(&key, &worker.id);
                                continue;
                            }
                        }
                    }

                    // forwarder from worker -> client
                    let mut sub = worker.up_tx.subscribe();
                    let tx2 = job.tx.clone();
                    let reg2 = reg.clone();
                    let tool_name2 = key.clone();
                    let worker_id2 = worker.id.clone();
                    let invocation_id2 = job.invocation_id.clone();
                    let finished = Arc::new(AtomicBool::new(false));
                    let finished_fwd = finished.clone();
                    let start_instant = job.invocation_start;
                    tokio::spawn(async move {
                        loop {
                            match sub.recv().await {
                                Ok(evt) => {
                                    let terminal = matches!(
                                        evt.msg,
                                        Some(invoke_server_msg::Msg::Output(_))
                                            | Some(invoke_server_msg::Msg::Failure(_))
                                    );
                                    if terminal {
                                        // Record latency
                                        let duration = start_instant.elapsed().as_secs_f64();
                                        let status = match &evt.msg {
                                            Some(invoke_server_msg::Msg::Output(_)) => "success",
                                            Some(invoke_server_msg::Msg::Failure(_)) => "failure",
                                            _ => "unknown",
                                        };
                                        INVOCATION_DURATION
                                            .with_label_values(&[&tool_name2, status])
                                            .observe(duration);
                                    }
                                    let _ = tx2.send(Ok(evt)).await;
                                    if terminal {
                                        finished_fwd.store(true, Ordering::SeqCst);
                                        // Drop invocation routing
                                        reg2.remove_inv_route(&invocation_id2);
                                        reg2.release_worker(&tool_name2, &worker_id2);
                                        break;
                                    }
                                }
                                Err(broadcast::error::RecvError::Closed) => break,
                                Err(broadcast::error::RecvError::Lagged(n)) => {
                                    tracing::warn!(tool=%tool_name2, lag=n, "dispatcher forwarder lagged");
                                    continue;
                                }
                            }
                        }
                    });

                    // assign with short timeout
                    let invocation_id = job.invocation_id.clone();
                    let assign = WorkerAssign {
                        invocation_id: invocation_id.clone(),
                        start: Some(job.start.clone()),
                    };
                    let msg = WorkerServerMsg {
                        msg: Some(worker_server_msg::Msg::Assign(assign)),
                    };
                    match tokio::time::timeout(Duration::from_secs(3), worker.tx_to_tool.send(msg))
                        .await
                    {
                        Ok(Ok(())) => {
                            // Route upload/cancel for this invocation
                            reg.set_inv_route(&invocation_id, worker.tx_to_tool.clone());
                        }
                        _ => {
                            reg.release_worker(&key, &worker.id);
                            let _ = job
                                .tx
                                .send(Ok(InvokeServerMsg {
                                    msg: Some(invoke_server_msg::Msg::Failure(Failure {
                                        error: Some(Error {
                                            r#type: error::ErrorType::ToolFailure as i32,
                                            message: "failed to assign queued job".into(),
                                            details: vec![],
                                            code: "ASSIGN_FAIL".into(),
                                        }),
                                    })),
                                }))
                                .await;
                            continue;
                        }
                    }

                    // run-timeout watchdog -> cancel + failure + release worker
                    if job.start.timeout_ms > 0 {
                        let timeout = Duration::from_millis(job.start.timeout_ms as u64);
                        let tx_timeout = job.tx.clone();
                        let reg_timeout = reg.clone();
                        let tool_name_timeout = key.clone();
                        let worker_id_timeout = worker.id.clone();
                        let ctrl_timeout = worker.tx_to_tool.clone();
                        let invocation_id_timeout = invocation_id.clone();
                        let finished_timeout = finished.clone();
                        tokio::spawn(async move {
                            sleep(timeout).await;
                            if !finished_timeout.load(Ordering::SeqCst) {
                                let _ = ctrl_timeout
                                    .send(WorkerServerMsg {
                                        msg: Some(worker_server_msg::Msg::Cancel(Cancel {
                                            reason: "timeout".into(),
                                        })),
                                    })
                                    .await;
                                let _ = tx_timeout
                                    .send(Ok(InvokeServerMsg {
                                        msg: Some(invoke_server_msg::Msg::Failure(Failure {
                                            error: Some(Error {
                                                r#type: error::ErrorType::Timeout as i32,
                                                message: "timeout".into(),
                                                details: vec![],
                                                code: "TIMEOUT".into(),
                                            }),
                                        })),
                                    }))
                                    .await;
                                reg_timeout.remove_inv_route(&invocation_id_timeout);
                                reg_timeout.release_worker(&tool_name_timeout, &worker_id_timeout);
                                finished_timeout.store(true, Ordering::SeqCst);
                            }
                        });
                    }
                }
            }
        });
    }

    /// Start background sweeper to remove timed-out jobs from queue
    pub fn ensure_queue_sweeper(&self, tool: &str) {
        let key = tool.to_string();
        let started = self
            .dispatcher_started
            .entry(format!("{key}_sweeper"))
            .or_insert_with(|| Arc::new(AtomicBool::new(false)));
        if started.load(Ordering::SeqCst) {
            return;
        }
        if started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        let reg = self.clone();
        tokio::spawn(async move {
            let config = GatewayConfig::default();
            loop {
                sleep(Duration::from_secs(config.queue_sweep_interval_secs)).await;

                if let Some(q_ref) = reg.queues.get(&key) {
                    let q_arc = q_ref.value().clone();
                    drop(q_ref);
                    let mut q = q_arc.lock().await;
                    let mut to_remove: Vec<(usize, Queued)> = Vec::new();

                    for (idx, job) in q.iter().enumerate() {
                        if job.start.timeout_ms > 0 {
                            if let Ok(elapsed) = SystemTime::now().duration_since(job.enqueued_at) {
                                if elapsed.as_millis() as u64 >= job.start.timeout_ms as u64 {
                                    to_remove.push((idx, job.clone()));
                                }
                            }
                        }
                    }

                    // Remove from back to front to preserve indices
                    for (idx, job) in to_remove.iter().rev() {
                        q.remove(*idx);
                        let _ = job
                            .tx
                            .send(Ok(InvokeServerMsg {
                                msg: Some(invoke_server_msg::Msg::Failure(Failure {
                                    error: Some(Error {
                                        r#type: error::ErrorType::Timeout as i32,
                                        message: "timeout while queued".into(),
                                        details: vec![],
                                        code: "QUEUE_TIMEOUT".into(),
                                    }),
                                })),
                            }))
                            .await;
                        tracing::warn!(tool=%key, invocation_id=%job.invocation_id, "swept timed-out job from queue");
                    }
                }
            }
        });
    }

    pub fn update_metrics(&self) {
        // Update tools count
        TOOLS_REGISTERED
            .with_label_values(&["active"])
            .set(self.tools.len() as i64);

        // Update queue depths per tool
        for entry in self.queues.iter() {
            let tool = entry.key();
            let q = entry.value().clone();
            let len = q.try_lock().map(|q| q.len()).unwrap_or(0);
            QUEUE_DEPTH.with_label_values(&[tool]).set(len as i64);
        }

        // Update worker counts per tool
        for entry in self.workers.iter() {
            let tool = entry.key();
            let count = entry.value().len();
            WORKER_COUNT.with_label_values(&[tool]).set(count as i64);
        }
    }
}

// Helper: Find remote instance for a tool (endpoint starts with "mesh:")
// Returns the peer node_id extracted from "mesh:node-id" format
fn find_nearest_remote_instance(reg: &Registry, tool_name: &str) -> Option<String> {
    // Use routing table to pick minimal distance
    let mesh_opt = reg.mesh.read().clone();
    if let Some(mesh) = mesh_opt {
        let rt = mesh.routing_table();
        let mut best: Option<(u32, String)> = None;
        if let Some(per_tool) = reg.instances.get(tool_name) {
            for inst in per_tool.value().iter() {
                if let Some(peer_id) = inst.endpoint.strip_prefix("mesh:") {
                    let d = rt.get_distance(peer_id).unwrap_or(u32::MAX);
                    if best.as_ref().map(|(bd, _)| d < *bd).unwrap_or(true) {
                        best = Some((d, peer_id.to_string()));
                    }
                }
            }
        }
        return best.map(|(_, node_id)| node_id);
    }
    // Fallback: first seen mesh instance
    if let Some(per_tool) = reg.instances.get(tool_name) {
        for inst in per_tool.value().iter() {
            if let Some(peer_id) = inst.endpoint.strip_prefix("mesh:") {
                return Some(peer_id.to_string());
            }
        }
    }
    None
}

// Spawn remote routing task using persistent mesh channel
async fn spawn_remote_routing(
    _reg: Registry,
    tool_name: String,
    job: Queued,
    peer_node_id: String,
    channel: tonic::transport::Channel,
) {
    use crate::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
    use tokio_stream::wrappers::ReceiverStream;

    tokio::spawn(async move {
        let max_retries = GatewayConfig::default().remote_routing_max_retries;
        let mut retry_count = 0;

        loop {
            if retry_count >= max_retries {
                let _ = job
                    .tx
                    .send(Ok(InvokeServerMsg {
                        msg: Some(invoke_server_msg::Msg::Failure(Failure {
                            error: Some(Error {
                                r#type: error::ErrorType::ToolFailure as i32,
                                message: format!(
                                    "remote routing failed after {max_retries} retries"
                                ),
                                details: vec![],
                                code: "REMOTE_ROUTING_CIRCUIT_OPEN".into(),
                            }),
                        })),
                    }))
                    .await;
                break;
            }

            // Use persistent mesh channel (HTTP/2 multiplexing)
            let mut remote_client = UtcpServiceV1Client::new(channel.clone());

            // Setup bidirectional stream to remote
            let (tx_remote, rx_remote) = tokio::sync::mpsc::channel::<InvokeClientMsg>(128);

            match remote_client.invoke(ReceiverStream::new(rx_remote)).await {
                Ok(response) => {
                    let mut remote_stream = response.into_inner();

                    // Send Start to remote
                    if tx_remote
                        .send(InvokeClientMsg {
                            msg: Some(invoke_client_msg::Msg::Start(job.start.clone())),
                        })
                        .await
                        .is_err()
                    {
                        retry_count += 1;
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        continue;
                    }

                    // Forward responses from remote to client
                    let tx_client = job.tx.clone();
                    let start_instant = job.invocation_start;
                    let tool_name_metrics = tool_name.clone();
                    tokio::spawn(async move {
                        while let Ok(Some(msg)) = remote_stream.message().await {
                            let is_terminal = matches!(
                                msg.msg,
                                Some(invoke_server_msg::Msg::Output(_))
                                    | Some(invoke_server_msg::Msg::Failure(_))
                            );

                            if is_terminal {
                                let duration = start_instant.elapsed().as_secs_f64();
                                let status = match &msg.msg {
                                    Some(invoke_server_msg::Msg::Output(_)) => "success",
                                    Some(invoke_server_msg::Msg::Failure(_)) => "failure",
                                    _ => "unknown",
                                };
                                INVOCATION_DURATION
                                    .with_label_values(&[&tool_name_metrics, status])
                                    .observe(duration);
                            }

                            if tx_client.send(Ok(msg)).await.is_err() || is_terminal {
                                break;
                            }
                        }
                    });

                    // Successfully routed to remote
                    tracing::info!(tool=%tool_name, peer=%peer_node_id, "remote routing successful");
                    break;
                }
                Err(e) => {
                    tracing::warn!(tool=%tool_name, peer=%peer_node_id, error=%e.to_string(), retry=%retry_count, "remote routing attempt failed");
                    retry_count += 1;
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
            }
        }
    });
}
