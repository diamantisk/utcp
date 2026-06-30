use chrono::{DateTime, Utc};
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use uuid::Uuid;

use crate::types::*;

/// ClientRegistry manages connected clients and their registered tools
pub struct ClientRegistry {
    /// Map of client_id → ClientSession
    clients: DashMap<String, ClientSession>,

    /// Map of tool_name → client_id (for routing invocations)
    tool_to_client: DashMap<String, String>,

    /// Map of (scope_type, scope_id) → Vec<client_id> (for scope-based lookup)
    scope_to_clients: DashMap<(ScopeType, String), Vec<String>>,

    /// Broadcast channel for client events (connect, disconnect, tool registration)
    event_tx: broadcast::Sender<ClientEvent>,
}

/// Represents a connected client session
pub struct ClientSession {
    /// Unique client ID
    pub client_id: String,

    /// Session ID (if session-scoped)
    pub session_id: Option<String>,

    /// Tenant ID (if tenant-scoped)
    pub tenant_id: Option<String>,

    /// Client metadata (app name, version, platform)
    pub metadata: std::collections::HashMap<String, String>,

    /// Connection time
    pub connected_at: DateTime<Utc>,

    /// Last heartbeat time
    pub last_heartbeat: DateTime<Utc>,

    /// Registered tools (tool_name → ToolRegistration)
    pub tools: DashMap<String, RegisteredTool>,

    /// Channel to send messages to client
    pub tx_to_client: mpsc::Sender<ServerMessage>,

    /// Active invocations (invocation_id → InvocationState)
    pub active_invocations: DashMap<String, InvocationState>,

    /// Rate limiter state
    pub rate_limiter: Arc<
        parking_lot::Mutex<
            governor::RateLimiter<
                governor::state::direct::NotKeyed,
                governor::state::InMemoryState,
                governor::clock::DefaultClock,
            >,
        >,
    >,
}

/// Registered tool information
#[derive(Clone)]
pub struct RegisteredTool {
    pub tool_name: String,
    pub full_tool_name: String, // with "ephemeral." prefix
    pub interface: utcp_core::utcp::v1::ToolInterface,
    pub capabilities: Option<utcp_core::utcp::v1::ToolCapabilities>,
    pub tags: Vec<String>,
    pub metadata_v2: Option<utcp_core::utcp::v1::ToolMetadataV2>,
    pub registered_at: DateTime<Utc>,
}

/// Invocation state tracking
pub struct InvocationState {
    pub invocation_id: String,
    pub tool_name: String,
    pub started_at: DateTime<Utc>,
    pub timeout_at: DateTime<Utc>,
    pub response_tx: mpsc::Sender<InvocationResponse>,
}

/// Scope type (session or tenant)
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ScopeType {
    Session,
    Tenant,
}

/// Client events
#[derive(Debug, Clone)]
pub enum ClientEvent {
    Connected {
        client_id: String,
        session_id: Option<String>,
        tenant_id: Option<String>,
    },
    Disconnected {
        client_id: String,
    },
    ToolRegistered {
        client_id: String,
        tool_name: String,
    },
    ToolUnregistered {
        client_id: String,
        tool_name: String,
    },
}

/// Server message sent to client
#[derive(Debug, Clone)]
pub enum ServerMessage {
    Welcome(WelcomeMessage),
    InvocationRequest(InvocationRequestMessage),
    Cancellation(CancellationMessage),
    Error(ErrorMessage),
}

/// Welcome message after successful authentication
#[derive(Debug, Clone)]
pub struct WelcomeMessage {
    pub client_id: String,
    pub protocol_version: String,
    pub heartbeat_interval_secs: u32,
    pub server_time_unix_ms: i64,
    pub max_tools: u32,
    pub rate_limit_per_min: u32,
    pub max_invocation_timeout_secs: u32,
}

/// Invocation request message
#[derive(Debug, Clone)]
pub struct InvocationRequestMessage {
    pub invocation_id: String,
    pub tool_name: String,
    pub parameters: String,
    pub priority: u32,
    pub timeout_ms: u64,
    pub context: std::collections::HashMap<String, String>,
}

/// Cancellation message
#[derive(Debug, Clone)]
pub struct CancellationMessage {
    pub invocation_id: String,
    pub reason: String,
}

/// Error message
#[derive(Debug, Clone)]
pub struct ErrorMessage {
    pub error_code: String,
    pub error_message: String,
    pub fatal: bool,
}

/// Invocation response from client
#[derive(Debug, Clone)]
pub enum InvocationResponse {
    Started {
        estimated_duration_ms: u64,
        message: Option<String>,
    },
    Partial {
        data: String,
        progress: u32,
    },
    Output {
        data: String,
        metadata: std::collections::HashMap<String, String>,
    },
    Failure {
        error_code: String,
        error_message: String,
        details: Option<String>,
    },
    Log {
        level: String,
        message: String,
        timestamp_ms: i64,
    },
}

impl ClientRegistry {
    /// Create a new ClientRegistry
    pub fn new() -> Self {
        let (event_tx, _) = broadcast::channel(1024);
        Self {
            clients: DashMap::new(),
            tool_to_client: DashMap::new(),
            scope_to_clients: DashMap::new(),
            event_tx,
        }
    }

    /// Subscribe to client events
    pub fn subscribe(&self) -> broadcast::Receiver<ClientEvent> {
        self.event_tx.subscribe()
    }

    /// Register a new client session
    pub fn register_client(
        &self,
        client_id: String,
        session_id: Option<String>,
        tenant_id: Option<String>,
        metadata: std::collections::HashMap<String, String>,
        tx_to_client: mpsc::Sender<ServerMessage>,
        rate_limit_per_min: u32,
    ) -> Result<(), String> {
        if self.clients.contains_key(&client_id) {
            return Err("Client already registered".to_string());
        }

        // Create rate limiter
        let quota =
            governor::Quota::per_minute(std::num::NonZeroU32::new(rate_limit_per_min).unwrap());
        let rate_limiter = Arc::new(parking_lot::Mutex::new(governor::RateLimiter::direct(
            quota,
        )));

        let session = ClientSession {
            client_id: client_id.clone(),
            session_id: session_id.clone(),
            tenant_id: tenant_id.clone(),
            metadata,
            connected_at: Utc::now(),
            last_heartbeat: Utc::now(),
            tools: DashMap::new(),
            tx_to_client,
            active_invocations: DashMap::new(),
            rate_limiter,
        };

        // Add to scope indexes
        if let Some(sid) = &session_id {
            self.scope_to_clients
                .entry((ScopeType::Session, sid.clone()))
                .or_insert_with(Vec::new)
                .push(client_id.clone());
        }
        if let Some(tid) = &tenant_id {
            self.scope_to_clients
                .entry((ScopeType::Tenant, tid.clone()))
                .or_insert_with(Vec::new)
                .push(client_id.clone());
        }

        self.clients.insert(client_id.clone(), session);

        // Broadcast event
        let _ = self.event_tx.send(ClientEvent::Connected {
            client_id,
            session_id,
            tenant_id,
        });

        Ok(())
    }

    /// Unregister a client (on disconnect)
    pub fn unregister_client(&self, client_id: &str) {
        if let Some((_, session)) = self.clients.remove(client_id) {
            // Remove all tools registered by this client
            for tool in session.tools.iter() {
                self.tool_to_client.remove(tool.key());
            }

            // Remove from scope indexes
            if let Some(sid) = &session.session_id {
                if let Some(mut clients) = self
                    .scope_to_clients
                    .get_mut(&(ScopeType::Session, sid.clone()))
                {
                    clients.retain(|id| id != client_id);
                }
            }
            if let Some(tid) = &session.tenant_id {
                if let Some(mut clients) = self
                    .scope_to_clients
                    .get_mut(&(ScopeType::Tenant, tid.clone()))
                {
                    clients.retain(|id| id != client_id);
                }
            }

            // Broadcast event
            let _ = self.event_tx.send(ClientEvent::Disconnected {
                client_id: client_id.to_string(),
            });
        }
    }

    /// Update heartbeat timestamp
    pub fn update_heartbeat(&self, client_id: &str) {
        if let Some(mut session) = self.clients.get_mut(client_id) {
            session.last_heartbeat = Utc::now();
        }
    }

    /// Register a tool for a client
    pub fn register_tool(&self, client_id: &str, tool: RegisteredTool) -> Result<(), String> {
        let session = self.clients.get(client_id).ok_or("Client not found")?;

        // Check max tools limit
        let max_tools = 50; // TODO: Make configurable
        if session.tools.len() >= max_tools {
            return Err(format!("Max tools limit reached: {}", max_tools));
        }

        // Check if tool already registered
        if self.tool_to_client.contains_key(&tool.full_tool_name) {
            return Err(format!("Tool already registered: {}", tool.full_tool_name));
        }

        let tool_name = tool.tool_name.clone();
        session.tools.insert(tool_name.clone(), tool.clone());
        self.tool_to_client
            .insert(tool.full_tool_name.clone(), client_id.to_string());

        // Broadcast event
        let _ = self.event_tx.send(ClientEvent::ToolRegistered {
            client_id: client_id.to_string(),
            tool_name: tool.full_tool_name,
        });

        Ok(())
    }

    /// Unregister a tool
    pub fn unregister_tool(&self, client_id: &str, tool_name: &str) -> Result<(), String> {
        let session = self.clients.get(client_id).ok_or("Client not found")?;

        if let Some((_, tool)) = session.tools.remove(tool_name) {
            self.tool_to_client.remove(&tool.full_tool_name);

            // Broadcast event
            let _ = self.event_tx.send(ClientEvent::ToolUnregistered {
                client_id: client_id.to_string(),
                tool_name: tool.full_tool_name,
            });

            Ok(())
        } else {
            Err(format!("Tool not found: {}", tool_name))
        }
    }

    /// Get client by ID
    pub fn get_client(
        &self,
        client_id: &str,
    ) -> Option<dashmap::mapref::one::Ref<String, ClientSession>> {
        self.clients.get(client_id)
    }

    /// Find client by tool name
    pub fn find_client_by_tool(&self, tool_name: &str) -> Option<String> {
        self.tool_to_client.get(tool_name).map(|c| c.clone())
    }

    /// Find clients by scope
    pub fn find_clients_by_scope(&self, scope_type: ScopeType, scope_id: &str) -> Vec<String> {
        self.scope_to_clients
            .get(&(scope_type, scope_id.to_string()))
            .map(|clients| clients.clone())
            .unwrap_or_default()
    }

    /// Get all tools for a client
    pub fn get_client_tools(&self, client_id: &str) -> Vec<RegisteredTool> {
        if let Some(session) = self.clients.get(client_id) {
            session.tools.iter().map(|t| t.value().clone()).collect()
        } else {
            Vec::new()
        }
    }

    /// Remove stale clients (heartbeat timeout)
    pub fn remove_stale_clients(&self, timeout_secs: u64) -> Vec<String> {
        let now = Utc::now();
        let timeout_duration = chrono::Duration::seconds(timeout_secs as i64);

        let stale_clients: Vec<String> = self
            .clients
            .iter()
            .filter(|entry| {
                let elapsed = now - entry.last_heartbeat;
                elapsed > timeout_duration
            })
            .map(|entry| entry.client_id.clone())
            .collect();

        for client_id in &stale_clients {
            tracing::warn!("Removing stale client: {}", client_id);
            self.unregister_client(client_id);
        }

        stale_clients
    }

    /// Get registry stats
    pub fn stats(&self) -> RegistryStats {
        let total_clients = self.clients.len();
        let total_tools = self.tool_to_client.len();
        let session_scoped_clients = self
            .scope_to_clients
            .iter()
            .filter(|entry| entry.key().0 == ScopeType::Session)
            .map(|entry| entry.value().len())
            .sum();
        let tenant_scoped_clients = self
            .scope_to_clients
            .iter()
            .filter(|entry| entry.key().0 == ScopeType::Tenant)
            .map(|entry| entry.value().len())
            .sum();

        RegistryStats {
            total_clients,
            total_tools,
            session_scoped_clients,
            tenant_scoped_clients,
        }
    }
}

impl Default for ClientRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Registry statistics
#[derive(Debug, Clone)]
pub struct RegistryStats {
    pub total_clients: usize,
    pub total_tools: usize,
    pub session_scoped_clients: usize,
    pub tenant_scoped_clients: usize,
}
