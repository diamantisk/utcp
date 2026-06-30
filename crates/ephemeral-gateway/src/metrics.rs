use lazy_static::lazy_static;
use prometheus::{register_gauge, register_int_counter, Gauge, IntCounter};

use crate::client_registry::RegistryStats;

lazy_static! {
    // Gauge metrics
    pub static ref CLIENTS_CONNECTED: Gauge = register_gauge!(
        "ephemeral_clients_connected",
        "Number of connected clients"
    )
    .unwrap();

    pub static ref TOOLS_REGISTERED: Gauge = register_gauge!(
        "ephemeral_tools_registered",
        "Number of registered ephemeral tools"
    )
    .unwrap();

    pub static ref SESSION_SCOPED_CLIENTS: Gauge = register_gauge!(
        "ephemeral_session_scoped_clients",
        "Number of session-scoped clients"
    )
    .unwrap();

    pub static ref TENANT_SCOPED_CLIENTS: Gauge = register_gauge!(
        "ephemeral_tenant_scoped_clients",
        "Number of tenant-scoped clients"
    )
    .unwrap();

    // Counter metrics
    pub static ref AUTH_FAILURES: IntCounter = register_int_counter!(
        "ephemeral_auth_failures_total",
        "Total authentication failures"
    )
    .unwrap();

    pub static ref TOOL_REGISTRATIONS: IntCounter = register_int_counter!(
        "ephemeral_tool_registrations_total",
        "Total tool registrations"
    )
    .unwrap();

    pub static ref TOOL_UNREGISTRATIONS: IntCounter = register_int_counter!(
        "ephemeral_tool_unregistrations_total",
        "Total tool unregistrations"
    )
    .unwrap();

    pub static ref CLIENT_DISCONNECTS: IntCounter = register_int_counter!(
        "ephemeral_client_disconnects_total",
        "Total client disconnects"
    )
    .unwrap();
}

/// Initialize metrics
pub fn init_metrics() {
    // Ensure all metrics are registered
    lazy_static::initialize(&CLIENTS_CONNECTED);
    lazy_static::initialize(&TOOLS_REGISTERED);
    lazy_static::initialize(&SESSION_SCOPED_CLIENTS);
    lazy_static::initialize(&TENANT_SCOPED_CLIENTS);
    lazy_static::initialize(&AUTH_FAILURES);
    lazy_static::initialize(&TOOL_REGISTRATIONS);
    lazy_static::initialize(&TOOL_UNREGISTRATIONS);
    lazy_static::initialize(&CLIENT_DISCONNECTS);
}

/// Update gauge metrics from registry stats
pub fn update_metrics(stats: &RegistryStats) {
    CLIENTS_CONNECTED.set(stats.total_clients as f64);
    TOOLS_REGISTERED.set(stats.total_tools as f64);
    SESSION_SCOPED_CLIENTS.set(stats.session_scoped_clients as f64);
    TENANT_SCOPED_CLIENTS.set(stats.tenant_scoped_clients as f64);
}

/// Record authentication failure
pub fn record_auth_failure() {
    AUTH_FAILURES.inc();
}

/// Record tool registration
pub fn record_tool_registration() {
    TOOL_REGISTRATIONS.inc();
}

/// Record tool unregistration
pub fn record_tool_unregistration() {
    TOOL_UNREGISTRATIONS.inc();
}

/// Record client disconnect
pub fn record_client_disconnect() {
    CLIENT_DISCONNECTS.inc();
}
