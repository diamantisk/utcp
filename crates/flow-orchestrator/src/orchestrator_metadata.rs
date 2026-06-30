/// Orchestrator instance metadata for multi-orchestrator deployments
///
/// Supports specialized orchestrator patterns:
/// - **Tenant-specific**: Dedicated orchestrator per customer
/// - **Purpose-specific**: Specialized for certain flow types (analytics, real-time, batch)
/// - **Load-balanced**: Generic instances for horizontal scaling
///
/// # Architecture Patterns
///
/// ## Pattern 1: Load-Balanced (Default)
/// ```text
/// Load Balancer (nginx/traefik)
///   ├─> Orchestrator Instance 1 (generic)
///   ├─> Orchestrator Instance 2 (generic)
///   └─> Orchestrator Instance 3 (generic)
/// ```
///
/// ## Pattern 2: Tenant-Dedicated
/// ```text
/// API Gateway (with tenant routing)
///   ├─> Orchestrator Instance 1 (tenant: customer_a)
///   ├─> Orchestrator Instance 2 (tenant: customer_b)
///   └─> Orchestrator Instance 3 (tenant: customer_c)
/// ```
///
/// ## Pattern 3: Purpose-Specialized
/// ```text
/// Flow Router (by type)
///   ├─> Orchestrator Instance 1 (purpose: real_time)  [chat, voice]
///   ├─> Orchestrator Instance 2 (purpose: analytics)  [data processing]
///   └─> Orchestrator Instance 3 (purpose: batch)      [reports, ETL]
/// ```
///
/// ## Pattern 4: Hybrid (Tenant + Purpose)
/// ```text
/// API Gateway
///   ├─> customer_a
///   │   ├─> real_time orchestrator
///   │   └─> batch orchestrator
///   └─> customer_b
///       ├─> real_time orchestrator
///       └─> analytics orchestrator
/// ```
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestratorMetadata {
    /// Unique instance ID (auto-generated if not provided)
    pub instance_id: String,

    /// Human-readable instance name (e.g., "orchestrator-prod-1")
    pub instance_name: String,

    /// Orchestrator specialization type
    pub specialization: OrchestratorSpecialization,

    /// Tenant ID (if tenant-dedicated)
    pub tenant_id: Option<String>,

    /// Purpose tags (if purpose-specialized)
    /// Examples: ["real_time", "low_latency"], ["analytics", "high_throughput"], ["batch"]
    pub purpose: Vec<String>,

    /// Supported flow patterns
    /// Examples: ["chat", "voice"], ["data_processing"], ["etl", "reporting"]
    pub supported_flows: Vec<String>,

    /// Capacity limits
    pub capacity: OrchestratorCapacity,

    /// Feature flags
    pub features: OrchestratorFeatures,

    /// Region/zone for geo-distribution
    pub region: Option<String>,

    /// Custom tags for routing/discovery
    pub tags: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum OrchestratorSpecialization {
    /// Generic orchestrator (load-balanced)
    Generic,

    /// Dedicated to single tenant
    TenantDedicated,

    /// Specialized for specific purpose
    PurposeSpecialized,

    /// Hybrid (tenant + purpose)
    Hybrid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestratorCapacity {
    /// Max concurrent flows
    pub max_concurrent_flows: usize,

    /// Max flows per second
    pub max_flows_per_second: Option<usize>,

    /// Memory limit (MB)
    pub memory_limit_mb: Option<usize>,

    /// CPU cores
    pub cpu_cores: Option<usize>,
}

impl Default for OrchestratorCapacity {
    fn default() -> Self {
        Self {
            max_concurrent_flows: 100,
            max_flows_per_second: None,
            memory_limit_mb: None,
            cpu_cores: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrchestratorFeatures {
    /// Supports resumable flows
    pub resumable: bool,

    /// Supports streaming partials
    pub streaming: bool,

    /// Supports function calling
    pub function_calling: bool,

    /// Has access to specific LLM providers
    pub llm_providers: Vec<String>,

    /// Custom feature flags
    pub custom: HashMap<String, bool>,
}

impl Default for OrchestratorFeatures {
    fn default() -> Self {
        Self {
            resumable: true,
            streaming: true,
            function_calling: true,
            llm_providers: vec![],
            custom: HashMap::new(),
        }
    }
}

impl OrchestratorMetadata {
    /// Create generic load-balanced instance
    pub fn new_generic(instance_id: String, instance_name: String) -> Self {
        Self {
            instance_id,
            instance_name,
            specialization: OrchestratorSpecialization::Generic,
            tenant_id: None,
            purpose: vec![],
            supported_flows: vec![],
            capacity: OrchestratorCapacity::default(),
            features: OrchestratorFeatures::default(),
            region: None,
            tags: HashMap::new(),
        }
    }

    /// Create tenant-dedicated instance
    pub fn new_tenant_dedicated(
        instance_id: String,
        instance_name: String,
        tenant_id: String,
    ) -> Self {
        Self {
            instance_id,
            instance_name,
            specialization: OrchestratorSpecialization::TenantDedicated,
            tenant_id: Some(tenant_id.clone()),
            purpose: vec![],
            supported_flows: vec![],
            capacity: OrchestratorCapacity::default(),
            features: OrchestratorFeatures::default(),
            region: None,
            tags: {
                let mut tags = HashMap::new();
                tags.insert("tenant".to_string(), tenant_id);
                tags
            },
        }
    }

    /// Create purpose-specialized instance
    pub fn new_purpose_specialized(
        instance_id: String,
        instance_name: String,
        purpose: Vec<String>,
        supported_flows: Vec<String>,
    ) -> Self {
        let mut tags = HashMap::new();
        tags.insert("purposes".to_string(), purpose.join(","));

        Self {
            instance_id,
            instance_name,
            specialization: OrchestratorSpecialization::PurposeSpecialized,
            tenant_id: None,
            purpose: purpose.clone(),
            supported_flows,
            capacity: OrchestratorCapacity::default(),
            features: OrchestratorFeatures::default(),
            region: None,
            tags,
        }
    }

    /// Check if this orchestrator can handle a flow for given tenant/purpose
    pub fn can_handle(&self, tenant: Option<&str>, flow_type: Option<&str>) -> bool {
        match self.specialization {
            OrchestratorSpecialization::Generic => true, // Generic handles everything

            OrchestratorSpecialization::TenantDedicated => {
                // Only handle flows for our tenant
                tenant
                    .map(|t| self.tenant_id.as_deref() == Some(t))
                    .unwrap_or(false)
            }

            OrchestratorSpecialization::PurposeSpecialized => {
                // Only handle flows matching our purpose
                if let Some(ft) = flow_type {
                    self.supported_flows.iter().any(|sf| sf == ft)
                } else {
                    false
                }
            }

            OrchestratorSpecialization::Hybrid => {
                // Must match both tenant AND purpose
                let tenant_match = tenant
                    .map(|t| self.tenant_id.as_deref() == Some(t))
                    .unwrap_or(false);
                let purpose_match = flow_type
                    .map(|ft| self.supported_flows.iter().any(|sf| sf == ft))
                    .unwrap_or(false);

                tenant_match && purpose_match
            }
        }
    }

    /// Get routing score (higher = better match)
    pub fn routing_score(&self, tenant: Option<&str>, flow_type: Option<&str>) -> i32 {
        if !self.can_handle(tenant, flow_type) {
            return -1; // Cannot handle
        }

        let mut score = 0;

        // Exact tenant match = +100
        if let Some(t) = tenant {
            if self.tenant_id.as_deref() == Some(t) {
                score += 100;
            }
        }

        // Exact flow type match = +50
        if let Some(ft) = flow_type {
            if self.supported_flows.iter().any(|sf| sf == ft) {
                score += 50;
            }
        }

        // Purpose-specialized = +20
        if matches!(
            self.specialization,
            OrchestratorSpecialization::PurposeSpecialized
        ) {
            score += 20;
        }

        // Tenant-dedicated = +10
        if matches!(
            self.specialization,
            OrchestratorSpecialization::TenantDedicated
        ) {
            score += 10;
        }

        // Generic = +0 (lowest priority, but always available)

        score
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generic_orchestrator() {
        let orch = OrchestratorMetadata::new_generic("inst-1".into(), "generic-1".into());

        assert!(orch.can_handle(Some("customer_a"), Some("chat")));
        assert!(orch.can_handle(Some("customer_b"), Some("analytics")));
        assert!(orch.can_handle(None, None));

        assert_eq!(orch.routing_score(Some("customer_a"), Some("chat")), 0);
    }

    #[test]
    fn test_tenant_dedicated_orchestrator() {
        let orch = OrchestratorMetadata::new_tenant_dedicated(
            "inst-2".into(),
            "tenant-a".into(),
            "customer_a".into(),
        );

        assert!(orch.can_handle(Some("customer_a"), Some("chat")));
        assert!(!orch.can_handle(Some("customer_b"), Some("chat")));
        assert!(!orch.can_handle(None, Some("chat")));

        assert_eq!(orch.routing_score(Some("customer_a"), Some("chat")), 110);
        assert_eq!(orch.routing_score(Some("customer_b"), Some("chat")), -1);
    }

    #[test]
    fn test_purpose_specialized_orchestrator() {
        let orch = OrchestratorMetadata::new_purpose_specialized(
            "inst-3".into(),
            "real-time".into(),
            vec!["real_time".into(), "low_latency".into()],
            vec!["chat".into(), "voice".into()],
        );

        assert!(orch.can_handle(None, Some("chat")));
        assert!(orch.can_handle(None, Some("voice")));
        assert!(!orch.can_handle(None, Some("analytics")));

        assert_eq!(orch.routing_score(None, Some("chat")), 70);
        assert_eq!(orch.routing_score(None, Some("analytics")), -1);
    }
}
