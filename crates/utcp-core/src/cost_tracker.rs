/// Generic cost tracking module for all external API-based tools
///
/// Provides per-tenant cost tracking with Prometheus metrics support.
/// Can be used by any tool that incurs costs (LLMs, Search APIs, Storage, etc.)
///
/// Usage:
/// ```rust
/// use utcp_core::cost_tracker::{CostTracker, ApiType};
///
/// let tracker = CostTracker::new();
/// let cost = tracker.record_llm_tokens("customer_abc", "gpt-4o", 1000, 500);
/// ```
use lazy_static::lazy_static;
use parking_lot::RwLock;
use prometheus::{register_gauge_vec, GaugeVec};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::info;

// ============================================================================
// Prometheus Metrics (declared early for use in methods)
// ============================================================================

lazy_static! {
    /// Total global cost across all tenants (USD)
    static ref GLOBAL_COST_TOTAL: GaugeVec = register_gauge_vec!(
        "utcp_global_cost_total_usd",
        "Total API cost across all tenants (USD)",
        &["api_type"]
    )
    .expect("Failed to register global_cost_total metric");

    /// Per-tenant API cost (USD)
    static ref TENANT_COST: GaugeVec = register_gauge_vec!(
        "utcp_tenant_cost_usd",
        "API cost per tenant (USD)",
        &["tenant", "api_type"]
    )
    .expect("Failed to register tenant_cost metric");

    /// Global API call count
    static ref GLOBAL_CALL_COUNT: GaugeVec = register_gauge_vec!(
        "utcp_global_api_calls_total",
        "Total API calls across all tenants",
        &["api_type"]
    )
    .expect("Failed to register global_call_count metric");
}

/// Types of API services that incur costs
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ApiType {
    /// Chat completions (OpenAI, Anthropic, Gemini, DeepSeek, etc.)
    Chat,
    /// Speech-to-text transcription (Whisper, etc.)
    Transcription,
    /// Text-to-speech synthesis
    TextToSpeech,
    /// Image generation (DALL-E, Midjourney, etc.)
    ImageGeneration,
    /// Text embeddings (OpenAI, Cohere, etc.)
    Embeddings,
    /// Web search APIs (Google Custom Search, Brave, etc.)
    Search,
    /// Storage operations (S3, GCS, Azure Blob)
    Storage,
    /// Other API costs
    Other,
}

impl ApiType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ApiType::Chat => "chat",
            ApiType::Transcription => "transcription",
            ApiType::TextToSpeech => "tts",
            ApiType::ImageGeneration => "image_generation",
            ApiType::Embeddings => "embeddings",
            ApiType::Search => "search",
            ApiType::Storage => "storage",
            ApiType::Other => "other",
        }
    }
}

/// Per-tenant usage statistics
#[derive(Debug, Clone, Default)]
pub struct TenantUsage {
    /// Total cost in USD
    pub total_cost: f64,
    /// Number of API calls
    pub call_count: u64,
    /// Per-API-type breakdown
    pub api_costs: HashMap<&'static str, f64>,
    pub api_call_counts: HashMap<&'static str, u64>,
}

/// Global cost statistics (across all tenants)
#[derive(Debug, Clone, Default)]
pub struct GlobalUsage {
    /// Total cost across all tenants (USD)
    pub total_cost: f64,
    /// Total API calls across all tenants
    pub call_count: u64,
    /// Per-API-type global breakdown
    pub api_costs: HashMap<&'static str, f64>,
    pub api_call_counts: HashMap<&'static str, u64>,
}

/// Global cost tracker shared across all workers
#[derive(Clone)]
pub struct CostTracker {
    tenant_usage: Arc<RwLock<HashMap<String, TenantUsage>>>,
    global_usage: Arc<RwLock<GlobalUsage>>,
}

impl CostTracker {
    pub fn new() -> Self {
        Self {
            tenant_usage: Arc::new(RwLock::new(HashMap::new())),
            global_usage: Arc::new(RwLock::new(GlobalUsage::default())),
        }
    }

    /// Record a cost for a specific tenant and API type
    pub fn record_cost(&self, tenant: &str, api_type: ApiType, cost_usd: f64) {
        let api_str = api_type.as_str();

        // Update tenant-specific usage
        let tenant_total = {
            let mut usage = self.tenant_usage.write();
            let entry = usage
                .entry(tenant.to_string())
                .or_insert_with(Default::default);

            entry.total_cost += cost_usd;
            entry.call_count += 1;
            *entry.api_costs.entry(api_str).or_insert(0.0) += cost_usd;
            *entry.api_call_counts.entry(api_str).or_insert(0) += 1;

            entry.api_costs.get(api_str).copied().unwrap_or(0.0)
        };

        // Update global usage
        let (global_total, global_count) = {
            let mut global = self.global_usage.write();
            global.total_cost += cost_usd;
            global.call_count += 1;
            *global.api_costs.entry(api_str).or_insert(0.0) += cost_usd;
            *global.api_call_counts.entry(api_str).or_insert(0) += 1;

            (
                global.api_costs.get(api_str).copied().unwrap_or(0.0),
                global.api_call_counts.get(api_str).copied().unwrap_or(0),
            )
        };

        // Update Prometheus metrics
        TENANT_COST
            .with_label_values(&[tenant, api_str])
            .set(tenant_total);

        GLOBAL_COST_TOTAL
            .with_label_values(&[api_str])
            .set(global_total);

        GLOBAL_CALL_COUNT
            .with_label_values(&[api_str])
            .set(global_count as f64);

        info!(
            tenant = %tenant,
            api_type = %api_str,
            cost_usd = %cost_usd,
            global_total_usd = %global_total,
            "Cost recorded"
        );
    }

    /// Record LLM chat completion cost (token-based pricing)
    pub fn record_llm_tokens(
        &self,
        tenant: &str,
        model: &str,
        input_tokens: u64,
        output_tokens: u64,
    ) -> f64 {
        let cost = calculate_llm_cost(model, input_tokens, output_tokens);
        self.record_cost(tenant, ApiType::Chat, cost);
        cost
    }

    /// Record Whisper transcription cost (duration-based pricing)
    pub fn record_whisper_transcription(&self, tenant: &str, audio_seconds: f64) -> f64 {
        // OpenAI Whisper: $0.006 per minute
        let cost = (audio_seconds / 60.0) * 0.006;
        self.record_cost(tenant, ApiType::Transcription, cost);
        cost
    }

    /// Record embeddings cost (token-based pricing)
    pub fn record_embeddings(&self, tenant: &str, model: &str, tokens: u64) -> f64 {
        let cost = calculate_embeddings_cost(model, tokens);
        self.record_cost(tenant, ApiType::Embeddings, cost);
        cost
    }

    /// Record image generation cost (per-image pricing)
    pub fn record_image_generation(
        &self,
        tenant: &str,
        model: &str,
        size: &str,
        count: u32,
    ) -> f64 {
        let cost = calculate_image_generation_cost(model, size, count);
        self.record_cost(tenant, ApiType::ImageGeneration, cost);
        cost
    }

    /// Record search API call (per-query or quota-based)
    pub fn record_search_query(&self, tenant: &str, provider: &str, count: u32) -> f64 {
        let cost = calculate_search_cost(provider, count);
        self.record_cost(tenant, ApiType::Search, cost);
        cost
    }

    /// Get current usage for a tenant
    pub fn get_tenant_usage(&self, tenant: &str) -> Option<TenantUsage> {
        self.tenant_usage.read().get(tenant).cloned()
    }

    /// Get all tenant usage (for admin/reporting)
    pub fn get_all_usage(&self) -> HashMap<String, TenantUsage> {
        self.tenant_usage.read().clone()
    }

    /// Get global usage statistics (across all tenants)
    pub fn get_global_usage(&self) -> GlobalUsage {
        self.global_usage.read().clone()
    }

    /// Get total global cost (shorthand)
    pub fn get_total_cost(&self) -> f64 {
        self.global_usage.read().total_cost
    }

    /// Get global cost breakdown by API type
    pub fn get_cost_by_api_type(&self) -> HashMap<&'static str, f64> {
        self.global_usage.read().api_costs.clone()
    }

    /// Reset usage for a tenant (for billing cycle resets)
    pub fn reset_tenant(&self, tenant: &str) {
        self.tenant_usage.write().remove(tenant);
    }

    /// Reset all usage (global and per-tenant) - use with caution!
    pub fn reset_all(&self) {
        self.tenant_usage.write().clear();
        *self.global_usage.write() = GlobalUsage::default();
    }
}

impl Default for CostTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Calculate LLM chat completion cost based on model and tokens
/// Prices as of January 2025 (subject to change)
pub fn calculate_llm_cost(model: &str, input_tokens: u64, output_tokens: u64) -> f64 {
    let (input_price, output_price) = match model {
        // OpenAI pricing (per 1M tokens)
        "gpt-4o" | "gpt-4o-2024-11-20" => (2.50, 10.00),
        "gpt-4o-mini" | "gpt-4o-mini-2024-07-18" => (0.15, 0.60),
        "gpt-4-turbo" | "gpt-4-turbo-2024-04-09" => (10.00, 30.00),
        "gpt-4" | "gpt-4-0613" => (30.00, 60.00),
        "gpt-3.5-turbo" | "gpt-3.5-turbo-0125" => (0.50, 1.50),

        // Anthropic pricing (per 1M tokens)
        "claude-opus-4-20250514" => (15.00, 75.00),
        "claude-sonnet-4-20250514" => (3.00, 15.00),
        "claude-3-5-sonnet-20241022" | "claude-3-5-sonnet-20240620" => (3.00, 15.00),
        "claude-3-5-haiku-20241022" => (0.80, 4.00),
        "claude-3-opus-20240229" => (15.00, 75.00),
        "claude-3-sonnet-20240229" => (3.00, 15.00),
        "claude-3-haiku-20240307" => (0.25, 1.25),

        // Google Gemini pricing (per 1M tokens)
        "gemini-1.5-pro" | "gemini-1.5-pro-latest" => (1.25, 5.00),
        "gemini-1.5-flash" | "gemini-1.5-flash-latest" => (0.075, 0.30),
        "gemini-1.0-pro" => (0.50, 1.50),

        // DeepSeek pricing (per 1M tokens)
        "deepseek-chat" | "deepseek-coder" => (0.14, 0.28),

        // Z.ai (Zhipu AI) pricing (per 1M tokens)
        "glm-4.6" => (0.40, 1.75),
        "glm-4.5" => (0.60, 2.20),
        "glm-4.5-air" => (0.30, 1.10), // Estimated compact model pricing
        "glm-4.5-thinking" => (0.60, 2.20), // Same as GLM-4.5
        "glm-4.5-air-thinking" => (0.30, 1.10), // Same as GLM-4.5-Air

        // Default fallback
        _ => {
            tracing::warn!(model = %model, "Unknown model, using default pricing");
            (1.00, 3.00)
        }
    };

    let input_cost = (input_tokens as f64 / 1_000_000.0) * input_price;
    let output_cost = (output_tokens as f64 / 1_000_000.0) * output_price;
    input_cost + output_cost
}

/// Calculate embeddings cost based on model and tokens
pub fn calculate_embeddings_cost(model: &str, tokens: u64) -> f64 {
    let price_per_million = match model {
        // OpenAI embeddings (per 1M tokens)
        "text-embedding-3-small" => 0.020,
        "text-embedding-3-large" => 0.130,
        "text-embedding-ada-002" => 0.100,

        // Default fallback
        _ => {
            tracing::warn!(model = %model, "Unknown embeddings model, using default pricing");
            0.100
        }
    };

    (tokens as f64 / 1_000_000.0) * price_per_million
}

/// Calculate image generation cost
pub fn calculate_image_generation_cost(model: &str, size: &str, count: u32) -> f64 {
    let per_image_cost = match (model, size) {
        // OpenAI DALL-E 3
        ("dall-e-3", "1024x1024") => 0.040,
        ("dall-e-3", "1024x1792") | ("dall-e-3", "1792x1024") => 0.080,

        // OpenAI DALL-E 2
        ("dall-e-2", "1024x1024") => 0.020,
        ("dall-e-2", "512x512") => 0.018,
        ("dall-e-2", "256x256") => 0.016,

        _ => {
            tracing::warn!(model = %model, size = %size, "Unknown image model/size, using default pricing");
            0.040
        }
    };

    per_image_cost * (count as f64)
}

/// Calculate search API cost
pub fn calculate_search_cost(provider: &str, queries: u32) -> f64 {
    let per_query_cost = match provider {
        // Google Custom Search: $5 per 1000 queries (after 100 free daily)
        "google" => 0.005,

        // Brave Search: Tiered pricing, average ~$0.003/query
        "brave" => 0.003,

        _ => {
            tracing::warn!(provider = %provider, "Unknown search provider, using default pricing");
            0.005
        }
    };

    per_query_cost * (queries as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cost_tracking() {
        let tracker = CostTracker::new();

        tracker.record_llm_tokens("customer_a", "gpt-4o", 1000, 500);
        tracker.record_whisper_transcription("customer_a", 120.0);
        tracker.record_search_query("customer_b", "google", 10);

        let usage_a = tracker.get_tenant_usage("customer_a").unwrap();
        assert!(usage_a.total_cost > 0.0);
        assert_eq!(usage_a.call_count, 2);

        let usage_b = tracker.get_tenant_usage("customer_b").unwrap();
        assert_eq!(usage_b.call_count, 1);
    }

    #[test]
    fn test_llm_cost_calculation() {
        // GPT-4o: $2.50/1M input, $10.00/1M output
        let cost = calculate_llm_cost("gpt-4o", 1_000_000, 500_000);
        assert!((cost - 7.50).abs() < 0.01); // 2.50 + 5.00 = 7.50

        // Claude Opus: $15/1M input, $75/1M output
        let cost = calculate_llm_cost("claude-opus-4-20250514", 1_000_000, 1_000_000);
        assert!((cost - 90.0).abs() < 0.01); // 15 + 75 = 90
    }

    #[test]
    fn test_embeddings_cost() {
        // text-embedding-3-small: $0.020/1M tokens
        let cost = calculate_embeddings_cost("text-embedding-3-small", 1_000_000);
        assert!((cost - 0.020).abs() < 0.001);
    }

    #[test]
    fn test_search_cost() {
        let cost = calculate_search_cost("google", 100);
        assert!((cost - 0.50).abs() < 0.01); // 100 * $0.005
    }

    #[test]
    fn test_global_cost_tracking() {
        let tracker = CostTracker::new();

        // Record costs for multiple tenants
        tracker.record_llm_tokens("customer_a", "gpt-4o", 1000, 500);
        tracker.record_llm_tokens("customer_b", "gpt-3.5-turbo", 2000, 1000);
        tracker.record_search_query("customer_a", "google", 5);

        // Check global totals
        let global = tracker.get_global_usage();
        assert!(global.total_cost > 0.0);
        assert_eq!(global.call_count, 3);

        // Check individual tenants
        let usage_a = tracker.get_tenant_usage("customer_a").unwrap();
        let usage_b = tracker.get_tenant_usage("customer_b").unwrap();

        // Global should be sum of both
        assert!((global.total_cost - (usage_a.total_cost + usage_b.total_cost)).abs() < 0.0001);
    }
}

// ============================================================================
// Prometheus Metrics Helper Functions
// ============================================================================

/// Update Prometheus metrics with current cost data (bulk update)
/// This is useful for periodic full updates, though metrics are also updated
/// automatically on each record_cost() call.
pub fn update_prometheus_metrics(tracker: &CostTracker) {
    // Update global metrics
    let global = tracker.get_global_usage();

    // Set total global cost per API type
    for (api_type, cost) in global.api_costs.iter() {
        GLOBAL_COST_TOTAL.with_label_values(&[api_type]).set(*cost);
    }

    // Set global call counts per API type
    for (api_type, count) in global.api_call_counts.iter() {
        GLOBAL_CALL_COUNT
            .with_label_values(&[api_type])
            .set(*count as f64);
    }

    // Update per-tenant metrics
    let all_tenants = tracker.get_all_usage();
    for (tenant_id, usage) in all_tenants.iter() {
        for (api_type, cost) in usage.api_costs.iter() {
            TENANT_COST
                .with_label_values(&[tenant_id, api_type])
                .set(*cost);
        }
    }
}
