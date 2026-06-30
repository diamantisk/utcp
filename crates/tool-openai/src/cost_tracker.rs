use std::collections::HashMap;
use std::sync::RwLock;

/// API types for cost tracking
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ApiType {
    Chat,
    Whisper,
    Dalle,
    Tts,
    Embeddings,
}

/// Per-tenant usage statistics
#[derive(Debug, Clone, Default)]
pub struct TenantUsage {
    pub tenant_id: String,
    pub api_calls: HashMap<ApiType, u64>,
    pub tokens_used: HashMap<ApiType, u64>,
    pub cost_usd: HashMap<ApiType, f64>,
}

/// Global cost tracker (thread-safe)
pub struct CostTracker {
    tenant_usage: RwLock<HashMap<String, TenantUsage>>,
}

impl CostTracker {
    pub fn new() -> Self {
        Self {
            tenant_usage: RwLock::new(HashMap::new()),
        }
    }

    /// Record a chat completion
    pub fn record_chat_completion(
        &self,
        tenant: &str,
        model: &str,
        input_tokens: u64,
        output_tokens: u64,
    ) -> f64 {
        let cost = calculate_chat_cost(model, input_tokens, output_tokens);
        self.add_usage(tenant, ApiType::Chat, 1, input_tokens + output_tokens, cost);
        cost
    }

    /// Record a Whisper transcription
    pub fn record_whisper_transcription(&self, tenant: &str, audio_seconds: f64) -> f64 {
        let cost = (audio_seconds / 60.0) * 0.006; // $0.006/min
        self.add_usage(tenant, ApiType::Whisper, 1, audio_seconds as u64, cost);
        cost
    }

    /// Record embeddings generation
    pub fn record_embeddings(&self, tenant: &str, tokens: u64) -> f64 {
        let cost = (tokens as f64 / 1000.0) * 0.00002; // $0.00002/1K tokens for text-embedding-3-small
        self.add_usage(tenant, ApiType::Embeddings, 1, tokens, cost);
        cost
    }

    /// Record DALL-E image generation
    pub fn record_dalle_generation(&self, tenant: &str, model: &str, quality: &str) -> f64 {
        let cost = calculate_dalle_cost(model, quality);
        self.add_usage(tenant, ApiType::Dalle, 1, 1, cost);
        cost
    }

    /// Record TTS generation
    pub fn record_tts_generation(&self, tenant: &str, characters: u64) -> f64 {
        let cost = (characters as f64 / 1_000_000.0) * 15.0; // $15/1M characters for tts-1
        self.add_usage(tenant, ApiType::Tts, 1, characters, cost);
        cost
    }

    /// Get usage for a specific tenant
    pub fn get_tenant_usage(&self, tenant: &str) -> Option<TenantUsage> {
        let usage = self.tenant_usage.read().unwrap();
        usage.get(tenant).cloned()
    }

    /// Get all tenant usage
    pub fn get_all_usage(&self) -> HashMap<String, TenantUsage> {
        self.tenant_usage.read().unwrap().clone()
    }

    /// Internal: add usage to tenant
    fn add_usage(&self, tenant: &str, api_type: ApiType, calls: u64, units: u64, cost: f64) {
        let mut usage_map = self.tenant_usage.write().unwrap();
        let tenant_usage = usage_map
            .entry(tenant.to_string())
            .or_insert_with(|| TenantUsage {
                tenant_id: tenant.to_string(),
                api_calls: HashMap::new(),
                tokens_used: HashMap::new(),
                cost_usd: HashMap::new(),
            });

        *tenant_usage.api_calls.entry(api_type).or_insert(0) += calls;
        *tenant_usage.tokens_used.entry(api_type).or_insert(0) += units;
        *tenant_usage.cost_usd.entry(api_type).or_insert(0.0) += cost;
    }
}

impl Default for CostTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Calculate chat completion cost based on model and tokens
fn calculate_chat_cost(model: &str, input_tokens: u64, output_tokens: u64) -> f64 {
    match model {
        "gpt-4o" | "gpt-4o-2024-11-20" => {
            (input_tokens as f64 / 1_000_000.0) * 2.50 // $2.50/1M input
                + (output_tokens as f64 / 1_000_000.0) * 10.00 // $10.00/1M output
        }
        "gpt-4-turbo" | "gpt-4-turbo-2024-04-09" => {
            (input_tokens as f64 / 1_000_000.0) * 10.00
                + (output_tokens as f64 / 1_000_000.0) * 30.00
        }
        "gpt-4" => {
            (input_tokens as f64 / 1_000_000.0) * 30.00
                + (output_tokens as f64 / 1_000_000.0) * 60.00
        }
        "gpt-3.5-turbo" | "gpt-3.5-turbo-0125" => {
            (input_tokens as f64 / 1_000_000.0) * 0.50 + (output_tokens as f64 / 1_000_000.0) * 1.50
        }
        _ => 0.0, // Unknown model
    }
}

/// Calculate DALL-E cost based on model and quality
fn calculate_dalle_cost(model: &str, quality: &str) -> f64 {
    match (model, quality) {
        ("dall-e-3", "hd") => 0.08,       // $0.08 per image (1024x1024 HD)
        ("dall-e-3", "standard") => 0.04, // $0.04 per image (1024x1024 standard)
        ("dall-e-2", _) => 0.02,          // $0.02 per image (1024x1024)
        _ => 0.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chat_cost_calculation() {
        // GPT-4o: $2.50/1M input, $10.00/1M output
        let cost = calculate_chat_cost("gpt-4o", 1_000_000, 1_000_000);
        assert_eq!(cost, 12.50);

        // GPT-3.5-turbo: $0.50/1M input, $1.50/1M output
        let cost = calculate_chat_cost("gpt-3.5-turbo", 1_000_000, 1_000_000);
        assert_eq!(cost, 2.00);
    }

    #[test]
    fn test_cost_tracker() {
        let tracker = CostTracker::new();

        // Record chat completion
        let cost = tracker.record_chat_completion("tenant1", "gpt-4o", 1000, 500);
        assert!(cost > 0.0);

        // Record Whisper transcription (10 minutes)
        let cost = tracker.record_whisper_transcription("tenant1", 600.0);
        assert_eq!(cost, 0.06);

        // Verify tenant usage
        let usage = tracker.get_tenant_usage("tenant1").unwrap();
        assert_eq!(usage.tenant_id, "tenant1");
        assert!(usage.api_calls.get(&ApiType::Chat).unwrap() == &1);
        assert!(usage.api_calls.get(&ApiType::Whisper).unwrap() == &1);
    }
}
