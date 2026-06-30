use crate::error::{FlowError, FlowResult};
use crate::rhai_context::RhaiUtcpClient;
use rhai::{Dynamic, Engine, EvalAltResult, Map};
use tracing::{debug, info, warn};

/// Context summarization strategy
#[derive(Clone, Debug)]
pub enum SummarizationStrategy {
    /// Keep recent messages, summarize older ones
    RecentAndSummary,
    /// Sliding window with overlap
    SlidingWindow,
    /// Focus-based summarization (extract key topics)
    FocusBased,
    /// Hierarchical summarization (summarize in chunks)
    Hierarchical,
}

/// Context management configuration
#[derive(Clone, Debug)]
pub struct ContextConfig {
    /// Maximum tokens to keep in context
    pub max_tokens: usize,
    /// Number of recent messages to keep verbatim
    pub keep_recent: usize,
    /// Summarization strategy
    pub strategy: SummarizationStrategy,
    /// LLM tool for summarization
    pub summarization_llm: String,
    /// Focus keywords for extraction
    pub focus_keywords: Vec<String>,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            max_tokens: 2000,
            keep_recent: 5,
            strategy: SummarizationStrategy::RecentAndSummary,
            summarization_llm: "ollama.chat.llama3.2-1b.v1".to_string(),
            focus_keywords: Vec::new(),
        }
    }
}

/// Message for context management
#[derive(Clone, Debug)]
pub struct Message {
    pub role: String,
    pub content: String,
    pub timestamp: Option<i64>,
}

/// Context manager for intelligent conversation management
pub struct ContextManager {
    config: ContextConfig,
}

impl ContextManager {
    pub fn new(config: ContextConfig) -> Self {
        Self { config }
    }

    /// Get managed context with automatic summarization
    pub fn get_managed_context(
        &self,
        messages: Vec<Message>,
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        let token_count = self.estimate_tokens(&messages);

        info!(
            "Context management: {} messages, ~{} tokens (max: {})",
            messages.len(),
            token_count,
            self.config.max_tokens
        );

        // If within budget, return as-is
        if token_count <= self.config.max_tokens {
            debug!("Context within budget, no summarization needed");
            return Ok(self.format_messages(&messages));
        }

        // Need summarization
        info!("Context exceeds budget, applying summarization");

        match self.config.strategy {
            SummarizationStrategy::RecentAndSummary => {
                self.summarize_with_recent(messages, utcp_client)
            }
            SummarizationStrategy::SlidingWindow => {
                self.summarize_sliding_window(messages, utcp_client)
            }
            SummarizationStrategy::FocusBased => self.summarize_focus_based(messages, utcp_client),
            SummarizationStrategy::Hierarchical => {
                self.summarize_hierarchical(messages, utcp_client)
            }
        }
    }

    /// Estimate token count (rough approximation: 1 token ≈ 4 characters)
    fn estimate_tokens(&self, messages: &[Message]) -> usize {
        let total_chars: usize = messages.iter().map(|m| m.content.len()).sum();
        total_chars / 4
    }

    /// Format messages as string
    fn format_messages(&self, messages: &[Message]) -> String {
        messages
            .iter()
            .map(|m| format!("{}: {}", m.role, m.content))
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Strategy: Keep recent messages, summarize older ones
    fn summarize_with_recent(
        &self,
        messages: Vec<Message>,
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        if messages.len() <= self.config.keep_recent {
            return Ok(self.format_messages(&messages));
        }

        let split_point = messages.len() - self.config.keep_recent;
        let old_messages = &messages[..split_point];
        let recent_messages = &messages[split_point..];

        // Summarize old messages
        let summary = self.summarize_messages(old_messages, utcp_client)?;

        // Combine summary with recent messages
        let mut result = format!(
            "[Summary of earlier conversation ({} messages)]\n",
            split_point
        );
        result.push_str(&summary);
        result.push_str("\n\n[Recent messages]\n");
        result.push_str(&self.format_messages(recent_messages));

        Ok(result)
    }

    /// Strategy: Sliding window with overlap
    fn summarize_sliding_window(
        &self,
        messages: Vec<Message>,
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        // Keep last N messages that fit in token budget
        let mut selected = Vec::new();
        let mut current_tokens = 0;

        for message in messages.iter().rev() {
            let msg_tokens = message.content.len() / 4;
            if current_tokens + msg_tokens <= self.config.max_tokens {
                selected.insert(0, message.clone());
                current_tokens += msg_tokens;
            } else {
                break;
            }
        }

        Ok(self.format_messages(&selected))
    }

    /// Strategy: Focus-based summarization
    fn summarize_focus_based(
        &self,
        messages: Vec<Message>,
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        let focus_str = self.config.focus_keywords.join(", ");

        let summary_prompt = format!(
            "Summarize the following conversation, focusing on: {}\n\n{}",
            focus_str,
            self.format_messages(&messages)
        );

        self.call_summarization_llm(&summary_prompt, utcp_client)
    }

    /// Strategy: Hierarchical summarization (summarize in chunks)
    fn summarize_hierarchical(
        &self,
        messages: Vec<Message>,
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        // Split into chunks of 10 messages
        let chunk_size = 10;
        let mut summaries = Vec::new();

        for chunk in messages.chunks(chunk_size) {
            let chunk_summary = self.summarize_messages(chunk, utcp_client)?;
            summaries.push(chunk_summary);
        }

        // If we have multiple summaries, summarize them again
        if summaries.len() > 1 {
            let combined = summaries.join("\n\n");
            let final_summary_prompt =
                format!("Summarize these conversation summaries:\n\n{}", combined);
            self.call_summarization_llm(&final_summary_prompt, utcp_client)
        } else {
            Ok(summaries.into_iter().next().unwrap_or_default())
        }
    }

    /// Summarize a set of messages
    fn summarize_messages(
        &self,
        messages: &[Message],
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        let formatted = self.format_messages(messages);

        let summary_prompt = format!(
            "Summarize this conversation concisely, preserving key information:\n\n{}",
            formatted
        );

        self.call_summarization_llm(&summary_prompt, utcp_client)
    }

    /// Call LLM for summarization
    fn call_summarization_llm(
        &self,
        prompt: &str,
        utcp_client: &RhaiUtcpClient,
    ) -> FlowResult<String> {
        debug!("Calling LLM for summarization");

        // Build parameters for LLM
        let mut params = Map::new();

        let mut messages = rhai::Array::new();

        let mut system_msg = Map::new();
        system_msg.insert("role".into(), Dynamic::from("system"));
        system_msg.insert(
            "content".into(),
            Dynamic::from(
                "You are a conversation summarizer. Provide concise, accurate summaries.",
            ),
        );
        messages.push(Dynamic::from(system_msg));

        let mut user_msg = Map::new();
        user_msg.insert("role".into(), Dynamic::from("user"));
        user_msg.insert("content".into(), Dynamic::from(prompt.to_string()));
        messages.push(Dynamic::from(user_msg));

        params.insert("messages".into(), Dynamic::from(messages));
        params.insert("stream".into(), Dynamic::from(false));

        let mut options = Map::new();
        options.insert("temperature".into(), Dynamic::from(0.3)); // Low temp for factual summary
        params.insert("options".into(), Dynamic::from(options));

        // Invoke LLM (synchronously in blocking context)
        let result = tokio::task::block_in_place(|| {
            let stream = utcp_client.invoke_sync(&self.config.summarization_llm, params)?;
            stream.await_output_sync()
        })?;

        // Extract text from result
        let text = self.extract_text_from_result(&result)?;

        Ok(text)
    }

    /// Extract text from LLM result (handles multiple formats)
    fn extract_text_from_result(&self, result: &Map) -> FlowResult<String> {
        // Try {text: "..."}
        if let Some(text) = result.get("text") {
            if text.is::<String>() {
                return Ok(text.to_string());
            }
        }

        // Try {content: "..."}
        if let Some(content) = result.get("content") {
            if content.is::<String>() {
                return Ok(content.to_string());
            }
        }

        // Try {message: {content: "..."}}
        if let Some(message) = result.get("message") {
            if message.is::<Map>() {
                let message_map = message.clone().cast::<Map>();
                if let Some(content) = message_map.get("content") {
                    if content.is::<String>() {
                        return Ok(content.to_string());
                    }
                }
            }
        }

        // Fallback: stringify entire result
        warn!("Could not extract text from LLM result, using full output");
        Ok(format!("{:?}", result))
    }
}

/// Register context manager functions with Rhai engine
pub fn register_context_manager(engine: &mut Engine) {
    // Context config type
    engine.register_type_with_name::<ContextConfig>("ContextConfig");

    // Create default config
    engine.register_fn("context_config", || ContextConfig::default());

    // Create config with max tokens
    engine.register_fn("context_config", |max_tokens: i64| ContextConfig {
        max_tokens: max_tokens as usize,
        ..Default::default()
    });

    // Set config properties
    engine.register_fn(
        "set_max_tokens",
        |config: &mut ContextConfig, max_tokens: i64| {
            config.max_tokens = max_tokens as usize;
        },
    );

    engine.register_fn(
        "set_keep_recent",
        |config: &mut ContextConfig, keep_recent: i64| {
            config.keep_recent = keep_recent as usize;
        },
    );

    engine.register_fn(
        "set_summarization_llm",
        |config: &mut ContextConfig, llm: &str| {
            config.summarization_llm = llm.to_string();
        },
    );

    engine.register_fn(
        "set_focus_keywords",
        |config: &mut ContextConfig, keywords: rhai::Array| {
            config.focus_keywords = keywords.iter().map(|k| k.to_string()).collect();
        },
    );

    engine.register_fn(
        "set_strategy",
        |config: &mut ContextConfig, strategy: &str| {
            config.strategy = match strategy {
                "sliding_window" => SummarizationStrategy::SlidingWindow,
                "focus_based" => SummarizationStrategy::FocusBased,
                "hierarchical" => SummarizationStrategy::Hierarchical,
                _ => SummarizationStrategy::RecentAndSummary,
            };
        },
    );

    // Note: Actual context management is exposed via RhaiFlowContext
    // to integrate with UTCP client
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_estimate_tokens() {
        let manager = ContextManager::new(ContextConfig::default());

        let messages = vec![
            Message {
                role: "user".to_string(),
                content: "a".repeat(400), // ~100 tokens
                timestamp: None,
            },
            Message {
                role: "assistant".to_string(),
                content: "b".repeat(800), // ~200 tokens
                timestamp: None,
            },
        ];

        let tokens = manager.estimate_tokens(&messages);
        assert_eq!(tokens, 300); // 1200 chars / 4
    }

    #[test]
    fn test_format_messages() {
        let manager = ContextManager::new(ContextConfig::default());

        let messages = vec![
            Message {
                role: "user".to_string(),
                content: "Hello".to_string(),
                timestamp: None,
            },
            Message {
                role: "assistant".to_string(),
                content: "Hi there".to_string(),
                timestamp: None,
            },
        ];

        let formatted = manager.format_messages(&messages);
        assert!(formatted.contains("user: Hello"));
        assert!(formatted.contains("assistant: Hi there"));
    }

    #[test]
    fn test_context_config_default() {
        let config = ContextConfig::default();
        assert_eq!(config.max_tokens, 2000);
        assert_eq!(config.keep_recent, 5);
        assert_eq!(config.summarization_llm, "ollama.chat.llama3.2-1b.v1");
    }
}
