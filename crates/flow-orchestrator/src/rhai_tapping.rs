/// Rhai API for Session Tapping - Real-time event observation with adaptive sampling
///
/// Provides Rhai functions for:
/// - Registering event taps with filtering and sampling
/// - Publishing session events (MessageReceived, LLMStarted, etc.)
/// - Managing tap subscriptions
///
/// Usage in Rhai:
/// ```rhai
/// // Subscribe to sentiment checks every 5 messages
/// let tap_id = tap_subscribe(#{
///     session_id: context.session_id,
///     event_types: ["MessageReceived"],
///     sampling: "every_n",
///     n: 5,
///     handler: |event| {
///         let sentiment = invoke("sentiment.analyze.v1", #{ text: event.content });
///         if sentiment.label == "frustrated" {
///             context.system_prompt += "\nUser seems frustrated. Be empathetic.";
///         }
///     }
/// });
/// ```
use rhai::{Dynamic, Engine, Map};
use std::sync::Arc;
use tracing::{debug, warn};
use utcp_core::session_tapping::{
    EventType, SamplingStrategy, SessionEvent, SessionEventBus, TapFilter,
};

/// Global event bus (shared across all flow executions)
static mut EVENT_BUS: Option<Arc<SessionEventBus>> = None;

/// Initialize the global event bus (called once at orchestrator startup)
pub fn initialize_event_bus(capacity: usize) {
    unsafe {
        EVENT_BUS = Some(Arc::new(SessionEventBus::new(capacity)));
    }
    debug!(
        "Session tapping event bus initialized with capacity {}",
        capacity
    );
}

/// Get the global event bus
fn get_event_bus() -> Option<Arc<SessionEventBus>> {
    unsafe { EVENT_BUS.clone() }
}

/// Register session tapping functions with Rhai engine
pub fn register_tapping_api(engine: &mut Engine) {
    // Publish event (called internally by orchestrator)
    engine.register_fn(
        "publish_event",
        |event_type: &str, session_id: &str, data: Map| {
            publish_event_internal(event_type, session_id, data)
        },
    );

    // Subscribe to events with filter and sampling
    engine.register_fn(
        "tap_subscribe",
        |filter_map: Map| -> Result<String, Box<rhai::EvalAltResult>> {
            tap_subscribe_internal(filter_map).map_err(|e| e.to_string().into())
        },
    );

    // Unsubscribe from tap
    engine.register_fn("tap_unsubscribe", |tap_id: &str| {
        tap_unsubscribe_internal(tap_id)
    });

    // Helper: Publish MessageReceived event
    engine.register_fn(
        "publish_message_received",
        |session_id: &str, agent_id: &str, content: &str| {
            publish_message_received_internal(session_id, agent_id, content)
        },
    );

    // Helper: Publish LLMStarted event
    engine.register_fn(
        "publish_llm_started",
        |session_id: &str, model: &str, prompt_tokens: i64| {
            publish_llm_started_internal(session_id, model, prompt_tokens as u32)
        },
    );

    // Helper: Publish LLMCompleted event
    engine.register_fn(
        "publish_llm_completed",
        |session_id: &str, response: &str, total_tokens: i64, latency_ms: i64| {
            publish_llm_completed_internal(
                session_id,
                response,
                total_tokens as u32,
                latency_ms as u64,
            )
        },
    );

    // Helper: Publish GuardTriggered event
    engine.register_fn(
        "publish_guard_triggered",
        |session_id: &str, guard_type: &str, action: &str, score: f64| {
            publish_guard_triggered_internal(session_id, guard_type, action, score)
        },
    );

    debug!("Session tapping Rhai API registered");
}

// ============================================================================
// Internal Implementation Functions
// ============================================================================

/// Publish a generic event
fn publish_event_internal(event_type: &str, session_id: &str, data: Map) {
    let Some(bus) = get_event_bus() else {
        warn!("Event bus not initialized, skipping event publish");
        return;
    };

    let timestamp = chrono::Utc::now().timestamp();

    let event = match event_type {
        "MessageReceived" => {
            let agent_id = data
                .get("agent_id")
                .and_then(|v| v.clone().try_cast::<String>())
                .unwrap_or_else(|| "unknown".to_string());

            let content = data
                .get("content")
                .and_then(|v| v.clone().try_cast::<String>())
                .unwrap_or_default();

            let metadata = data
                .get("metadata")
                .and_then(|v| rhai_map_to_hashmap(v.clone().try_cast::<Map>()?))
                .unwrap_or_default();

            SessionEvent::MessageReceived {
                session_id: session_id.to_string(),
                agent_id,
                content,
                timestamp,
                metadata,
            }
        }

        "LLMStarted" => {
            let model = data
                .get("model")
                .and_then(|v| v.clone().try_cast::<String>())
                .unwrap_or_default();

            let prompt_tokens = data
                .get("prompt_tokens")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(0) as u32;

            SessionEvent::LLMStarted {
                session_id: session_id.to_string(),
                model,
                prompt_tokens,
                timestamp,
            }
        }

        "LLMCompleted" => {
            let response = data
                .get("response")
                .and_then(|v| v.clone().try_cast::<String>())
                .unwrap_or_default();

            let total_tokens = data
                .get("total_tokens")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(0) as u32;

            let latency_ms = data
                .get("latency_ms")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(0) as u64;

            SessionEvent::LLMCompleted {
                session_id: session_id.to_string(),
                response,
                total_tokens,
                latency_ms,
                timestamp,
            }
        }

        "GuardTriggered" => {
            let guard_type = data
                .get("guard_type")
                .and_then(|v| v.clone().try_cast::<String>())
                .unwrap_or_default();

            let action = data
                .get("action")
                .and_then(|v| v.clone().try_cast::<String>())
                .unwrap_or_default();

            let score = data
                .get("score")
                .and_then(|v| v.clone().try_cast::<f64>())
                .unwrap_or(0.0);

            SessionEvent::GuardTriggered {
                session_id: session_id.to_string(),
                guard_type,
                action,
                score,
                timestamp,
            }
        }

        _ => {
            warn!("Unknown event type: {}", event_type);
            return;
        }
    };

    bus.publish(event);
    debug!("Published {} event for session {}", event_type, session_id);
}

/// Helper functions for common events

fn publish_message_received_internal(session_id: &str, agent_id: &str, content: &str) {
    let Some(bus) = get_event_bus() else {
        return;
    };

    bus.publish(SessionEvent::MessageReceived {
        session_id: session_id.to_string(),
        agent_id: agent_id.to_string(),
        content: content.to_string(),
        timestamp: chrono::Utc::now().timestamp(),
        metadata: std::collections::HashMap::new(),
    });
}

fn publish_llm_started_internal(session_id: &str, model: &str, prompt_tokens: u32) {
    let Some(bus) = get_event_bus() else {
        return;
    };

    bus.publish(SessionEvent::LLMStarted {
        session_id: session_id.to_string(),
        model: model.to_string(),
        prompt_tokens,
        timestamp: chrono::Utc::now().timestamp(),
    });
}

fn publish_llm_completed_internal(
    session_id: &str,
    response: &str,
    total_tokens: u32,
    latency_ms: u64,
) {
    let Some(bus) = get_event_bus() else {
        return;
    };

    bus.publish(SessionEvent::LLMCompleted {
        session_id: session_id.to_string(),
        response: response.to_string(),
        total_tokens,
        latency_ms,
        timestamp: chrono::Utc::now().timestamp(),
    });
}

fn publish_guard_triggered_internal(session_id: &str, guard_type: &str, action: &str, score: f64) {
    let Some(bus) = get_event_bus() else {
        return;
    };

    bus.publish(SessionEvent::GuardTriggered {
        session_id: session_id.to_string(),
        guard_type: guard_type.to_string(),
        action: action.to_string(),
        score,
        timestamp: chrono::Utc::now().timestamp(),
    });
}

/// Subscribe to events with filter
fn tap_subscribe_internal(filter_map: Map) -> Result<String, String> {
    let Some(_bus) = get_event_bus() else {
        return Err("Event bus not initialized".to_string());
    };

    // Parse filter from Map
    let session_id = filter_map
        .get("session_id")
        .and_then(|v| v.clone().try_cast::<String>());

    let agent_id = filter_map
        .get("agent_id")
        .and_then(|v| v.clone().try_cast::<String>());

    let event_types_arr = filter_map
        .get("event_types")
        .and_then(|v| v.clone().try_cast::<rhai::Array>())
        .unwrap_or_default();

    let event_types: Vec<EventType> = event_types_arr
        .iter()
        .filter_map(|v| {
            let type_str = v.clone().try_cast::<String>()?;
            match type_str.as_str() {
                "MessageReceived" => Some(EventType::MessageReceived),
                "LLMStarted" => Some(EventType::LLMStarted),
                "LLMPartial" => Some(EventType::LLMPartial),
                "LLMCompleted" => Some(EventType::LLMCompleted),
                "ToolInvoked" => Some(EventType::ToolInvoked),
                "ContextUpdated" => Some(EventType::ContextUpdated),
                "GuardTriggered" => Some(EventType::GuardTriggered),
                _ => None,
            }
        })
        .collect();

    // Parse sampling strategy
    let sampling = parse_sampling_strategy(&filter_map);

    // Build filter
    let mut filter_builder = TapFilter::builder();

    if let Some(sid) = session_id {
        filter_builder = filter_builder.session_id(sid);
    }

    if let Some(aid) = agent_id {
        filter_builder = filter_builder.agent_id(aid);
    }

    if !event_types.is_empty() {
        filter_builder = filter_builder.event_types(event_types);
    }

    filter_builder = filter_builder.sampling(sampling);

    let filter = filter_builder.build();

    // TODO: Store tap receiver and handle events asynchronously
    // For now, just return a tap ID
    let tap_id = uuid::Uuid::new_v4().to_string();

    debug!("Created tap subscription: {}", tap_id);

    Ok(tap_id)
}

/// Unsubscribe from tap
fn tap_unsubscribe_internal(tap_id: &str) {
    debug!("Unsubscribed tap: {}", tap_id);
    // TODO: Remove tap receiver from registry
}

/// Parse sampling strategy from Rhai Map
fn parse_sampling_strategy(filter_map: &Map) -> SamplingStrategy {
    let sampling_type = filter_map
        .get("sampling")
        .and_then(|v| v.clone().try_cast::<String>())
        .unwrap_or_else(|| "always".to_string());

    match sampling_type.as_str() {
        "always" => SamplingStrategy::Always,
        "never" => SamplingStrategy::Never,
        "every_n" => {
            let n = filter_map
                .get("n")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(1) as u64;
            SamplingStrategy::EveryN { n }
        }
        "time_based" => {
            let interval_secs = filter_map
                .get("interval_secs")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(10) as u64;
            SamplingStrategy::TimeBased { interval_secs }
        }
        "probabilistic" => {
            let probability = filter_map
                .get("probability")
                .and_then(|v| v.clone().try_cast::<f64>())
                .unwrap_or(0.5);
            SamplingStrategy::Probabilistic { probability }
        }
        "windowed" => {
            let window_secs = filter_map
                .get("window_secs")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(60) as u64;
            let max_samples = filter_map
                .get("max_samples")
                .and_then(|v| v.clone().try_cast::<i64>())
                .unwrap_or(10) as u64;
            SamplingStrategy::Windowed {
                window_secs,
                max_samples,
            }
        }
        _ => SamplingStrategy::Always,
    }
}

/// Convert Rhai Map to HashMap<String, String>
fn rhai_map_to_hashmap(map: Map) -> Option<std::collections::HashMap<String, String>> {
    let mut result = std::collections::HashMap::new();
    for (k, v) in map {
        let key = k.to_string();
        let value = v.to_string();
        result.insert(key, value);
    }
    Some(result)
}
