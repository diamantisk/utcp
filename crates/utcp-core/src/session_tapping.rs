/// Session Tapping: Real-time event observation with adaptive sampling
///
/// Enables auxiliary models (toxicity, sentiment, intent) to observe and react
/// to conversation events with minimal overhead using adaptive sampling strategies.
///
/// Architecture:
/// - SessionEventBus: Central broadcast channel for session events
/// - TapFilter: Configurable sampling and filtering
/// - TapSubscription: Individual subscriber with backpressure handling
///
/// Example:
/// ```rust
/// use utcp_core::session_tapping::*;
///
/// let event_bus = SessionEventBus::new(1000); // 1000 event buffer
///
/// // Subscribe to toxicity checks on every 5th message
/// let filter = TapFilter::builder()
///     .session_id("user_123")
///     .event_types(vec![EventType::MessageReceived])
///     .sampling(SamplingStrategy::EveryN { n: 5 })
///     .build();
///
/// let mut tap_rx = event_bus.subscribe(filter);
///
/// // Process events
/// while let Ok(event) = tap_rx.recv().await {
///     match event {
///         SessionEvent::MessageReceived { content, .. } => {
///             // Run toxicity check
///         }
///         _ => {}
///     }
/// }
/// ```
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::time::{Duration, Instant};
use tracing::{debug, info, warn};

// ============================================================================
// Event Types
// ============================================================================

/// Session event types that can be tapped
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EventType {
    /// User message received
    MessageReceived,
    /// LLM invocation started
    LLMStarted,
    /// LLM streaming chunk
    LLMPartial,
    /// LLM invocation completed
    LLMCompleted,
    /// Tool invoked
    ToolInvoked,
    /// Context updated (memory, knowledge)
    ContextUpdated,
    /// Guard triggered (toxicity, PII, etc.)
    GuardTriggered,
}

/// Session event with full context
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SessionEvent {
    /// User message received
    MessageReceived {
        session_id: String,
        agent_id: String,
        content: String,
        timestamp: i64,
        metadata: HashMap<String, String>,
    },

    /// LLM invocation started
    LLMStarted {
        session_id: String,
        model: String,
        prompt_tokens: u32,
        timestamp: i64,
    },

    /// LLM streaming chunk
    LLMPartial {
        session_id: String,
        chunk: String,
        chunk_index: u32,
        timestamp: i64,
    },

    /// LLM invocation completed
    LLMCompleted {
        session_id: String,
        response: String,
        total_tokens: u32,
        latency_ms: u64,
        timestamp: i64,
    },

    /// Tool invoked
    ToolInvoked {
        session_id: String,
        tool_name: String,
        status: String, // "started" | "completed" | "failed"
        timestamp: i64,
    },

    /// Context updated (memory, knowledge)
    ContextUpdated {
        session_id: String,
        update_type: String, // "memory_stored" | "knowledge_updated"
        timestamp: i64,
    },

    /// Guard triggered
    GuardTriggered {
        session_id: String,
        guard_type: String, // "toxicity" | "pii" | "rate_limit"
        action: String,     // "blocked" | "escalated" | "warned"
        score: f64,
        timestamp: i64,
    },
}

impl SessionEvent {
    /// Get session ID from event
    pub fn session_id(&self) -> &str {
        match self {
            SessionEvent::MessageReceived { session_id, .. }
            | SessionEvent::LLMStarted { session_id, .. }
            | SessionEvent::LLMPartial { session_id, .. }
            | SessionEvent::LLMCompleted { session_id, .. }
            | SessionEvent::ToolInvoked { session_id, .. }
            | SessionEvent::ContextUpdated { session_id, .. }
            | SessionEvent::GuardTriggered { session_id, .. } => session_id,
        }
    }

    /// Get event type
    pub fn event_type(&self) -> EventType {
        match self {
            SessionEvent::MessageReceived { .. } => EventType::MessageReceived,
            SessionEvent::LLMStarted { .. } => EventType::LLMStarted,
            SessionEvent::LLMPartial { .. } => EventType::LLMPartial,
            SessionEvent::LLMCompleted { .. } => EventType::LLMCompleted,
            SessionEvent::ToolInvoked { .. } => EventType::ToolInvoked,
            SessionEvent::ContextUpdated { .. } => EventType::ContextUpdated,
            SessionEvent::GuardTriggered { .. } => EventType::GuardTriggered,
        }
    }

    /// Get timestamp
    pub fn timestamp(&self) -> i64 {
        match self {
            SessionEvent::MessageReceived { timestamp, .. }
            | SessionEvent::LLMStarted { timestamp, .. }
            | SessionEvent::LLMPartial { timestamp, .. }
            | SessionEvent::LLMCompleted { timestamp, .. }
            | SessionEvent::ToolInvoked { timestamp, .. }
            | SessionEvent::ContextUpdated { timestamp, .. }
            | SessionEvent::GuardTriggered { timestamp, .. } => *timestamp,
        }
    }
}

// ============================================================================
// Sampling Strategies
// ============================================================================

/// Adaptive sampling strategies
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SamplingStrategy {
    /// Always sample (no filtering)
    Always,

    /// Sample every Nth event
    EveryN { n: u64 },

    /// Sample at fixed time intervals (seconds)
    TimeBased { interval_secs: u64 },

    /// Sample with probability P (0.0 - 1.0)
    Probabilistic { probability: f64 },

    /// Sample first K events per time window
    Windowed { window_secs: u64, max_samples: u64 },

    /// Never sample (effectively disabled)
    Never,
}

impl Default for SamplingStrategy {
    fn default() -> Self {
        SamplingStrategy::Always
    }
}

/// Sampling state tracker
#[derive(Debug)]
struct SamplingState {
    strategy: SamplingStrategy,
    event_count: u64,
    last_sample_time: Option<Instant>,
    window_start: Option<Instant>,
    window_count: u64,
}

impl SamplingState {
    fn new(strategy: SamplingStrategy) -> Self {
        Self {
            strategy,
            event_count: 0,
            last_sample_time: None,
            window_start: None,
            window_count: 0,
        }
    }

    /// Check if event should be sampled
    fn should_sample(&mut self) -> bool {
        self.event_count += 1;
        let now = Instant::now();

        match &self.strategy {
            SamplingStrategy::Always => true,
            SamplingStrategy::Never => false,

            SamplingStrategy::EveryN { n } => self.event_count % n == 0,

            SamplingStrategy::TimeBased { interval_secs } => {
                let interval = Duration::from_secs(*interval_secs);
                if let Some(last) = self.last_sample_time {
                    if now.duration_since(last) >= interval {
                        self.last_sample_time = Some(now);
                        true
                    } else {
                        false
                    }
                } else {
                    self.last_sample_time = Some(now);
                    true
                }
            }

            SamplingStrategy::Probabilistic { probability } => {
                use rand::Rng;
                let mut rng = rand::thread_rng();
                rng.gen::<f64>() < *probability
            }

            SamplingStrategy::Windowed {
                window_secs,
                max_samples,
            } => {
                let window_duration = Duration::from_secs(*window_secs);

                // Reset window if needed
                if let Some(start) = self.window_start {
                    if now.duration_since(start) >= window_duration {
                        self.window_start = Some(now);
                        self.window_count = 0;
                    }
                } else {
                    self.window_start = Some(now);
                    self.window_count = 0;
                }

                // Check if within budget
                if self.window_count < *max_samples {
                    self.window_count += 1;
                    true
                } else {
                    false
                }
            }
        }
    }
}

// ============================================================================
// Tap Filter
// ============================================================================

/// Filter configuration for tap subscriptions
#[derive(Debug, Clone)]
pub struct TapFilter {
    /// Session ID filter (None = all sessions)
    pub session_id: Option<String>,

    /// Agent ID filter (None = all agents)
    pub agent_id: Option<String>,

    /// Event type filter (empty = all types)
    pub event_types: Vec<EventType>,

    /// Sampling strategy
    pub sampling: SamplingStrategy,

    /// Maximum backlog before dropping (0 = unlimited)
    pub max_backlog: usize,
}

impl TapFilter {
    pub fn builder() -> TapFilterBuilder {
        TapFilterBuilder::default()
    }

    /// Check if event matches filter (before sampling)
    fn matches(&self, event: &SessionEvent) -> bool {
        // Check session ID
        if let Some(ref sid) = self.session_id {
            if event.session_id() != sid {
                return false;
            }
        }

        // Check agent ID (only for MessageReceived events)
        if let Some(ref aid) = self.agent_id {
            if let SessionEvent::MessageReceived { agent_id, .. } = event {
                if agent_id != aid {
                    return false;
                }
            }
        }

        // Check event type
        if !self.event_types.is_empty() && !self.event_types.contains(&event.event_type()) {
            return false;
        }

        true
    }
}

/// Builder for TapFilter
#[derive(Default)]
pub struct TapFilterBuilder {
    session_id: Option<String>,
    agent_id: Option<String>,
    event_types: Vec<EventType>,
    sampling: SamplingStrategy,
    max_backlog: usize,
}

impl TapFilterBuilder {
    pub fn session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    pub fn agent_id(mut self, agent_id: impl Into<String>) -> Self {
        self.agent_id = Some(agent_id.into());
        self
    }

    pub fn event_types(mut self, types: Vec<EventType>) -> Self {
        self.event_types = types;
        self
    }

    pub fn sampling(mut self, strategy: SamplingStrategy) -> Self {
        self.sampling = strategy;
        self
    }

    pub fn max_backlog(mut self, size: usize) -> Self {
        self.max_backlog = size;
        self
    }

    pub fn build(self) -> TapFilter {
        TapFilter {
            session_id: self.session_id,
            agent_id: self.agent_id,
            event_types: self.event_types,
            sampling: self.sampling,
            max_backlog: self.max_backlog,
        }
    }
}

// ============================================================================
// Session Event Bus
// ============================================================================

/// Central event bus for session tapping
pub struct SessionEventBus {
    /// Broadcast channel for events
    tx: broadcast::Sender<SessionEvent>,

    /// Metrics
    events_published: Arc<std::sync::atomic::AtomicU64>,
    active_taps: Arc<std::sync::atomic::AtomicU64>,
}

impl SessionEventBus {
    /// Create new event bus with buffer capacity
    pub fn new(capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(capacity);

        Self {
            tx,
            events_published: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            active_taps: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Publish event to all subscribers
    pub fn publish(&self, event: SessionEvent) {
        // Increment counter
        self.events_published
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // Broadcast (if no receivers, send() will fail silently)
        let _ = self.tx.send(event);
    }

    /// Subscribe to events with filter
    pub fn subscribe(&self, filter: TapFilter) -> TapReceiver {
        let rx = self.tx.subscribe();

        self.active_taps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        info!(
            session_id = ?filter.session_id,
            event_types = ?filter.event_types,
            sampling = ?filter.sampling,
            "Tap subscription created"
        );

        // Clone sampling before moving filter
        let sampling_state = SamplingState::new(filter.sampling.clone());

        TapReceiver {
            rx,
            filter,
            sampling_state,
            events_received: 0,
            events_sampled: 0,
        }
    }

    /// Get metrics
    pub fn metrics(&self) -> EventBusMetrics {
        EventBusMetrics {
            events_published: self
                .events_published
                .load(std::sync::atomic::Ordering::Relaxed),
            active_taps: self.active_taps.load(std::sync::atomic::Ordering::Relaxed),
        }
    }
}

/// Metrics for event bus
#[derive(Debug, Clone)]
pub struct EventBusMetrics {
    pub events_published: u64,
    pub active_taps: u64,
}

// ============================================================================
// Tap Receiver
// ============================================================================

/// Receiver for tapped events with filtering and sampling
pub struct TapReceiver {
    rx: broadcast::Receiver<SessionEvent>,
    filter: TapFilter,
    sampling_state: SamplingState,
    events_received: u64,
    events_sampled: u64,
}

impl TapReceiver {
    /// Receive next sampled event (blocking)
    pub async fn recv(&mut self) -> Result<SessionEvent, TapError> {
        loop {
            match self.rx.recv().await {
                Ok(event) => {
                    self.events_received += 1;

                    // Check filter match
                    if !self.filter.matches(&event) {
                        continue;
                    }

                    // Check sampling
                    if !self.sampling_state.should_sample() {
                        continue;
                    }

                    self.events_sampled += 1;

                    debug!(
                        session_id = %event.session_id(),
                        event_type = ?event.event_type(),
                        sampling_rate = %(self.events_sampled as f64 / self.events_received as f64),
                        "Event sampled"
                    );

                    return Ok(event);
                }
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    warn!(skipped = %skipped, "Tap receiver lagged, events skipped");
                    // Continue to next event
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    return Err(TapError::ChannelClosed);
                }
            }
        }
    }

    /// Try to receive without blocking
    pub fn try_recv(&mut self) -> Result<Option<SessionEvent>, TapError> {
        loop {
            match self.rx.try_recv() {
                Ok(event) => {
                    self.events_received += 1;

                    // Check filter match
                    if !self.filter.matches(&event) {
                        continue;
                    }

                    // Check sampling
                    if !self.sampling_state.should_sample() {
                        continue;
                    }

                    self.events_sampled += 1;
                    return Ok(Some(event));
                }
                Err(broadcast::error::TryRecvError::Empty) => {
                    return Ok(None);
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    warn!(skipped = %skipped, "Tap receiver lagged, events skipped");
                    continue;
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    return Err(TapError::ChannelClosed);
                }
            }
        }
    }

    /// Get sampling rate (events sampled / events received)
    pub fn sampling_rate(&self) -> f64 {
        if self.events_received == 0 {
            0.0
        } else {
            self.events_sampled as f64 / self.events_received as f64
        }
    }

    /// Get metrics
    pub fn metrics(&self) -> TapReceiverMetrics {
        TapReceiverMetrics {
            events_received: self.events_received,
            events_sampled: self.events_sampled,
            sampling_rate: self.sampling_rate(),
        }
    }
}

/// Metrics for tap receiver
#[derive(Debug, Clone)]
pub struct TapReceiverMetrics {
    pub events_received: u64,
    pub events_sampled: u64,
    pub sampling_rate: f64,
}

// ============================================================================
// Error Types
// ============================================================================

#[derive(Debug, thiserror::Error)]
pub enum TapError {
    #[error("Tap channel closed")]
    ChannelClosed,

    #[error("Backpressure: too many queued events")]
    Backpressure,

    #[error("Filter error: {0}")]
    FilterError(String),
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_event_bus_publish_subscribe() {
        let bus = SessionEventBus::new(100);

        let filter = TapFilter::builder()
            .session_id("test_session")
            .event_types(vec![EventType::MessageReceived])
            .build();

        let mut tap = bus.subscribe(filter);

        // Publish event
        bus.publish(SessionEvent::MessageReceived {
            session_id: "test_session".to_string(),
            agent_id: "agent1".to_string(),
            content: "Hello".to_string(),
            timestamp: 12345,
            metadata: HashMap::new(),
        });

        // Receive event
        let event = tap.recv().await.unwrap();
        assert_eq!(event.session_id(), "test_session");
    }

    #[tokio::test]
    async fn test_sampling_every_n() {
        let bus = SessionEventBus::new(100);

        let filter = TapFilter::builder()
            .sampling(SamplingStrategy::EveryN { n: 3 })
            .build();

        let mut tap = bus.subscribe(filter);

        // Publish 10 events
        for i in 0..10 {
            bus.publish(SessionEvent::MessageReceived {
                session_id: "test".to_string(),
                agent_id: "agent1".to_string(),
                content: format!("Message {}", i),
                timestamp: i as i64,
                metadata: HashMap::new(),
            });
        }

        // Should receive events at indices 2, 5, 8 (0-indexed, so 3rd, 6th, 9th)
        let event1 = tap.recv().await.unwrap();
        let event2 = tap.recv().await.unwrap();
        let event3 = tap.recv().await.unwrap();

        // Check sampling rate
        let metrics = tap.metrics();
        assert_eq!(metrics.events_sampled, 3);
        assert!((metrics.sampling_rate - 0.3).abs() < 0.01); // ~30%
    }

    #[tokio::test]
    async fn test_filter_session_id() {
        let bus = SessionEventBus::new(100);

        let filter = TapFilter::builder().session_id("session_1").build();

        let mut tap = bus.subscribe(filter);

        // Publish events for different sessions
        bus.publish(SessionEvent::MessageReceived {
            session_id: "session_1".to_string(),
            agent_id: "agent1".to_string(),
            content: "Match".to_string(),
            timestamp: 1,
            metadata: HashMap::new(),
        });

        bus.publish(SessionEvent::MessageReceived {
            session_id: "session_2".to_string(),
            agent_id: "agent1".to_string(),
            content: "No match".to_string(),
            timestamp: 2,
            metadata: HashMap::new(),
        });

        // Should only receive session_1 event
        let event = tap.recv().await.unwrap();
        assert_eq!(event.session_id(), "session_1");

        // Next recv should block (no more matching events)
        assert!(tap.try_recv().unwrap().is_none());
    }
}
