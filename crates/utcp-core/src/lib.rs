#![allow(clippy::large_enum_variant)] // Allow for generated protobuf enums (prost)
                                      // Library exports for testing
                                      // This file exposes internal components for unit testing

// Export the UTCP modules
pub mod context_backend;
pub mod context_manager;
pub mod jwt_session;
pub mod mesh;
pub mod mesh_routing; // Multi-hop routing
pub mod resumable_backend;
pub mod utcp_dispatcher;
pub mod utcp_gateway;
pub mod utcp_mesh;
pub mod utcp_registry; // Protobuf mesh module at crate root

#[cfg(feature = "qdrant-backend")]
pub mod context_backend_qdrant;

pub mod cost_tracker; // Generic cost tracking for all external APIs
pub mod embedding_registry;
pub mod session_tapping; // Real-time event observation with adaptive sampling

// Export gRPC reflection descriptor
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/utcp_descriptor.bin"));

pub mod test_utils {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::time::SystemTime;

    #[derive(Clone)]
    pub struct TestQueued {
        pub invocation_id: String,
        pub priority: u32,
        pub timeout_ms: u32,
        pub enqueued_at: SystemTime,
    }

    impl TestQueued {
        pub fn new(id: &str, priority: u32) -> Self {
            Self {
                invocation_id: id.to_string(),
                priority,
                timeout_ms: 0,
                enqueued_at: SystemTime::now(),
            }
        }

        pub fn with_timeout(id: &str, priority: u32, timeout_ms: u32) -> Self {
            Self {
                invocation_id: id.to_string(),
                priority,
                timeout_ms,
                enqueued_at: SystemTime::now(),
            }
        }
    }

    // Queue operations for testing
    pub fn priority_insert(queue: &mut VecDeque<TestQueued>, item: TestQueued) {
        let insert_pos = queue
            .iter()
            .position(|e| item.priority < e.priority)
            .unwrap_or(queue.len());

        if insert_pos == queue.len() {
            queue.push_back(item);
        } else {
            let mut tail: Vec<_> = queue.drain(insert_pos..).collect();
            queue.push_back(item);
            for it in tail.drain(..) {
                queue.push_back(it);
            }
        }
    }

    // Drop strategy implementations
    pub enum DropStrategy {
        Reject,
        DropOldest,
        DropLowPriority,
    }

    pub fn apply_drop_strategy(
        queue: &mut VecDeque<TestQueued>,
        strategy: DropStrategy,
        capacity: usize,
    ) -> bool {
        if queue.len() < capacity {
            return true; // has space
        }

        match strategy {
            DropStrategy::Reject => false,
            DropStrategy::DropOldest => {
                queue.pop_front();
                true
            }
            DropStrategy::DropLowPriority => {
                // Find lowest priority (highest number) and remove it
                if let Some((idx, _)) = queue
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, item)| item.priority)
                {
                    queue.remove(idx);
                    true
                } else {
                    false
                }
            }
        }
    }

    // Validation helpers for testing
    #[derive(Debug, PartialEq)]
    pub enum ValidationResult {
        Valid,
        TypeMismatch { expected: String, got: String },
        OutOfRange { min: f64, max: f64, got: f64 },
        LengthViolation { min: usize, max: usize, got: usize },
        RegexFailed { pattern: String, value: String },
        EnumViolation { allowed: Vec<String>, got: String },
    }

    pub fn validate_number_range(
        value: f64,
        min: f64,
        max: f64,
        min_inclusive: bool,
        max_inclusive: bool,
    ) -> ValidationResult {
        let min_ok = if min_inclusive {
            value >= min
        } else {
            value > min
        };
        let max_ok = if max_inclusive {
            value <= max
        } else {
            value < max
        };

        if !min_ok || !max_ok {
            ValidationResult::OutOfRange {
                min,
                max,
                got: value,
            }
        } else {
            ValidationResult::Valid
        }
    }

    pub fn validate_string_length(value: &str, min: usize, max: usize) -> ValidationResult {
        let len = value.chars().count();
        if len < min || (max > 0 && len > max) {
            ValidationResult::LengthViolation { min, max, got: len }
        } else {
            ValidationResult::Valid
        }
    }

    pub fn validate_enum(value: &str, allowed: &[String]) -> ValidationResult {
        if allowed.contains(&value.to_string()) {
            ValidationResult::Valid
        } else {
            ValidationResult::EnumViolation {
                allowed: allowed.to_vec(),
                got: value.to_string(),
            }
        }
    }

    pub fn validate_regex(value: &str, pattern: &str) -> ValidationResult {
        use regex::RegexBuilder;

        match RegexBuilder::new(pattern).build() {
            Ok(re) => {
                if re.is_match(value) {
                    ValidationResult::Valid
                } else {
                    ValidationResult::RegexFailed {
                        pattern: pattern.to_string(),
                        value: value.to_string(),
                    }
                }
            }
            Err(_) => ValidationResult::RegexFailed {
                pattern: pattern.to_string(),
                value: value.to_string(),
            },
        }
    }

    // Worker round-robin selection for testing
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Clone)]
    pub struct TestWorker {
        pub id: String,
        pub busy: Arc<AtomicBool>,
    }

    impl TestWorker {
        pub fn new(id: &str, busy: bool) -> Self {
            Self {
                id: id.to_string(),
                busy: Arc::new(AtomicBool::new(busy)),
            }
        }
    }

    pub fn round_robin_select(workers: &[TestWorker], cursor: &AtomicUsize) -> Option<TestWorker> {
        let n = workers.len();
        if n == 0 {
            return None;
        }

        let start = cursor.fetch_add(1, Ordering::SeqCst) % n;

        for i in 0..n {
            let idx = (start + i) % n;
            let worker = &workers[idx];
            if worker
                .busy
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Some(worker.clone());
            }
        }
        None
    }

    pub fn release_worker(worker: &TestWorker) {
        worker.busy.store(false, Ordering::SeqCst);
    }

    // Circuit breaker simulation for testing
    #[derive(Clone)]
    pub struct CircuitBreaker {
        max_retries: usize,
        current_retry: usize,
    }

    impl CircuitBreaker {
        pub fn new(max_retries: usize) -> Self {
            Self {
                max_retries,
                current_retry: 0,
            }
        }

        pub fn increment_retry(&mut self) -> bool {
            self.current_retry += 1;
            self.current_retry < self.max_retries
        }

        pub fn retry_count(&self) -> usize {
            self.current_retry
        }

        pub fn is_open(&self) -> bool {
            self.current_retry >= self.max_retries
        }

        pub fn reset(&mut self) {
            self.current_retry = 0;
        }
    }
}

// Export the UTCP modules
pub mod utcp;

// Re-export commonly used types at crate root for convenience
pub use utcp_gateway::{CtxStore, Gateway, GatewayConfig};
pub use utcp_mesh::MeshHub;
pub use utcp_registry::Registry;
