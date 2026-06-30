use crate::error::{FlowError, FlowResult};
use crate::rhai_context::{RhaiInvocationStream, RhaiUtcpClient};
use rhai::{Dynamic, Engine, EvalAltResult, Map};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Retry configuration for tool invocations
#[derive(Clone, Debug)]
pub struct RetryConfig {
    pub max_retries: i32,
    pub initial_backoff_ms: i32,
    pub max_backoff_ms: i32,
    pub backoff_multiplier: f64,
    pub circuit_breaker_threshold: i32,
    pub circuit_breaker_timeout_secs: i32,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_backoff_ms: 1000,
            max_backoff_ms: 30000,
            backoff_multiplier: 2.0,
            circuit_breaker_threshold: 5,
            circuit_breaker_timeout_secs: 60,
        }
    }
}

/// Circuit breaker state
#[derive(Clone, Debug, PartialEq)]
enum CircuitState {
    Closed,   // Normal operation
    Open,     // Failing, reject requests
    HalfOpen, // Testing if recovered
}

/// Circuit breaker for tool invocations
pub struct CircuitBreaker {
    failure_count: AtomicU32,
    success_count: AtomicU32,
    state: Arc<Mutex<CircuitState>>,
    last_failure_time: Arc<Mutex<Option<Instant>>>,
    threshold: i32,
    timeout: Duration,
}

impl CircuitBreaker {
    pub fn new(threshold: i32, timeout_secs: i32) -> Self {
        Self {
            failure_count: AtomicU32::new(0),
            success_count: AtomicU32::new(0),
            state: Arc::new(Mutex::new(CircuitState::Closed)),
            last_failure_time: Arc::new(Mutex::new(None)),
            threshold,
            timeout: Duration::from_secs(timeout_secs as u64),
        }
    }

    /// Check if request should be allowed
    pub fn allow_request(&self) -> bool {
        let mut state = self.state.lock().unwrap();

        match *state {
            CircuitState::Closed => true,
            CircuitState::Open => {
                // Check if timeout has passed
                let last_failure = self.last_failure_time.lock().unwrap();
                if let Some(failure_time) = *last_failure {
                    if failure_time.elapsed() >= self.timeout {
                        // Try half-open state
                        *state = CircuitState::HalfOpen;
                        info!("Circuit breaker transitioning to HalfOpen state");
                        return true;
                    }
                }
                false
            }
            CircuitState::HalfOpen => true,
        }
    }

    /// Record successful invocation
    pub fn record_success(&self) {
        let prev_count = self.success_count.fetch_add(1, Ordering::SeqCst);
        let mut state = self.state.lock().unwrap();

        match *state {
            CircuitState::HalfOpen => {
                // After successful call in half-open, close the circuit
                *state = CircuitState::Closed;
                self.failure_count.store(0, Ordering::SeqCst);
                info!("Circuit breaker closed after successful recovery");
            }
            CircuitState::Closed => {
                // Normal operation
                if prev_count % 100 == 0 {
                    debug!("Circuit breaker: {} successful calls", prev_count + 1);
                }
            }
            _ => {}
        }
    }

    /// Record failed invocation
    pub fn record_failure(&self) {
        let failures = self.failure_count.fetch_add(1, Ordering::SeqCst) + 1;
        let mut state = self.state.lock().unwrap();

        match *state {
            CircuitState::Closed => {
                if failures >= self.threshold as u32 {
                    *state = CircuitState::Open;
                    *self.last_failure_time.lock().unwrap() = Some(Instant::now());
                    warn!(
                        "Circuit breaker opened after {} failures (threshold: {})",
                        failures, self.threshold
                    );
                }
            }
            CircuitState::HalfOpen => {
                // Failure in half-open -> back to open
                *state = CircuitState::Open;
                *self.last_failure_time.lock().unwrap() = Some(Instant::now());
                warn!("Circuit breaker re-opened after failure in HalfOpen state");
            }
            _ => {}
        }
    }

    pub fn get_state(&self) -> String {
        let state = self.state.lock().unwrap();
        format!("{:?}", *state)
    }

    pub fn get_failure_count(&self) -> i32 {
        self.failure_count.load(Ordering::SeqCst) as i32
    }

    pub fn get_success_count(&self) -> i32 {
        self.success_count.load(Ordering::SeqCst) as i32
    }

    pub fn reset(&self) {
        self.failure_count.store(0, Ordering::SeqCst);
        self.success_count.store(0, Ordering::SeqCst);
        *self.state.lock().unwrap() = CircuitState::Closed;
        *self.last_failure_time.lock().unwrap() = None;
        info!("Circuit breaker manually reset");
    }
}

/// Global circuit breaker registry (per tool)
pub struct CircuitBreakerRegistry {
    breakers: Arc<Mutex<HashMap<String, Arc<CircuitBreaker>>>>,
    default_config: RetryConfig,
}

impl CircuitBreakerRegistry {
    pub fn new(default_config: RetryConfig) -> Self {
        Self {
            breakers: Arc::new(Mutex::new(HashMap::new())),
            default_config,
        }
    }

    /// Get or create circuit breaker for a tool
    pub fn get_breaker(&self, tool_name: &str) -> Arc<CircuitBreaker> {
        let mut breakers = self.breakers.lock().unwrap();

        breakers
            .entry(tool_name.to_string())
            .or_insert_with(|| {
                Arc::new(CircuitBreaker::new(
                    self.default_config.circuit_breaker_threshold,
                    self.default_config.circuit_breaker_timeout_secs,
                ))
            })
            .clone()
    }

    /// Get statistics for all circuit breakers
    pub fn get_stats(&self) -> Map {
        let breakers = self.breakers.lock().unwrap();
        let mut stats = Map::new();

        for (tool_name, breaker) in breakers.iter() {
            let mut tool_stats = Map::new();
            tool_stats.insert("state".into(), Dynamic::from(breaker.get_state()));
            tool_stats.insert(
                "failures".into(),
                Dynamic::from(breaker.get_failure_count() as i64),
            );
            tool_stats.insert(
                "successes".into(),
                Dynamic::from(breaker.get_success_count() as i64),
            );
            stats.insert(tool_name.clone().into(), Dynamic::from(tool_stats));
        }

        stats
    }

    /// Reset all circuit breakers
    pub fn reset_all(&self) {
        let breakers = self.breakers.lock().unwrap();
        for breaker in breakers.values() {
            breaker.reset();
        }
        info!("All circuit breakers reset");
    }
}

/// Enhanced UTCP client with retry and circuit breaker
pub struct RetryableUtcpClient {
    inner: RhaiUtcpClient,
    config: RetryConfig,
    registry: Arc<CircuitBreakerRegistry>,
}

impl RetryableUtcpClient {
    pub fn new(
        inner: RhaiUtcpClient,
        config: RetryConfig,
        registry: Arc<CircuitBreakerRegistry>,
    ) -> Self {
        Self {
            inner,
            config,
            registry,
        }
    }

    /// Invoke with retry and circuit breaker
    pub fn invoke_with_retry(
        &self,
        tool_name: &str,
        params: Map,
    ) -> FlowResult<RhaiInvocationStream> {
        let breaker = self.registry.get_breaker(tool_name);

        // Check circuit breaker
        if !breaker.allow_request() {
            return Err(FlowError::ExecutionFailed(format!(
                "Circuit breaker is OPEN for tool '{}'. Too many recent failures.",
                tool_name
            )));
        }

        let mut attempt = 0;
        let mut last_error_msg: Option<String> = None;
        let mut backoff_ms = self.config.initial_backoff_ms;

        while attempt < self.config.max_retries {
            attempt += 1;

            debug!(
                "Invoking tool '{}' (attempt {}/{})",
                tool_name, attempt, self.config.max_retries
            );

            // Clone params for retry
            let params_clone = params.clone();

            // Try invocation
            match self.inner.invoke_sync(tool_name, params_clone) {
                Ok(stream) => {
                    // Success!
                    breaker.record_success();
                    info!(
                        "Tool '{}' invoked successfully (attempt {})",
                        tool_name, attempt
                    );
                    return Ok(stream);
                }
                Err(e) => {
                    let err_msg = e.to_string();
                    last_error_msg = Some(err_msg.clone());
                    warn!(
                        "Tool '{}' invocation failed (attempt {}): {}",
                        tool_name, attempt, e
                    );

                    // Check if we should retry
                    if !self.should_retry(&e) {
                        warn!("Error is not retryable, aborting: {}", e);
                        breaker.record_failure();
                        return Err(e);
                    }

                    // Record failure (but don't break circuit yet if retrying)
                    if attempt >= self.config.max_retries {
                        breaker.record_failure();
                    }

                    // Exponential backoff
                    if attempt < self.config.max_retries {
                        debug!("Waiting {}ms before retry", backoff_ms);
                        std::thread::sleep(Duration::from_millis(backoff_ms as u64));

                        backoff_ms = ((backoff_ms as f64) * self.config.backoff_multiplier) as i32;
                        backoff_ms = backoff_ms.min(self.config.max_backoff_ms);
                    }
                }
            }
        }

        // All retries exhausted
        breaker.record_failure();
        Err(FlowError::ExecutionFailed(last_error_msg.unwrap_or_else(
            || {
                format!(
                    "Tool '{}' failed after {} retries",
                    tool_name, self.config.max_retries
                )
            },
        )))
    }

    /// Determine if error is retryable
    fn should_retry(&self, error: &FlowError) -> bool {
        match error {
            FlowError::UtcpError(msg) => {
                // Retry on transient network errors
                msg.contains("timeout")
                    || msg.contains("connection")
                    || msg.contains("unavailable")
                    || msg.contains("deadline exceeded")
            }
            FlowError::ExecutionFailed(msg) => {
                // Retry on execution timeouts
                msg.contains("timeout") || msg.contains("timed out")
            }
            FlowError::MissingParameter(_) => false, // Not retryable
            FlowError::InvalidParameter(_) => false, // Not retryable
            FlowError::ValidationFailed(_) => false, // Not retryable
            _ => false,                              // Default: not retryable
        }
    }
}

/// Register retry-related functions with Rhai engine
pub fn register_retry_helpers(engine: &mut Engine, registry: Arc<CircuitBreakerRegistry>) {
    // Create retry config
    engine.register_type_with_name::<RetryConfig>("RetryConfig");

    // Retry config constructor
    engine.register_fn("retry_config", || RetryConfig::default());

    engine.register_fn("retry_config", |max_retries: i64| RetryConfig {
        max_retries: max_retries as i32,
        ..Default::default()
    });

    engine.register_fn(
        "retry_config",
        |max_retries: i64, initial_backoff_ms: i64| RetryConfig {
            max_retries: max_retries as i32,
            initial_backoff_ms: initial_backoff_ms as i32,
            ..Default::default()
        },
    );

    // Retry config setters
    engine.register_fn(
        "set_max_retries",
        |config: &mut RetryConfig, max_retries: i64| {
            config.max_retries = max_retries as i32;
        },
    );

    engine.register_fn(
        "set_backoff",
        |config: &mut RetryConfig, initial_ms: i64, max_ms: i64| {
            config.initial_backoff_ms = initial_ms as i32;
            config.max_backoff_ms = max_ms as i32;
        },
    );

    engine.register_fn(
        "set_circuit_breaker",
        |config: &mut RetryConfig, threshold: i64, timeout_secs: i64| {
            config.circuit_breaker_threshold = threshold as i32;
            config.circuit_breaker_timeout_secs = timeout_secs as i32;
        },
    );

    // Circuit breaker stats (via registry clone)
    let registry_clone = registry.clone();
    engine.register_fn("circuit_breaker_stats", move || -> Map {
        registry_clone.get_stats()
    });

    let registry_clone = registry;
    engine.register_fn("reset_circuit_breakers", move || {
        registry_clone.reset_all();
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_circuit_breaker_transitions() {
        let breaker = CircuitBreaker::new(3, 1);

        // Closed state - allows requests
        assert!(breaker.allow_request());

        // Record failures
        breaker.record_failure();
        assert!(breaker.allow_request());

        breaker.record_failure();
        assert!(breaker.allow_request());

        breaker.record_failure();
        // Should open after threshold
        assert!(!breaker.allow_request());
        assert_eq!(breaker.get_state(), "Open");

        // Wait for timeout
        std::thread::sleep(Duration::from_secs(2));

        // Should transition to half-open
        assert!(breaker.allow_request());
        assert_eq!(breaker.get_state(), "HalfOpen");

        // Success in half-open closes the circuit
        breaker.record_success();
        assert_eq!(breaker.get_state(), "Closed");
    }

    #[test]
    fn test_retry_config() {
        let config = RetryConfig::default();
        assert_eq!(config.max_retries, 3);
        assert_eq!(config.initial_backoff_ms, 1000);

        let custom = RetryConfig {
            max_retries: 5,
            initial_backoff_ms: 500,
            ..Default::default()
        };
        assert_eq!(custom.max_retries, 5);
        assert_eq!(custom.initial_backoff_ms, 500);
    }
}
