use utcp_core::test_utils::CircuitBreaker;

#[test]
fn test_circuit_breaker_initial_state() {
    let cb = CircuitBreaker::new(3);
    assert_eq!(cb.retry_count(), 0);
    assert!(!cb.is_open());
}

#[test]
fn test_circuit_breaker_normal_retries() {
    let mut cb = CircuitBreaker::new(5);
    
    // Should allow retries up to max_retries - 1
    for i in 1..5 {
        assert!(cb.increment_retry(), "Retry {} should be allowed", i);
        assert_eq!(cb.retry_count(), i);
        assert!(!cb.is_open());
    }
    
    // The 5th retry should NOT increment (should trigger circuit breaker)
    assert!(!cb.increment_retry(), "Retry 5 should trigger circuit breaker");
    assert_eq!(cb.retry_count(), 5);
    assert!(cb.is_open());
}

#[test]
fn test_circuit_breaker_reset() {
    let mut cb = CircuitBreaker::new(3);
    
    // Exceed max retries
    assert!(cb.increment_retry());
    assert!(cb.increment_retry());
    assert!(!cb.increment_retry());
    assert!(cb.is_open());
    
    // Reset and try again
    cb.reset();
    assert_eq!(cb.retry_count(), 0);
    assert!(!cb.is_open());
    
    // Should work again
    assert!(cb.increment_retry());
    assert!(!cb.is_open());
}

#[test]
fn test_circuit_breaker_edge_case() {
    let mut cb = CircuitBreaker::new(1);
    
    // Should immediately open on first try
    assert!(!cb.increment_retry());
    assert_eq!(cb.retry_count(), 1);
    assert!(cb.is_open());
}
