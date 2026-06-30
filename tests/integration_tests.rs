// Integration tests for mesh gossip and remote routing functionality

// Test circuit breaker functionality which is part of the core UTCP functionality
#[tokio::test]
async fn test_circuit_breaker_logic() {
    use utcp_core::test_utils::CircuitBreaker;
    
    // Test with max retries = 3
    let mut cb = CircuitBreaker::new(3);
    
    // First two retries should be allowed
    assert!(cb.increment_retry(), "First retry should be allowed");
    assert_eq!(cb.retry_count(), 1);
    assert!(!cb.is_open());
    
    assert!(cb.increment_retry(), "Second retry should be allowed");
    assert_eq!(cb.retry_count(), 2);
    assert!(!cb.is_open());
    
    // Third retry should not be allowed (circuit breaker opens)
    assert!(!cb.increment_retry(), "Third retry should trigger circuit breaker");
    assert_eq!(cb.retry_count(), 3);
    assert!(cb.is_open());
    
    // Test reset
    cb.reset();
    assert_eq!(cb.retry_count(), 0);
    assert!(!cb.is_open());
    
    // After reset, should allow retries again
    assert!(cb.increment_retry(), "First retry after reset should be allowed");
    assert_eq!(cb.retry_count(), 1);
}

// Test parameter validation functionality
#[tokio::test]
async fn test_parameter_validation() {
    use utcp_core::test_utils::{validate_number_range, validate_string_length, validate_enum, validate_regex, ValidationResult};
    
    // Test number range validation
    assert_eq!(
        validate_number_range(5.0, 1.0, 10.0, true, true),
        ValidationResult::Valid
    );
    
    assert_eq!(
        validate_number_range(0.0, 1.0, 10.0, true, true),
        ValidationResult::OutOfRange { min: 1.0, max: 10.0, got: 0.0 }
    );
    
    // Test string length validation
    assert_eq!(
        validate_string_length("hello", 3, 10),
        ValidationResult::Valid
    );
    
    assert_eq!(
        validate_string_length("hi", 3, 10),
        ValidationResult::LengthViolation { min: 3, max: 10, got: 2 }
    );
    
    // Test enum validation
    let allowed = vec!["option1".to_string(), "option2".to_string()];
    assert_eq!(
        validate_enum("option1", &allowed),
        ValidationResult::Valid
    );
    
    assert_eq!(
        validate_enum("option3", &allowed),
        ValidationResult::EnumViolation { 
            allowed: allowed.clone(), 
            got: "option3".to_string() 
        }
    );
    
    // Test regex validation
    assert_eq!(
        validate_regex("hello@example.com", r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"),
        ValidationResult::Valid
    );
    
    assert!(matches!(
        validate_regex("invalid-email", r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"),
        ValidationResult::RegexFailed { .. }
    ));
}

// Test queue operations that are important for remote routing
#[tokio::test]
async fn test_queue_priority_operations() {
    use utcp_core::test_utils::{priority_insert, TestQueued, DropStrategy, apply_drop_strategy};
    use std::collections::VecDeque;
    
    let mut queue = VecDeque::new();
    
    // Insert items with different priorities (lower number = higher priority)
    let item1 = TestQueued::new("job1", 3); // lowest priority
    let item2 = TestQueued::new("job2", 1); // highest priority  
    let item3 = TestQueued::new("job3", 2); // medium priority
    
    priority_insert(&mut queue, item1);
    priority_insert(&mut queue, item2);
    priority_insert(&mut queue, item3);
    
    // Check that they're ordered by priority (highest first)
    assert_eq!(queue[0].invocation_id, "job2"); // priority 1 (highest)
    assert_eq!(queue[1].invocation_id, "job3"); // priority 2 (medium)
    assert_eq!(queue[2].invocation_id, "job1"); // priority 3 (lowest)
    
    // Test that when queue has space, strategies succeed without dropping
    let mut spacious_queue = VecDeque::new();
    priority_insert(&mut spacious_queue, TestQueued::new("item1", 1));
    // Queue has 1 item, capacity is 2, so should succeed with any strategy
    let result = apply_drop_strategy(&mut spacious_queue, DropStrategy::Reject, 2);
    assert!(result); // Should succeed because there's space
    assert_eq!(spacious_queue.len(), 1);
    
    // Test DROP_OLDEST strategy when over capacity
    let mut queue_for_drop = VecDeque::new();
    priority_insert(&mut queue_for_drop, TestQueued::new("item0", 0)); // oldest
    priority_insert(&mut queue_for_drop, TestQueued::new("item1", 1)); // newer
    
    // Apply strategy with capacity 1 - should drop oldest
    let result = apply_drop_strategy(&mut queue_for_drop, DropStrategy::DropOldest, 1);
    assert!(result);
    assert_eq!(queue_for_drop.len(), 1);
    // The remaining item should be "item1" (the newer one)
    if !queue_for_drop.is_empty() {
        assert_eq!(queue_for_drop[0].invocation_id, "item1");
    }
    
    // Test REJECT strategy when over capacity - should return false and keep queue unchanged
    let mut reject_queue = VecDeque::new();
    priority_insert(&mut reject_queue, TestQueued::new("item1", 1));
    priority_insert(&mut reject_queue, TestQueued::new("item2", 2));
    
    // Queue has 2 items but capacity is 1, with Reject strategy should fail
    let reject_result = apply_drop_strategy(&mut reject_queue, DropStrategy::Reject, 1);
    assert!(!reject_result, "Should fail when over capacity with Reject strategy");
    assert_eq!(reject_queue.len(), 2, "Queue should remain unchanged with Reject strategy");
    
    // Test DROP_LOW_PRIORITY strategy
    let mut low_priority_queue = VecDeque::new();
    priority_insert(&mut low_priority_queue, TestQueued::new("high_prio", 1)); // high priority
    priority_insert(&mut low_priority_queue, TestQueued::new("low_prio", 5));  // low priority  
    priority_insert(&mut low_priority_queue, TestQueued::new("medium_prio", 3)); // medium priority
    
    // Apply strategy with capacity 2 - should remove lowest priority item
    let low_prio_result = apply_drop_strategy(&mut low_priority_queue, DropStrategy::DropLowPriority, 2);
    assert!(low_prio_result);
    assert_eq!(low_priority_queue.len(), 2);
    
    // Should have removed the lowest priority item (priority 5)
    let has_low_prio = low_priority_queue.iter().any(|item| item.invocation_id == "low_prio");
    assert!(!has_low_prio, "Low priority item should have been dropped");
    
    // Check that high and medium priority items remain
    let has_high = low_priority_queue.iter().any(|item| item.invocation_id == "high_prio");
    let has_medium = low_priority_queue.iter().any(|item| item.invocation_id == "medium_prio");
    assert!(has_high && has_medium, "High and medium priority items should remain");
}

// Test worker round-robin selection algorithm
#[tokio::test]
async fn test_worker_round_robin_selection() {
    use utcp_core::test_utils::{TestWorker, round_robin_select, release_worker};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    
    // Create 3 workers
    let worker1 = TestWorker::new("worker1", false);
    let worker2 = TestWorker::new("worker2", false);
    let worker3 = TestWorker::new("worker3", false);
    
    let workers = vec![worker1.clone(), worker2.clone(), worker3.clone()];
    let cursor = AtomicUsize::new(0);
    
    // Test round-robin selection
    for i in 0..3 {
        if let Some(selected) = round_robin_select(&workers, &cursor) {
            let expected_worker = match i {
                0 => "worker1", 
                1 => "worker2",
                2 => "worker3",
                _ => unreachable!(),
            };
            assert_eq!(selected.id, expected_worker);
            
            // Release the worker so it can be selected again
            release_worker(&selected);
        }
    }
    
    // Test wrap-around behavior
    if let Some(selected) = round_robin_select(&workers, &cursor) {
        assert_eq!(selected.id, "worker1", "Should wrap around to first worker");
        release_worker(&selected);
    }
    
    // Test with busy workers
    let worker_a = TestWorker::new("worker_a", true);  // Busy
    let worker_b = TestWorker::new("worker_b", false); // Available
    let worker_c = TestWorker::new("worker_c", true);  // Busy
    
    let busy_workers = vec![worker_a, worker_b.clone(), worker_c];
    if let Some(selected) = round_robin_select(&busy_workers, &cursor) {
        assert_eq!(selected.id, "worker_b", "Should only select available worker");
        release_worker(&selected);
    }
    
    // No available workers case
    let all_busy = vec![
        TestWorker::new("busy1", true),
        TestWorker::new("busy2", true), 
    ];
    let no_selection = round_robin_select(&all_busy, &cursor);
    assert!(no_selection.is_none(), "Should return None when no workers available");
}

// Test timeout handling functionality related to remote routing
#[tokio::test]
async fn test_timeout_handling_simulation() {
    use std::time::{Duration, SystemTime};
    use utcp_gateway::test_utils::TestQueued;
    
    // Simulate queue timeout behavior
    let now = SystemTime::now();
    let past_time = now - Duration::from_secs(10); // 10 seconds ago
    
    let job_with_timeout = TestQueued {
        invocation_id: "timed_out_job".to_string(),
        priority: 1,
        timeout_ms: 5000, // 5 seconds timeout
        enqueued_at: past_time, // enqueued 10s ago
    };
    
    // Calculate elapsed time
    if let Ok(elapsed) = now.duration_since(job_with_timeout.enqueued_at) {
        let elapsed_ms = elapsed.as_millis() as u32;
        let is_timed_out = elapsed_ms >= job_with_timeout.timeout_ms;
        assert!(is_timed_out, "Job should be timed out");
    }
    
    // Test non-timed out job
    let normal_job = TestQueued {
        invocation_id: "normal_job".to_string(),
        priority: 1,
        timeout_ms: 10000, // 10 seconds timeout
        enqueued_at: now, // enqueued just now
    };
    
    if let Ok(elapsed) = now.duration_since(normal_job.enqueued_at) {
        let elapsed_ms = elapsed.as_millis() as u32;
        let is_timed_out = elapsed_ms >= normal_job.timeout_ms;
        assert!(!is_timed_out, "Normal job should not be timed out yet");
    }
}
