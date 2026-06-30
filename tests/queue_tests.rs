use std::collections::VecDeque;
use utcp_core::test_utils::*;

#[test]
fn test_priority_queue_insertion_fifo_same_priority() {
    let mut queue = VecDeque::new();

    // Insert items with same priority (should be FIFO)
    priority_insert(&mut queue, TestQueued::new("req1", 5));
    priority_insert(&mut queue, TestQueued::new("req2", 5));
    priority_insert(&mut queue, TestQueued::new("req3", 5));

    assert_eq!(queue.len(), 3);
    assert_eq!(queue[0].invocation_id, "req1");
    assert_eq!(queue[1].invocation_id, "req2");
    assert_eq!(queue[2].invocation_id, "req3");
}

#[test]
fn test_priority_queue_insertion_higher_priority_first() {
    let mut queue = VecDeque::new();

    // Lower number = higher priority
    priority_insert(&mut queue, TestQueued::new("low", 10));
    priority_insert(&mut queue, TestQueued::new("high", 1));
    priority_insert(&mut queue, TestQueued::new("medium", 5));

    assert_eq!(queue.len(), 3);
    assert_eq!(queue[0].invocation_id, "high");   // priority 1
    assert_eq!(queue[1].invocation_id, "medium"); // priority 5
    assert_eq!(queue[2].invocation_id, "low");    // priority 10
}

#[test]
fn test_priority_queue_insertion_complex() {
    let mut queue = VecDeque::new();

    priority_insert(&mut queue, TestQueued::new("p5_1", 5));
    priority_insert(&mut queue, TestQueued::new("p1", 1));
    priority_insert(&mut queue, TestQueued::new("p10", 10));
    priority_insert(&mut queue, TestQueued::new("p5_2", 5));
    priority_insert(&mut queue, TestQueued::new("p0", 0));

    assert_eq!(queue.len(), 5);
    assert_eq!(queue[0].invocation_id, "p0");    // priority 0
    assert_eq!(queue[1].invocation_id, "p1");    // priority 1
    assert_eq!(queue[2].invocation_id, "p5_1");  // priority 5 (FIFO)
    assert_eq!(queue[3].invocation_id, "p5_2");  // priority 5 (FIFO)
    assert_eq!(queue[4].invocation_id, "p10");   // priority 10
}

#[test]
fn test_drop_strategy_reject() {
    let mut queue = VecDeque::new();
    queue.push_back(TestQueued::new("req1", 1));
    queue.push_back(TestQueued::new("req2", 2));

    let can_insert = apply_drop_strategy(&mut queue, DropStrategy::Reject, 2);

    assert!(!can_insert);
    assert_eq!(queue.len(), 2); // No item dropped
}

#[test]
fn test_drop_strategy_drop_oldest() {
    let mut queue = VecDeque::new();
    queue.push_back(TestQueued::new("oldest", 1));
    queue.push_back(TestQueued::new("newer", 2));

    let can_insert = apply_drop_strategy(&mut queue, DropStrategy::DropOldest, 2);

    assert!(can_insert);
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].invocation_id, "newer"); // Oldest was dropped
}

#[test]
fn test_drop_strategy_drop_low_priority() {
    let mut queue = VecDeque::new();
    queue.push_back(TestQueued::new("high", 1));
    queue.push_back(TestQueued::new("low", 10));
    queue.push_back(TestQueued::new("medium", 5));

    let can_insert = apply_drop_strategy(&mut queue, DropStrategy::DropLowPriority, 3);

    assert!(can_insert);
    assert_eq!(queue.len(), 2);

    // Check that lowest priority (10) was dropped
    let ids: Vec<_> = queue.iter().map(|q| q.invocation_id.as_str()).collect();
    assert!(ids.contains(&"high"));
    assert!(ids.contains(&"medium"));
    assert!(!ids.contains(&"low"));
}

#[test]
fn test_queue_has_space() {
    let mut queue = VecDeque::new();
    queue.push_back(TestQueued::new("req1", 1));

    // Queue has space
    let can_insert = apply_drop_strategy(&mut queue, DropStrategy::Reject, 5);
    assert!(can_insert);
    assert_eq!(queue.len(), 1); // Nothing dropped
}
