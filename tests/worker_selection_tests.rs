use std::sync::atomic::AtomicUsize;
use utcp_core::test_utils::*;

#[test]
fn test_round_robin_basic() {
    let workers = vec![
        TestWorker::new("worker1", false),
        TestWorker::new("worker2", false),
        TestWorker::new("worker3", false),
    ];
    let cursor = AtomicUsize::new(0);

    // First selection should pick worker1 (index 0)
    let w1 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w1.id, "worker1");

    // Second selection should pick worker2 (index 1)
    let w2 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w2.id, "worker2");

    // Third selection should pick worker3 (index 2)
    let w3 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w3.id, "worker3");

    // Fourth selection wraps around to worker1 - but it's busy, so gets worker2
    // Wait, worker1 is still busy from first selection
    assert!(workers[0].busy.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn test_round_robin_with_busy_workers() {
    let workers = vec![
        TestWorker::new("worker1", true),  // busy
        TestWorker::new("worker2", false),
        TestWorker::new("worker3", false),
    ];
    let cursor = AtomicUsize::new(0);

    // Should skip worker1 (busy) and select worker2
    let w = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w.id, "worker2");
}

#[test]
fn test_round_robin_all_busy() {
    let workers = vec![
        TestWorker::new("worker1", true),
        TestWorker::new("worker2", true),
        TestWorker::new("worker3", true),
    ];
    let cursor = AtomicUsize::new(0);

    // All workers busy - should return None
    let result = round_robin_select(&workers, &cursor);
    assert!(result.is_none());
}

#[test]
fn test_round_robin_release_and_reacquire() {
    let workers = vec![
        TestWorker::new("worker1", false),
        TestWorker::new("worker2", false),
    ];
    let cursor = AtomicUsize::new(0);

    // Acquire worker1
    let w1 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w1.id, "worker1");

    // Release worker1
    release_worker(&w1);

    // Next selection should pick worker2 (cursor advanced)
    let w2 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w2.id, "worker2");

    // Now worker1 is free again, next should wrap to worker1
    let w3 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w3.id, "worker1");
}

#[test]
fn test_round_robin_no_workers() {
    let workers: Vec<TestWorker> = vec![];
    let cursor = AtomicUsize::new(0);

    let result = round_robin_select(&workers, &cursor);
    assert!(result.is_none());
}

#[test]
fn test_round_robin_single_worker() {
    let workers = vec![TestWorker::new("only", false)];
    let cursor = AtomicUsize::new(0);

    // First acquire
    let w1 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w1.id, "only");

    // Worker is busy, second acquire fails
    let w2 = round_robin_select(&workers, &cursor);
    assert!(w2.is_none());

    // Release and acquire again
    release_worker(&w1);
    let w3 = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(w3.id, "only");
}

#[test]
fn test_round_robin_cursor_advances() {
    let workers = vec![
        TestWorker::new("w1", false),
        TestWorker::new("w2", false),
        TestWorker::new("w3", false),
    ];
    let cursor = AtomicUsize::new(0);

    // Acquire all three
    let a = round_robin_select(&workers, &cursor).unwrap();
    let b = round_robin_select(&workers, &cursor).unwrap();
    let c = round_robin_select(&workers, &cursor).unwrap();

    // All different
    assert_ne!(a.id, b.id);
    assert_ne!(b.id, c.id);
    assert_ne!(a.id, c.id);

    // Now all busy
    assert!(round_robin_select(&workers, &cursor).is_none());

    // Release one and acquire again
    release_worker(&a);
    let d = round_robin_select(&workers, &cursor).unwrap();
    assert_eq!(d.id, a.id);
}

#[test]
fn test_round_robin_fairness() {
    let workers = vec![
        TestWorker::new("w1", false),
        TestWorker::new("w2", false),
        TestWorker::new("w3", false),
    ];
    let cursor = AtomicUsize::new(0);

    // Do multiple rounds with release
    for _ in 0..3 {
        let w = round_robin_select(&workers, &cursor).unwrap();
        release_worker(&w);
    }

    // Each worker should have been selected once
    // Cursor should be at 3 (wrapped to 0)
    assert_eq!(cursor.load(std::sync::atomic::Ordering::SeqCst), 3);
}
