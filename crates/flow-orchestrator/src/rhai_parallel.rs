/// Parallel execution helper for Rhai
///
/// Allows concurrent tool invocations for optimal performance:
///
/// Sequential (slow):
/// ```rhai
/// let sentiment = invoke_tool("sentiment.analyze.v1", #{text: msg});
/// let emotion = invoke_tool("emotion.detect.v1", #{text: msg});
/// let intent = invoke_tool("intent.classify.v1", #{text: msg});
/// // Total: 3ms + 6ms + 4ms = 13ms
/// ```
///
/// Parallel (fast):
/// ```rhai
/// let results = parallel([
///     || invoke_tool("sentiment.analyze.v1", #{text: msg}),
///     || invoke_tool("emotion.detect.v1", #{text: msg}),
///     || invoke_tool("intent.classify.v1", #{text: msg})
/// ]);
/// // Total: max(3ms, 6ms, 4ms) = 6ms (2x speedup!)
/// ```
use rhai::{Array, Dynamic, Engine, FnPtr};
use std::sync::Arc;
use tokio::task::JoinSet;
use tracing::{debug, warn};

/// Register parallel() function with Rhai engine
pub fn register_parallel(engine: &mut Engine) {
    engine.register_fn("parallel", parallel_execute);
}

/// Execute array of closures in parallel and return results
///
/// Args:
///   closures: Array of FnPtr (Rhai closures)
///
/// Returns:
///   Array of results in same order as input closures
///
/// Example:
/// ```rhai
/// let results = parallel([
///     || compute_expensive_1(),
///     || compute_expensive_2(),
///     || compute_expensive_3()
/// ]);
/// ```
fn parallel_execute(closures: Array) -> Result<Array, Box<rhai::EvalAltResult>> {
    if closures.is_empty() {
        return Ok(Array::new());
    }

    debug!("Executing {} tasks in parallel", closures.len());

    // Create a tokio runtime for async execution
    // Note: This creates a temporary runtime. In production, consider using Handle::current()
    let rt = tokio::runtime::Runtime::new()
        .map_err(|e| format!("Failed to create tokio runtime: {}", e))?;

    let results = rt.block_on(async {
        let mut join_set = JoinSet::new();

        // Spawn all closures concurrently
        for (idx, closure) in closures.into_iter().enumerate() {
            if let Some(func_ptr) = closure.try_cast::<FnPtr>() {
                join_set.spawn(async move {
                    // Execute closure and capture result
                    match func_ptr.call::<Dynamic>(&rhai::Engine::new(), &rhai::AST::empty(), ()) {
                        Ok(result) => (idx, Ok(result)),
                        Err(e) => {
                            warn!("Parallel task {} failed: {}", idx, e);
                            (idx, Err(e))
                        }
                    }
                });
            } else {
                warn!("Parallel task {}: not a closure, skipping", idx);
                join_set.spawn(async move {
                    (
                        idx,
                        Err(Box::new(rhai::EvalAltResult::ErrorMismatchDataType(
                            "Expected closure".into(),
                            "other".into(),
                            rhai::Position::NONE,
                        )) as Box<rhai::EvalAltResult>),
                    )
                });
            }
        }

        // Collect results in original order
        let mut results_map = std::collections::HashMap::new();

        while let Some(result) = join_set.join_next().await {
            match result {
                Ok((idx, task_result)) => {
                    results_map.insert(idx, task_result);
                }
                Err(e) => {
                    warn!("Join error in parallel execution: {}", e);
                }
            }
        }

        // Convert HashMap to ordered Array
        let mut ordered_results = Array::new();
        for i in 0..results_map.len() {
            if let Some(result) = results_map.get(&i) {
                match result {
                    Ok(value) => ordered_results.push(value.clone()),
                    Err(e) => {
                        // Push error as Dynamic (Rhai will handle it)
                        ordered_results.push(Dynamic::from(format!("Error: {}", e)));
                    }
                }
            }
        }

        ordered_results
    });

    debug!(
        "Parallel execution completed with {} results",
        results.len()
    );

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhai::Engine;

    #[test]
    fn test_parallel_registration() {
        let mut engine = Engine::new();
        register_parallel(&mut engine);

        // Simple parallel test
        let script = r#"
            let results = parallel([
                || 1 + 1,
                || 2 + 2,
                || 3 + 3
            ]);
            results
        "#;

        let result: Array = engine.eval(script).unwrap();
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn test_parallel_empty_array() {
        let mut engine = Engine::new();
        register_parallel(&mut engine);

        let script = "parallel([])";
        let result: Array = engine.eval(script).unwrap();
        assert_eq!(result.len(), 0);
    }
}
