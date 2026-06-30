use crate::error::{FlowError, FlowResult};
use crate::rhai_context::RhaiUtcpClient;
use futures::future::join_all;
use rhai::{Dynamic, Engine, EvalAltResult, Map};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

/// Task definition for execution
#[derive(Clone, Debug)]
pub struct Task {
    pub id: String,
    pub tool_name: String,
    pub params: Map,
    pub dependencies: Vec<String>,
    pub retry_on_failure: bool,
    pub timeout_ms: Option<i64>,
}

/// Task execution result
#[derive(Clone, Debug)]
pub struct TaskResult {
    pub task_id: String,
    pub success: bool,
    pub output: Option<Map>,
    pub error: Option<String>,
    pub duration_ms: i64,
    pub retry_count: i32,
}

/// Task execution status
#[derive(Clone, Debug, PartialEq)]
enum TaskStatus {
    Pending,
    Ready, // Dependencies satisfied, ready to execute
    Running,
    Completed,
    Failed,
}

/// Task graph for dependency resolution and parallel execution
pub struct TaskGraph {
    tasks: HashMap<String, Task>,
    task_status: Arc<Mutex<HashMap<String, TaskStatus>>>,
    task_results: Arc<Mutex<HashMap<String, TaskResult>>>,
}

impl TaskGraph {
    /// Create a new task graph from task definitions
    pub fn new(tasks: Vec<Task>) -> FlowResult<Self> {
        let mut task_map = HashMap::new();
        let mut status_map = HashMap::new();

        for task in tasks {
            if task_map.contains_key(&task.id) {
                return Err(FlowError::ValidationFailed(format!(
                    "Duplicate task ID: {}",
                    task.id
                )));
            }

            status_map.insert(task.id.clone(), TaskStatus::Pending);
            task_map.insert(task.id.clone(), task);
        }

        Ok(Self {
            tasks: task_map,
            task_status: Arc::new(Mutex::new(status_map)),
            task_results: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Validate task graph (check for cycles, missing dependencies)
    pub async fn validate(&self) -> FlowResult<()> {
        // Check for missing dependencies
        for task in self.tasks.values() {
            for dep_id in &task.dependencies {
                if !self.tasks.contains_key(dep_id) {
                    return Err(FlowError::ValidationFailed(format!(
                        "Task '{}' depends on non-existent task '{}'",
                        task.id, dep_id
                    )));
                }
            }
        }

        // Check for cycles using DFS
        let mut visited = HashSet::new();
        let mut rec_stack = HashSet::new();

        for task_id in self.tasks.keys() {
            if !visited.contains(task_id) {
                self.detect_cycle(task_id, &mut visited, &mut rec_stack)?;
            }
        }

        Ok(())
    }

    /// Detect cycles in dependency graph using DFS
    fn detect_cycle(
        &self,
        task_id: &str,
        visited: &mut HashSet<String>,
        rec_stack: &mut HashSet<String>,
    ) -> FlowResult<()> {
        visited.insert(task_id.to_string());
        rec_stack.insert(task_id.to_string());

        if let Some(task) = self.tasks.get(task_id) {
            for dep_id in &task.dependencies {
                if !visited.contains(dep_id) {
                    self.detect_cycle(dep_id, visited, rec_stack)?;
                } else if rec_stack.contains(dep_id) {
                    return Err(FlowError::ValidationFailed(format!(
                        "Circular dependency detected: {} -> {}",
                        task_id, dep_id
                    )));
                }
            }
        }

        rec_stack.remove(task_id);
        Ok(())
    }

    /// Resolve execution plan using topological sort
    /// Returns tasks grouped by execution wave (parallelizable groups)
    pub async fn resolve_execution_plan(&self) -> FlowResult<Vec<Vec<String>>> {
        self.validate().await?;

        let mut waves: Vec<Vec<String>> = Vec::new();
        let mut in_degree: HashMap<String, usize> = HashMap::new();
        let mut completed = HashSet::new();

        // Calculate in-degree for each task
        for task_id in self.tasks.keys() {
            in_degree.insert(task_id.clone(), 0);
        }

        for task in self.tasks.values() {
            for dep_id in &task.dependencies {
                *in_degree.get_mut(dep_id).unwrap() += 1;
            }
        }

        // Topological sort with wave detection
        while completed.len() < self.tasks.len() {
            let mut current_wave = Vec::new();

            // Find all tasks with in-degree 0 (no pending dependencies)
            for (task_id, &degree) in &in_degree {
                if degree == 0 && !completed.contains(task_id) {
                    current_wave.push(task_id.clone());
                }
            }

            if current_wave.is_empty() {
                return Err(FlowError::ValidationFailed(
                    "Unable to resolve execution plan - possible cycle".to_string(),
                ));
            }

            // Mark current wave tasks as completed
            for task_id in &current_wave {
                completed.insert(task_id.clone());

                // Reduce in-degree for dependent tasks
                if let Some(task) = self.tasks.get(task_id) {
                    for dep_id in &task.dependencies {
                        if let Some(degree) = in_degree.get_mut(dep_id) {
                            *degree = degree.saturating_sub(1);
                        }
                    }
                }
            }

            waves.push(current_wave);
        }

        Ok(waves)
    }

    /// Check if task dependencies are satisfied
    async fn are_dependencies_satisfied(&self, task_id: &str) -> bool {
        let task = match self.tasks.get(task_id) {
            Some(t) => t,
            None => return false,
        };

        let status = self.task_status.lock().await;

        for dep_id in &task.dependencies {
            let dep_status = status.get(dep_id).unwrap_or(&TaskStatus::Pending);
            if *dep_status != TaskStatus::Completed {
                return false;
            }
        }

        true
    }

    /// Execute task graph with parallel execution where possible
    pub async fn execute(
        &self,
        utcp_client: RhaiUtcpClient,
        progress_callback: Option<Box<dyn Fn(String, String) + Send>>,
    ) -> FlowResult<HashMap<String, TaskResult>> {
        let waves = self.resolve_execution_plan().await?;

        info!("Executing task graph with {} waves", waves.len());

        for (wave_idx, wave) in waves.iter().enumerate() {
            info!(
                "Executing wave {} with {} tasks: {:?}",
                wave_idx + 1,
                wave.len(),
                wave
            );

            if let Some(ref callback) = progress_callback {
                callback(
                    "wave_start".to_string(),
                    format!(
                        "Wave {}/{}: {} tasks",
                        wave_idx + 1,
                        waves.len(),
                        wave.len()
                    ),
                );
            }

            // Execute all tasks in this wave concurrently
            let futures: Vec<_> = wave
                .iter()
                .map(|task_id| {
                    let client = utcp_client.clone();
                    let task = self.tasks.get(task_id).unwrap().clone();
                    let task_status = self.task_status.clone();
                    let task_results = self.task_results.clone();
                    let callback_opt = progress_callback.as_ref().map(|_| true);

                    async move {
                        // Mark as running
                        {
                            let mut status = task_status.lock().await;
                            status.insert(task.id.clone(), TaskStatus::Running);
                        }

                        debug!("Executing task: {}", task.id);

                        // Execute task
                        let start_time = std::time::Instant::now();
                        let result = Self::execute_single_task(client, &task).await;
                        let duration = start_time.elapsed().as_millis() as i64;

                        let task_result = match result {
                            Ok(output) => {
                                info!("Task '{}' completed successfully", task.id);
                                TaskResult {
                                    task_id: task.id.clone(),
                                    success: true,
                                    output: Some(output),
                                    error: None,
                                    duration_ms: duration,
                                    retry_count: 0,
                                }
                            }
                            Err(e) => {
                                warn!("Task '{}' failed: {}", task.id, e);
                                TaskResult {
                                    task_id: task.id.clone(),
                                    success: false,
                                    output: None,
                                    error: Some(e.to_string()),
                                    duration_ms: duration,
                                    retry_count: 0,
                                }
                            }
                        };

                        // Update status
                        {
                            let mut status = task_status.lock().await;
                            let new_status = if task_result.success {
                                TaskStatus::Completed
                            } else {
                                TaskStatus::Failed
                            };
                            status.insert(task.id.clone(), new_status);
                        }

                        // Store result
                        {
                            let mut results = task_results.lock().await;
                            results.insert(task.id.clone(), task_result.clone());
                        }

                        task_result
                    }
                })
                .collect();

            // Wait for all tasks in wave to complete
            let wave_results = join_all(futures).await;

            // Check if any task in wave failed
            let failed_tasks: Vec<_> = wave_results
                .iter()
                .filter(|r| !r.success)
                .map(|r| r.task_id.clone())
                .collect();

            if !failed_tasks.is_empty() {
                warn!(
                    "Wave {} had {} failed tasks: {:?}",
                    wave_idx + 1,
                    failed_tasks.len(),
                    failed_tasks
                );

                // Check if any failed task has dependent tasks in future waves
                for failed_id in &failed_tasks {
                    for future_wave in &waves[wave_idx + 1..] {
                        for task_id in future_wave {
                            if let Some(task) = self.tasks.get(task_id) {
                                if task.dependencies.contains(failed_id) {
                                    return Err(FlowError::ExecutionFailed(format!(
                                        "Task '{}' failed, blocking dependent task '{}'",
                                        failed_id, task_id
                                    )));
                                }
                            }
                        }
                    }
                }
            }

            if let Some(ref callback) = progress_callback {
                callback(
                    "wave_complete".to_string(),
                    format!(
                        "Wave {}/{} complete: {} succeeded, {} failed",
                        wave_idx + 1,
                        waves.len(),
                        wave.len() - failed_tasks.len(),
                        failed_tasks.len()
                    ),
                );
            }
        }

        // Return all results
        let results = self.task_results.lock().await;
        Ok(results.clone())
    }

    /// Execute a single task
    async fn execute_single_task(utcp_client: RhaiUtcpClient, task: &Task) -> FlowResult<Map> {
        debug!("Invoking tool '{}' for task '{}'", task.tool_name, task.id);

        // Invoke tool (synchronously in blocking context)
        let tool_name = task.tool_name.clone();
        let params = task.params.clone();

        let result = tokio::task::block_in_place(|| {
            let stream = utcp_client.invoke_sync(&tool_name, params)?;

            // Wait for output (simplified - could support streaming here)
            stream.await_output_sync()
        })?;

        Ok(result)
    }

    /// Get execution statistics
    pub async fn get_stats(&self) -> Map {
        let mut stats = Map::new();

        let status = self.task_status.lock().await;
        let results = self.task_results.lock().await;

        let total = status.len();
        let completed = status
            .values()
            .filter(|s| **s == TaskStatus::Completed)
            .count();
        let failed = status
            .values()
            .filter(|s| **s == TaskStatus::Failed)
            .count();
        let running = status
            .values()
            .filter(|s| **s == TaskStatus::Running)
            .count();

        stats.insert("total_tasks".into(), Dynamic::from(total as i64));
        stats.insert("completed".into(), Dynamic::from(completed as i64));
        stats.insert("failed".into(), Dynamic::from(failed as i64));
        stats.insert("running".into(), Dynamic::from(running as i64));

        // Calculate total duration
        let total_duration: i64 = results.values().map(|r| r.duration_ms).sum();
        stats.insert("total_duration_ms".into(), Dynamic::from(total_duration));

        stats
    }
}

/// Register task execution functions with Rhai engine
pub fn register_task_executor(engine: &mut Engine) {
    // Register Task type
    engine.register_type_with_name::<Task>("Task");

    // Create task
    engine.register_fn("create_task", |id: &str, tool_name: &str, params: Map| {
        Task {
            id: id.to_string(),
            tool_name: tool_name.to_string(),
            params,
            dependencies: Vec::new(),
            retry_on_failure: false,
            timeout_ms: None,
        }
    });

    // Add dependencies
    engine.register_fn("add_dependency", |task: &mut Task, dep_id: &str| {
        task.dependencies.push(dep_id.to_string());
    });

    engine.register_fn("set_dependencies", |task: &mut Task, deps: rhai::Array| {
        task.dependencies = deps.iter().map(|d| d.to_string()).collect();
    });

    // Task properties
    engine.register_fn("set_retry", |task: &mut Task, retry: bool| {
        task.retry_on_failure = retry;
    });

    engine.register_fn("set_timeout", |task: &mut Task, timeout_ms: i64| {
        task.timeout_ms = Some(timeout_ms);
    });

    // Note: Actual task graph execution is exposed via RhaiFlowContext
    // to avoid complex async handling in Rhai
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_task(id: &str, deps: Vec<&str>) -> Task {
        Task {
            id: id.to_string(),
            tool_name: "test_tool.v1".to_string(),
            params: Map::new(),
            dependencies: deps.iter().map(|s| s.to_string()).collect(),
            retry_on_failure: false,
            timeout_ms: None,
        }
    }

    #[tokio::test]
    async fn test_linear_execution_plan() {
        // A -> B -> C (linear chain)
        let tasks = vec![
            create_test_task("A", vec![]),
            create_test_task("B", vec!["A"]),
            create_test_task("C", vec!["B"]),
        ];

        let graph = TaskGraph::new(tasks).unwrap();
        let waves = graph.resolve_execution_plan().await.unwrap();

        assert_eq!(waves.len(), 3);
        assert_eq!(waves[0], vec!["A"]);
        assert_eq!(waves[1], vec!["B"]);
        assert_eq!(waves[2], vec!["C"]);
    }

    #[tokio::test]
    async fn test_parallel_execution_plan() {
        // A -> C
        // B -> C (A and B can run in parallel)
        let tasks = vec![
            create_test_task("A", vec![]),
            create_test_task("B", vec![]),
            create_test_task("C", vec!["A", "B"]),
        ];

        let graph = TaskGraph::new(tasks).unwrap();
        let waves = graph.resolve_execution_plan().await.unwrap();

        assert_eq!(waves.len(), 2);
        assert_eq!(waves[0].len(), 2); // A and B in parallel
        assert!(waves[0].contains(&"A".to_string()));
        assert!(waves[0].contains(&"B".to_string()));
        assert_eq!(waves[1], vec!["C"]);
    }

    #[tokio::test]
    async fn test_diamond_dependency() {
        //     A
        //    / \
        //   B   C
        //    \ /
        //     D
        let tasks = vec![
            create_test_task("A", vec![]),
            create_test_task("B", vec!["A"]),
            create_test_task("C", vec!["A"]),
            create_test_task("D", vec!["B", "C"]),
        ];

        let graph = TaskGraph::new(tasks).unwrap();
        let waves = graph.resolve_execution_plan().await.unwrap();

        assert_eq!(waves.len(), 3);
        assert_eq!(waves[0], vec!["A"]);
        assert_eq!(waves[1].len(), 2); // B and C in parallel
        assert!(waves[1].contains(&"B".to_string()));
        assert!(waves[1].contains(&"C".to_string()));
        assert_eq!(waves[2], vec!["D"]);
    }

    #[tokio::test]
    async fn test_cycle_detection() {
        // A -> B -> C -> A (cycle)
        let tasks = vec![
            create_test_task("A", vec!["C"]),
            create_test_task("B", vec!["A"]),
            create_test_task("C", vec!["B"]),
        ];

        let graph = TaskGraph::new(tasks).unwrap();
        let result = graph.validate().await;

        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Circular dependency"));
    }

    #[tokio::test]
    async fn test_missing_dependency() {
        let tasks = vec![
            create_test_task("A", vec![]),
            create_test_task("B", vec!["missing"]), // Non-existent dependency
        ];

        let graph = TaskGraph::new(tasks).unwrap();
        let result = graph.validate().await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("non-existent"));
    }

    #[tokio::test]
    async fn test_complex_dag() {
        //       A
        //      /|\
        //     B C D
        //     |X| |
        //     E F G
        //      \|/
        //       H
        let tasks = vec![
            create_test_task("A", vec![]),
            create_test_task("B", vec!["A"]),
            create_test_task("C", vec!["A"]),
            create_test_task("D", vec!["A"]),
            create_test_task("E", vec!["B", "C"]),
            create_test_task("F", vec!["B", "C"]),
            create_test_task("G", vec!["D"]),
            create_test_task("H", vec!["E", "F", "G"]),
        ];

        let graph = TaskGraph::new(tasks).unwrap();
        let waves = graph.resolve_execution_plan().await.unwrap();

        assert_eq!(waves.len(), 4);
        assert_eq!(waves[0], vec!["A"]);
        assert_eq!(waves[1].len(), 3); // B, C, D in parallel
        assert_eq!(waves[2].len(), 3); // E, F, G in parallel (E and F wait for B&C, G waits for D)
        assert_eq!(waves[3], vec!["H"]);
    }
}
