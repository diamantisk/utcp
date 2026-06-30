use crate::rhai_context::RhaiFlowContext;
use crate::rhai_parallel;
use dashmap::DashMap;
use rhai::{Engine, AST};
use std::sync::Arc;
use tracing::debug;

/// Shared Rhai engine pool for optimal performance
///
/// Instead of creating a new engine and registering 24+ functions for every flow execution,
/// we maintain a single shared engine with all APIs registered.
///
/// Performance impact:
/// - Without pooling: ~7-15ms overhead per execution (engine creation + API registration)
/// - With pooling: ~0ms overhead (reuse existing engine)
pub struct EnginePool {
    /// Shared engine with all APIs pre-registered
    engine: Arc<Engine>,

    /// AST cache: flow_name -> compiled AST
    ///
    /// Compilation is expensive (~10-50ms per flow depending on size).
    /// After first compilation, we cache the AST and reuse it.
    ///
    /// Performance impact:
    /// - First execution: Full compilation cost
    /// - Subsequent executions: ~0ms (reuse cached AST)
    ast_cache: Arc<DashMap<String, Arc<AST>>>,
}

impl EnginePool {
    /// Create new engine pool with pre-registered APIs
    pub fn new() -> Self {
        debug!("Initializing shared Rhai engine pool");

        let mut engine = Engine::new();

        // Register all flow APIs once
        RhaiFlowContext::register_api(&mut engine);

        // Register parallel execution helper
        rhai_parallel::register_parallel(&mut engine);

        debug!("Rhai engine pool initialized with all APIs registered (including parallel())");

        Self {
            engine: Arc::new(engine),
            ast_cache: Arc::new(DashMap::new()),
        }
    }

    /// Get shared engine reference
    pub fn get_engine(&self) -> Arc<Engine> {
        Arc::clone(&self.engine)
    }

    /// Get or compile AST for a flow
    ///
    /// First call: Compiles and caches
    /// Subsequent calls: Returns cached AST
    pub fn get_or_compile_ast(
        &self,
        flow_name: &str,
        script: &str,
    ) -> Result<Arc<AST>, Box<rhai::EvalAltResult>> {
        // Check cache first
        if let Some(cached) = self.ast_cache.get(flow_name) {
            debug!("Using cached AST for flow: {}", flow_name);
            return Ok(Arc::clone(cached.value()));
        }

        // Not cached, compile now
        debug!("Compiling AST for flow: {}", flow_name);
        let ast = self.engine.compile(script)?;
        let arc_ast = Arc::new(ast);

        // Cache for future use
        self.ast_cache
            .insert(flow_name.to_string(), Arc::clone(&arc_ast));

        debug!("AST compiled and cached for flow: {}", flow_name);
        Ok(arc_ast)
    }

    /// Invalidate cached AST (e.g., after flow update)
    pub fn invalidate_ast(&self, flow_name: &str) {
        if self.ast_cache.remove(flow_name).is_some() {
            debug!("Invalidated cached AST for flow: {}", flow_name);
        }
    }

    /// Clear all cached ASTs (e.g., on hot reload)
    pub fn clear_ast_cache(&self) {
        let count = self.ast_cache.len();
        self.ast_cache.clear();
        debug!("Cleared {} cached ASTs", count);
    }

    /// Get cache statistics
    pub fn cache_stats(&self) -> CacheStats {
        CacheStats {
            cached_flows: self.ast_cache.len(),
        }
    }
}

impl Default for EnginePool {
    fn default() -> Self {
        Self::new()
    }
}

/// Cache statistics
#[derive(Debug, Clone)]
pub struct CacheStats {
    pub cached_flows: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_engine_pool_creation() {
        let pool = EnginePool::new();
        let engine = pool.get_engine();

        // Engine should be valid
        assert!(engine.compile("let x = 1 + 1;").is_ok());
    }

    #[test]
    fn test_ast_caching() {
        let pool = EnginePool::new();

        let script = "let x = 1 + 1; x";

        // First compilation
        let ast1 = pool.get_or_compile_ast("test_flow", script).unwrap();

        // Second call should return cached AST (same Arc pointer)
        let ast2 = pool.get_or_compile_ast("test_flow", script).unwrap();

        assert_eq!(
            Arc::ptr_eq(&ast1, &ast2),
            true,
            "Should return same cached AST"
        );
    }

    #[test]
    fn test_ast_invalidation() {
        let pool = EnginePool::new();

        let script = "let x = 1 + 1; x";

        // Cache AST
        let _ast1 = pool.get_or_compile_ast("test_flow", script).unwrap();
        assert_eq!(pool.cache_stats().cached_flows, 1);

        // Invalidate
        pool.invalidate_ast("test_flow");
        assert_eq!(pool.cache_stats().cached_flows, 0);

        // Recompile
        let _ast2 = pool.get_or_compile_ast("test_flow", script).unwrap();
        assert_eq!(pool.cache_stats().cached_flows, 1);
    }

    #[test]
    fn test_clear_cache() {
        let pool = EnginePool::new();

        let script = "let x = 1 + 1; x";

        // Cache multiple flows
        let _ast1 = pool.get_or_compile_ast("flow1", script).unwrap();
        let _ast2 = pool.get_or_compile_ast("flow2", script).unwrap();
        let _ast3 = pool.get_or_compile_ast("flow3", script).unwrap();

        assert_eq!(pool.cache_stats().cached_flows, 3);

        // Clear all
        pool.clear_ast_cache();
        assert_eq!(pool.cache_stats().cached_flows, 0);
    }
}
