use crate::backend::StorageBackend;
use anyhow::Result;
use prost_types::{value, Value};
use rhai::{Dynamic, Engine, Map, Scope, AST};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

pub struct BackendRouter {
    engine: Engine,
    ast: Arc<RwLock<AST>>,
    script_path: String,
    default_backend_id: String,
}

impl BackendRouter {
    pub async fn new(script_path: String, default_backend_id: String) -> Result<Self> {
        let mut engine = Engine::new();

        // Register custom functions for Rhai
        engine.register_fn("log_debug", |msg: &str| {
            debug!("Rhai: {}", msg);
        });

        engine.register_fn("get_env", |key: &str| -> String {
            std::env::var(key).unwrap_or_default()
        });

        // Load script
        let script_content = tokio::fs::read_to_string(&script_path).await?;
        let ast = engine.compile(&script_content)?;

        info!("Loaded Rhai routing script from {}", script_path);

        let router = Self {
            engine,
            ast: Arc::new(RwLock::new(ast)),
            script_path: script_path.clone(),
            default_backend_id,
        };

        // Start hot-reload task if enabled (this would require accessing the config)
        // We'll handle this in the StorageTool constructor where we have access to config

        Ok(router)
    }

    pub async fn reload_script(&self) -> Result<()> {
        let script_content = tokio::fs::read_to_string(&self.script_path).await?;
        let new_ast = self.engine.compile(&script_content)?;

        let mut ast_guard = self.ast.write().await;
        *ast_guard = new_ast;

        info!("Reloaded Rhai routing script from {}", self.script_path);
        Ok(())
    }

    pub async fn select_backend(
        &self,
        params: &HashMap<String, Value>,
        backends: &HashMap<String, Box<dyn StorageBackend>>,
    ) -> Result<String> {
        let ast_guard = self.ast.read().await;
        let mut scope = Scope::new();

        // Build context maps for Rhai
        let user_map = Self::build_user_map(params);
        let file_map = Self::build_file_map(params);
        let backends_list = Self::build_backends_list(backends);
        let env_map = Self::build_env_map();

        // Execute Rhai function
        let result: Result<String, Box<rhai::EvalAltResult>> = self.engine.call_fn(
            &mut scope,
            &ast_guard,
            "select_backend",
            (user_map, file_map, backends_list, env_map),
        );

        match result {
            Ok(backend_id) => {
                info!("Rhai selected backend: {}", backend_id);
                Ok(backend_id)
            }
            Err(e) => {
                warn!("Rhai script error: {}, using default backend", e);
                Ok(self.default_backend_id.clone())
            }
        }
    }

    fn build_user_map(params: &HashMap<String, Value>) -> Map {
        let mut map = Map::new();

        if let Some(v) = params.get("user_id") {
            if let Some(value::Kind::StringValue(s)) = &v.kind {
                map.insert("id".into(), Dynamic::from(s.clone()));
            }
        } else {
            map.insert("id".into(), Dynamic::from("anonymous"));
        }

        if let Some(v) = params.get("user_tier") {
            if let Some(value::Kind::StringValue(s)) = &v.kind {
                map.insert("tier".into(), Dynamic::from(s.clone()));
            }
        } else {
            map.insert("tier".into(), Dynamic::from("free"));
        }

        if let Some(v) = params.get("user_region") {
            if let Some(value::Kind::StringValue(s)) = &v.kind {
                map.insert("region".into(), Dynamic::from(s.clone()));
            }
        } else {
            map.insert("region".into(), Dynamic::from("unknown"));
        }

        if let Some(v) = params.get("backend_id") {
            if let Some(value::Kind::StringValue(s)) = &v.kind {
                map.insert("preferred_backend".into(), Dynamic::from(s.clone()));
            } else {
                map.insert("preferred_backend".into(), Dynamic::from(""));
            }
        } else {
            map.insert("preferred_backend".into(), Dynamic::from(""));
        }

        map
    }

    fn build_file_map(params: &HashMap<String, Value>) -> Map {
        let mut map = Map::new();

        if let Some(v) = params.get("filename") {
            if let Some(value::Kind::StringValue(s)) = &v.kind {
                map.insert("filename".into(), Dynamic::from(s.clone()));
            }
        }

        if let Some(v) = params.get("size_bytes") {
            if let Some(value::Kind::NumberValue(n)) = &v.kind {
                map.insert("size_bytes".into(), Dynamic::from(*n as i64));
            }
        } else {
            map.insert("size_bytes".into(), Dynamic::from(0_i64));
        }

        if let Some(v) = params.get("content_type") {
            if let Some(value::Kind::StringValue(s)) = &v.kind {
                map.insert("content_type".into(), Dynamic::from(s.clone()));
            }
        } else {
            map.insert(
                "content_type".into(),
                Dynamic::from("application/octet-stream"),
            );
        }

        map
    }

    fn build_backends_list(backends: &HashMap<String, Box<dyn StorageBackend>>) -> Vec<Map> {
        backends
            .values()
            .map(|backend| {
                let mut map = Map::new();
                map.insert("id".into(), Dynamic::from(backend.backend_id().to_string()));
                map.insert(
                    "backend_type".into(),
                    Dynamic::from(backend.backend_type().to_string()),
                );
                map.insert("cost_per_gb".into(), Dynamic::from(backend.cost_per_gb()));
                map.insert(
                    "max_file_size_bytes".into(),
                    Dynamic::from(backend.max_file_size() as i64),
                );
                map.insert(
                    "performance_tier".into(),
                    Dynamic::from(backend.performance_tier().to_string()),
                );
                map.insert(
                    "supports_presigned_urls".into(),
                    Dynamic::from(backend.supports_presigned_urls()),
                );
                map.insert(
                    "supports_multipart_upload".into(),
                    Dynamic::from(backend.supports_multipart_upload()),
                );
                map
            })
            .collect()
    }

    fn build_env_map() -> Map {
        let mut map = Map::new();
        let mode = std::env::var("ENV").unwrap_or_else(|_| "production".to_string());
        map.insert("mode".into(), Dynamic::from(mode));
        map
    }
}
