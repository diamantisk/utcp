use serde_json::json;
use std::fs;
use std::path::PathBuf;
use tracing_subscriber;
use utcp_ephemeral_sdk::{ClientConfigBuilder, EphemeralClient, Param, ParamType, ToolInterface};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter("info,utcp_ephemeral_sdk=debug")
        .init();

    // Build client configuration
    let config = ClientConfigBuilder::new()
        .endpoint("127.0.0.1:50053")
        .session_id("demo_session")
        .jwt_token("demo_token") // In production, use real JWT
        .tool_prefix("desktop")
        .build()?;

    // Create client
    let mut client = EphemeralClient::from_config(config).await?;

    // Connect to gateway
    client.connect().await?;

    // Register file search tool
    client
        .register_tool(
            "file.search.v1",
            ToolInterface {
                description: "Search for files in a directory by name pattern".into(),
                input_params: vec![
                    Param::new("path", ParamType::String)
                        .description("Directory path to search in")
                        .required(),
                    Param::new("pattern", ParamType::String)
                        .description("File name pattern (supports wildcards)")
                        .required(),
                    Param::new("max_results", ParamType::Integer)
                        .description("Maximum number of results to return")
                        .default_value(json!(10)),
                ],
                output_params: vec![
                    Param::new("files", ParamType::Array)
                        .description("Array of matching file paths"),
                    Param::new("count", ParamType::Integer)
                        .description("Total number of matches found"),
                ],
                tags: vec!["filesystem".into(), "search".into()],
                ..Default::default()
            },
            |params, _ctx| async move {
                // Extract parameters
                let path = params.get_str("path").ok_or_else(|| {
                    utcp_ephemeral_sdk::Error::Invocation("Missing 'path' parameter".to_string())
                })?;

                let pattern = params.get_str("pattern").ok_or_else(|| {
                    utcp_ephemeral_sdk::Error::Invocation("Missing 'pattern' parameter".to_string())
                })?;

                let max_results = params.get_i64("max_results").unwrap_or(10) as usize;

                // Search files
                let mut matches = Vec::new();
                let base_path = PathBuf::from(path);

                if let Ok(entries) = fs::read_dir(&base_path) {
                    for entry in entries.flatten() {
                        if let Ok(file_name) = entry.file_name().into_string() {
                            // Simple pattern matching (supports * wildcard)
                            if matches_pattern(&file_name, pattern) {
                                matches.push(entry.path().to_string_lossy().to_string());

                                if matches.len() >= max_results {
                                    break;
                                }
                            }
                        }
                    }
                }

                let count = matches.len();

                Ok(json!({
                    "files": matches,
                    "count": count
                }))
            },
        )
        .await?;

    println!("✓ File search tool registered successfully!");
    println!("  Tool name: ephemeral.desktop.file.search.v1");
    println!("  Waiting for invocations...");

    // Run client event loop
    client.run().await?;

    Ok(())
}

/// Simple pattern matching with * wildcard support
fn matches_pattern(name: &str, pattern: &str) -> bool {
    if pattern == "*" {
        return true;
    }

    if pattern.contains('*') {
        let parts: Vec<&str> = pattern.split('*').collect();
        let mut name_slice = name;

        for (i, part) in parts.iter().enumerate() {
            if part.is_empty() {
                continue;
            }

            if i == 0 {
                // First part must be at the start
                if !name_slice.starts_with(part) {
                    return false;
                }
                name_slice = &name_slice[part.len()..];
            } else if i == parts.len() - 1 {
                // Last part must be at the end
                return name_slice.ends_with(part);
            } else {
                // Middle parts must exist
                if let Some(pos) = name_slice.find(part) {
                    name_slice = &name_slice[pos + part.len()..];
                } else {
                    return false;
                }
            }
        }

        true
    } else {
        name == pattern
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pattern_matching() {
        assert!(matches_pattern("file.txt", "*.txt"));
        assert!(matches_pattern("test.rs", "test.*"));
        assert!(matches_pattern("hello_world.txt", "hello*"));
        assert!(matches_pattern("anything", "*"));
        assert!(!matches_pattern("file.rs", "*.txt"));
    }
}
