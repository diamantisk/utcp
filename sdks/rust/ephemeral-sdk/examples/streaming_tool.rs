use serde_json::json;
use tokio::time::{sleep, Duration};
use tracing_subscriber;
use utcp_ephemeral_sdk::{
    handler::{LogLevel, Metrics},
    ClientConfigBuilder, EphemeralClient, Param, ParamType, ToolInterface,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter("info,utcp_ephemeral_sdk=debug")
        .init();

    // Build client configuration
    let config = ClientConfigBuilder::new()
        .endpoint("127.0.0.1:50053")
        .session_id("streaming_demo")
        .jwt_token("demo_token")
        .tool_prefix("demo")
        .build()?;

    // Create client
    let mut client = EphemeralClient::from_config(config).await?;

    // Connect to gateway
    client.connect().await?;

    // Register streaming data processing tool
    client
        .register_tool(
            "process.large_dataset.v1",
            ToolInterface {
                description: "Process a large dataset with streaming progress updates".into(),
                input_params: vec![
                    Param::new("dataset_size", ParamType::Integer)
                        .description("Number of items to process")
                        .required(),
                    Param::new("delay_ms", ParamType::Integer)
                        .description("Processing delay per item (ms)")
                        .default_value(json!(100)),
                ],
                output_params: vec![
                    Param::new("processed_count", ParamType::Integer),
                    Param::new("total_time_ms", ParamType::Integer),
                ],
                tags: vec!["streaming".into(), "demo".into()],
                ..Default::default()
            },
            |params, ctx| async move {
                // Extract parameters
                let dataset_size = params.get_i64("dataset_size").ok_or_else(|| {
                    utcp_ephemeral_sdk::Error::Invocation(
                        "Missing 'dataset_size' parameter".to_string(),
                    )
                })? as usize;

                let delay_ms = params.get_i64("delay_ms").unwrap_or(100) as u64;

                ctx.send_log(
                    LogLevel::Info,
                    format!("Starting processing of {} items", dataset_size),
                )?;

                let start_time = std::time::Instant::now();

                // Process items with streaming updates
                for i in 0..dataset_size {
                    // Simulate processing
                    sleep(Duration::from_millis(delay_ms)).await;

                    // Send partial result every 10 items
                    if (i + 1) % 10 == 0 {
                        ctx.send_partial(json!({
                            "progress": i + 1,
                            "total": dataset_size,
                            "percent": ((i + 1) as f64 / dataset_size as f64 * 100.0) as u32
                        }))?;

                        ctx.send_log(
                            LogLevel::Info,
                            format!("Processed {}/{} items", i + 1, dataset_size),
                        )?;
                    }

                    // Send progress update
                    ctx.send_progress(
                        (i + 1) as u64,
                        dataset_size as u64,
                        Some(format!("Processing item {}", i + 1)),
                    )?;
                }

                let elapsed = start_time.elapsed();

                // Send final metrics
                ctx.send_metrics(
                    Metrics::new()
                        .duration_ms(elapsed.as_millis() as u64)
                        .custom(
                            "items_per_second",
                            dataset_size as f64 / elapsed.as_secs_f64(),
                        )
                        .custom(
                            "avg_time_per_item_ms",
                            elapsed.as_millis() as f64 / dataset_size as f64,
                        ),
                )?;

                ctx.send_log(LogLevel::Info, "Processing completed successfully!")?;

                Ok(json!({
                    "processed_count": dataset_size,
                    "total_time_ms": elapsed.as_millis() as u64
                }))
            },
        )
        .await?;

    println!("✓ Streaming tool registered successfully!");
    println!("  Tool name: ephemeral.demo.process.large_dataset.v1");
    println!("  Features:");
    println!("    - Partial results every 10 items");
    println!("    - Progress updates for each item");
    println!("    - Log messages during processing");
    println!("    - Performance metrics on completion");
    println!();
    println!("  Waiting for invocations...");
    println!();
    println!("Example invocation:");
    println!("  {{\"dataset_size\": 100, \"delay_ms\": 50}}");

    // Run client event loop
    client.run().await?;

    Ok(())
}
