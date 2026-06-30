//! UTCP Gateway Server
//!
//! Main entry point for the UTCP gateway server that orchestrates all components.

use std::time::Duration;
use tokio::time::sleep;
use tonic::transport::Server;
use tracing::{error, info};

use tonic_reflection::server::Builder as ReflectionBuilder;

// Use protobuf modules from the library crate
use utcp_core::{mesh, utcp, FILE_DESCRIPTOR_SET};

// UTCP modules
use prometheus::Encoder;
use utcp_core::{Gateway, GatewayConfig, MeshHub, Registry};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let addr = std::env::var("UTCP_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".into())
        .parse()?;

    // Shared state
    let reg = Registry::new(&GatewayConfig::default());
    let mesh = MeshHub::new(reg.clone());
    reg.set_mesh(mesh.clone()); // Set mesh reference for remote routing
    let gateway = Gateway::with(reg.clone(), mesh.clone());

    // Mesh: apply ToolUpsert/ToolRemove to local registry & connect to peers
    mesh.start_apply_loop();
    mesh.start_seen_cleanup();
    mesh.start_periodic_tool_refresh(); // Refresh tool leases every 2min
    mesh.start_anti_entropy(); // Periodic anti-entropy reconciliation (if enabled)
    mesh.start_routing_broadcasts(); // Advertise distance-vector updates periodically
    mesh.start_from_env();

    {
        let reg = gateway.reg.clone();
        tokio::spawn(async move {
            let config = GatewayConfig::default();
            loop {
                sleep(Duration::from_secs(config.registry_sweep_interval_secs)).await;
                reg.sweep_stale();
                reg.sweep_stale_workers();
                // Health summary logging
                let (tools, workers, queues) = reg.health_summary();
                let ready = reg.is_ready();
                info!(tools=%tools, workers=%workers, ready=%ready, queue_depths=?queues, "health check");
                // Update metrics
                reg.update_metrics();
            }
        });
    }

    let ctx = utcp_core::CtxStore::default();
    let reflection = ReflectionBuilder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;

    // Start Prometheus metrics HTTP server
    let metrics_addr = std::env::var("UTCP_METRICS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:9090".to_string())
        .parse::<std::net::SocketAddr>()?;

    tokio::spawn(async move {
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response};
        use hyper_util::rt::TokioIo;

        async fn metrics_handler(
            _req: Request<hyper::body::Incoming>,
        ) -> Result<Response<Full<Bytes>>, hyper::Error> {
            let encoder = prometheus::TextEncoder::new();
            let metric_families = prometheus::gather();
            let mut buffer = Vec::new();
            encoder.encode(&metric_families, &mut buffer).unwrap();

            Ok(Response::builder()
                .status(200)
                .header("Content-Type", encoder.format_type())
                .body(Full::new(Bytes::from(buffer)))
                .unwrap())
        }

        let listener = tokio::net::TcpListener::bind(metrics_addr).await.unwrap();
        info!(%metrics_addr, "Prometheus metrics server listening");

        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let io = TokioIo::new(stream);

            tokio::spawn(async move {
                if let Err(err) = http1::Builder::new()
                    .serve_connection(io, service_fn(metrics_handler))
                    .await
                {
                    error!(error=%err, "metrics server error");
                }
            });
        }
    });

    info!(%addr, "Starting UTCP v1 Rust gateway");

    Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(20)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .concurrency_limit_per_connection(1024)
        .http2_adaptive_window(Some(true))
        .add_service(utcp::v1::utcp_service_v1_server::UtcpServiceV1Server::new(
            gateway.clone(),
        ))
        .add_service(utcp::v1::context_store_v1_server::ContextStoreV1Server::new(ctx.clone()))
        .add_service(mesh::v1::mesh_gossip_v1_server::MeshGossipV1Server::new(
            mesh.clone(),
        ))
        .add_service(utcp::v1::tool_runtime_v1_server::ToolRuntimeV1Server::new(
            gateway.clone(),
        ))
        .add_service(reflection)
        .serve(addr)
        .await?;

    Ok(())
}
