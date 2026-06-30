use std::net::SocketAddr;
use std::time::Duration;

use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;

use utcp_core::mesh;
use utcp_core::utcp::v1::tool_runtime_v1_client::ToolRuntimeV1Client;
use utcp_core::utcp::v1::utcp_service_v1_client::UtcpServiceV1Client;
use utcp_core::utcp::v1::*;
use utcp_core::utcp::{self};
use utcp_core::{CtxStore, Gateway, MeshHub, Registry};

#[tokio::test]
async fn grpc_invoke_roundtrip() {
    // 1) Start gateway server on localhost:50052
    let addr: SocketAddr = "127.0.0.1:50052".parse().unwrap();
    let reg = Registry::new(&utcp_core::GatewayConfig::default());
    let mesh_hub = MeshHub::new(reg.clone());
    reg.set_mesh(mesh_hub.clone());
    let gateway = Gateway::with(reg.clone(), mesh_hub.clone());
    let ctx = CtxStore::default();

    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(utcp::v1::utcp_service_v1_server::UtcpServiceV1Server::new(
                gateway.clone(),
            ))
            .add_service(utcp::v1::context_store_v1_server::ContextStoreV1Server::new(ctx.clone()))
            .add_service(mesh::v1::mesh_gossip_v1_server::MeshGossipV1Server::new(
                mesh_hub.clone(),
            ))
            .add_service(utcp::v1::tool_runtime_v1_server::ToolRuntimeV1Server::new(
                gateway.clone(),
            ))
            .serve(addr)
            .await;
    });

    tokio::time::sleep(Duration::from_millis(200)).await;

    // 2) Spawn a simple worker for test_tool.v1
    tokio::spawn(async move {
        let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50052")
            .connect_timeout(Duration::from_secs(2))
            .connect()
            .await
            .unwrap();
        let mut client = ToolRuntimeV1Client::new(channel);

        let (tx, rx) = tokio::sync::mpsc::channel::<WorkerClientMsg>(16);
        let outbound = ReceiverStream::new(rx);

        // Hello
        let hello = WorkerClientMsg {
            msg: Some(worker_client_msg::Msg::Hello(WorkerHello {
                tool: Some(ToolInfo {
                    name: "test_tool.v1".into(),
                    version: "1.0".into(),
                    capabilities: Some(ToolCapabilities {
                        supports_streaming: false,
                        supports_cancellation: false,
                        supports_batch: false,
                        stateful: false,
                        requires_auth: false,
                        max_batch_size: 0,
                        max_concurrency: 1,
                        queue_capacity: 16,
                        drop_strategy: tool_capabilities::DropStrategy::DropReject as i32,
                        priority_support: false,
                    }),
                    interface: Some(ToolInterface {
                        input_params: vec![],
                        output_params: vec![],
                        examples: vec![],
                        error_guides: vec![],
                        description: String::new(),
                    }),
                    metadata: Default::default(),
                    tags: vec![],
                    safety_tags: vec![],
                    cost_model: None,
                    provider: String::new(),
                    access: Some(AccessPolicy {
                        visibility: access_policy::Visibility::Public as i32,
                        allow_tenants: vec![],
                        required_keys: vec![],
                    }),
                    metadata_v2: None,
                }),
                instance_id: "worker-1".into(),
                max_concurrency: 1,
                lease_seconds: 30,
                endpoint_hint: String::new(),
            })),
        };
        tx.send(hello).await.ok();

        let mut inbound = client.work(outbound).await.unwrap().into_inner();
        while let Some(msg) = inbound.message().await.unwrap() {
            if let Some(worker_server_msg::Msg::Assign(assign)) = msg.msg {
                let inv_id = assign.invocation_id.clone();
                let _ = tx
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Started(Started {
                            invocation_id: inv_id.clone(),
                            session_id: String::new(),
                        })),
                    })
                    .await;
                let mut data = std::collections::HashMap::new();
                data.insert(
                    "ok".into(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::BoolValue(true)),
                    },
                );
                let _ = tx
                    .send(WorkerClientMsg {
                        msg: Some(worker_client_msg::Msg::Output(Output { data })),
                    })
                    .await;
                break;
            }
        }
    });

    // 3) Client invokes test_tool.v1 via gRPC and waits for Output
    let channel = tonic::transport::Channel::from_static("http://127.0.0.1:50052")
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap();
    let mut svc = UtcpServiceV1Client::new(channel);

    let (tx, rx) = tokio::sync::mpsc::channel::<InvokeClientMsg>(8);
    let mut stream = svc
        .invoke(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    let start = StartInvocation {
        tool_name: "test_tool.v1".into(),
        session_id: String::new(),
        parameters: Default::default(),
        idempotency_key: String::new(),
        trace_id: String::new(),
        tenant: String::new(),
        timeout_ms: 2_000,
        priority: 0,
        tool_key: String::new(),
    };
    tx.send(InvokeClientMsg {
        msg: Some(invoke_client_msg::Msg::Start(start)),
    })
    .await
    .ok();
    drop(tx);

    let got = timeout(Duration::from_secs(3), async move {
        loop {
            match stream.message().await {
                Ok(Some(InvokeServerMsg {
                    msg: Some(invoke_server_msg::Msg::Output(o)),
                })) => break Ok(o),
                Ok(Some(_)) => continue,
                Ok(None) => break Err("stream closed"),
                Err(_) => break Err("recv error"),
            }
        }
    })
    .await
    .expect("timeout")
    .expect("invoke failed");

    let ok = got
        .data
        .get("ok")
        .and_then(|v| match &v.kind {
            Some(prost_types::value::Kind::BoolValue(b)) => Some(*b),
            _ => None,
        })
        .unwrap_or(false);
    assert!(ok, "expected ok=true from worker output");
}
