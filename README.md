# UTCP Gateway

Created by Diamantis Kyriakakis

UTCP Gateway is an experimental Rust workspace for registering, discovering, and invoking distributed tools over gRPC and WebSockets. It explores a protocol-oriented alternative to local function maps: workers register tool metadata, clients discover available tools, and invocations are routed through a gateway that handles streaming output, cancellation, queueing, leases, and basic multi-node routing.

## Project Status

This repository is a work in progress. It is published as a portfolio and interview sample, not as a finished product. Some services, SDKs, Docker setups, and example flows may be incomplete, out of date, or not fully functional yet.

The core gateway, protocol definitions, workers, and SDK experiments are the most relevant parts of the codebase. The broader workspace contains prototypes for orchestration, ephemeral tools, storage workflows, provider integrations, and multi-language clients.

## What Is Included

- Rust gRPC gateway for tool registration, discovery, and invocation.
- Worker runtime pattern for long-lived tool processes.
- Streaming invocation lifecycle with started, partial, output, failure, and cancellation messages.
- Tool metadata model with parameters, validation constraints, tags, capabilities, and access hints.
- Optional gateway-to-gateway discovery/routing primitives.
- Example workers for echo, inspection, scripts, webhooks, storage, search, and model-provider integrations.
- Experimental SDKs for Rust, TypeScript, Python, Go, C#, Flutter, Android, iOS, and Java.
- Example workflow/orchestration components used to test higher-level tool execution patterns.

## Repository Layout

```text
crates/       Rust gateway, workers, services, and orchestration experiments
proto/        Protocol buffer definitions
sdks/         Experimental client and worker SDKs
flows/        Example workflow definitions
examples/     Example scripts and flow experiments
scripts/      Local development helpers
docker/       Docker helper scripts and configuration
config/       Provider/model configuration examples
```

## Quick Start

Prerequisites:

- Rust toolchain
- `protoc`
- `grpcurl` for manual gRPC testing

Build the workspace:

```bash
cargo build
```

Start the gateway:

```bash
RUST_LOG=info cargo run -p utcp-gateway
```

In another terminal, start the echo worker:

```bash
RUST_LOG=info cargo run -p tool-echo
```

Invoke the echo tool:

```bash
grpcurl -plaintext \
  -import-path proto \
  -proto utcp/v1/utcp.proto \
  -d '{"start":{"toolName":"echo.v1","parameters":{"text":"Hello UTCP","times":2}}}' \
  127.0.0.1:50051 utcp.v1.UtcpServiceV1/Invoke
```

List available tools:

```bash
grpcurl -plaintext \
  -import-path proto \
  -proto utcp/v1/utcp.proto \
  -d '{"query":""}' \
  127.0.0.1:50051 utcp.v1.UtcpServiceV1/ListTools
```

## Development Notes

The workspace is intentionally broad because it was used to explore several related problems:

- distributed tool discovery
- runtime worker registration
- streaming tool calls
- resumable workflows
- provider-backed tools
- SDK generation and ergonomics
- storage and upload workflow experiments

For review purposes, start with `crates/utcp-core`, `crates/utcp-gateway`, `crates/tool-echo`, `proto/utcp`, and the SDK directories. Some peripheral crates are prototypes and should be treated as implementation experiments.

## Verification

Useful local checks:

```bash
cargo check
cargo test
```

Depending on local services and feature flags, some checks may require PostgreSQL, Redis, Docker, or provider credentials.
