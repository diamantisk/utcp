# Multi-stage Dockerfile for UTCP services
# Build stage - Use a Bookworm-based Rust toolchain to match runtime glibc
FROM rust:1.89-slim-bookworm as builder

# Install required dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Copy workspace files
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY proto ./proto

# Build all binaries in release mode
RUN cargo build --release

# Runtime stage - Gateway
FROM debian:bookworm-slim as gateway

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/utcp_gateway /usr/local/bin/

EXPOSE 50051 9090
ENTRYPOINT ["utcp_gateway"]

# Runtime stage - Flow Orchestrator
FROM debian:bookworm-slim as orchestrator

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/flow_orchestrator /usr/local/bin/
COPY flows /opt/utcp/flows
COPY prompt_repo /opt/utcp/prompt_repo

WORKDIR /opt/utcp

EXPOSE 50052
ENTRYPOINT ["flow_orchestrator"]

# Runtime stage - Chat WebSocket Server
FROM debian:bookworm-slim as chat-websocket-server

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/chat_websocket_server /usr/local/bin/

EXPOSE 8080
ENTRYPOINT ["chat_websocket_server"]

# Runtime stage - Workers (multi-binary)
FROM debian:bookworm-slim as workers

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy all worker binaries
COPY --from=builder /build/target/release/tool_echo /usr/local/bin/
COPY --from=builder /build/target/release/tool_inspector /usr/local/bin/
COPY --from=builder /build/target/release/tool_ollama /usr/local/bin/
COPY --from=builder /build/target/release/tool-deepseek /usr/local/bin/
COPY --from=builder /build/target/release/tool-script-runner /usr/local/bin/
COPY --from=builder /build/target/release/tool_webhook_ingress /usr/local/bin/
COPY --from=builder /build/target/release/tool_webhook_processor /usr/local/bin/
COPY --from=builder /build/target/release/tool-context-parking /usr/local/bin/
COPY --from=builder /build/target/release/tool-memory /usr/local/bin/
COPY --from=builder /build/target/release/tool-knowledge /usr/local/bin/

# Copy config files
COPY config /opt/utcp/config

WORKDIR /opt/utcp

# Default entrypoint executes provided command
ENTRYPOINT ["/bin/sh", "-c"]
CMD ["tool_echo"]
