FROM rust:1.75-slim as builder

WORKDIR /app

# Install dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

# Copy workspace files
COPY Cargo.toml Cargo.lock ./
COPY crates/utcp-core ./crates/utcp-core
COPY crates/storage-metadata-worker ./crates/storage-metadata-worker
COPY proto ./proto

# Build release binary
RUN cargo build --release -p storage-metadata-worker

# Runtime image
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy binary from builder
COPY --from=builder /app/target/release/storage_metadata_worker /usr/local/bin/storage_metadata_worker

# Set environment variables
ENV RUST_LOG=info
ENV UTCP_ADDR=http://utcp-gateway:50051
ENV METADATA_SERVICE_URL=http://storage-metadata:9100

# Health check (check if process is running)
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD pgrep storage_metadata_worker || exit 1

# Run the worker
CMD ["storage_metadata_worker"]
