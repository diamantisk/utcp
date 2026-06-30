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
COPY crates/storage-metadata-service ./crates/storage-metadata-service
COPY proto ./proto

# Build release binary
RUN cargo build --release -p storage-metadata-service

# Runtime image
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy binary from builder
COPY --from=builder /app/target/release/storage_metadata_service /usr/local/bin/storage_metadata_service

# Copy migrations
COPY --from=builder /app/crates/storage-metadata-service/migrations /migrations

# Expose HTTP port
EXPOSE 9100

# Set environment variables
ENV RUST_LOG=info
ENV METADATA_LISTEN_ADDR=0.0.0.0:9100

# Health check
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
    CMD curl -f http://localhost:9100/health || exit 1

# Run the service
CMD ["storage_metadata_service"]
