FROM rust:1.75-slim as builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy workspace files
COPY Cargo.toml Cargo.lock ./
COPY crates/upload-proxy-service ./crates/upload-proxy-service

# Build release binary
RUN cargo build --release -p upload-proxy-service

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy binary from builder
COPY --from=builder /app/target/release/upload-proxy-service /usr/local/bin/upload-proxy-service

# Create uploads directory
RUN mkdir -p /var/uploads && chmod 755 /var/uploads

# Expose HTTP port
EXPOSE 8090

# Set default environment variables
ENV RUST_LOG=info
ENV UPLOAD_PROXY_LISTEN_ADDR=0.0.0.0:8090
ENV UPLOAD_PROXY_STORAGE_BASE_PATH=/var/uploads

# Health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8090/health || exit 1

# Run the service
CMD ["upload-proxy-service"]
