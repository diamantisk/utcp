.PHONY: help build release run run-gateway test test-core test-gateway fmt fmt-check clippy lint lint-all check clean \
        docker-build docker-up docker-down docker-clean docker-logs docker-test docker-restart docker-ps \
        dev chat-ui ollama-pull-llama ollama-list metrics grafana prometheus list-tools invoke-echo ci

# Defaults (override via `make VAR=value`)
RUN_PKG ?= utcp-gateway
RUST_LOG ?= info
ARGS ?=

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .+' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "%-16s %s\n", $$1, $$2}'

build: ## Build workspace in debug mode
	cargo build

release: ## Build workspace in release mode
	cargo build --release

run: ## Run selected package (default: utcp-gateway); pass extra args via ARGS="..."
	RUST_LOG=$(RUST_LOG) cargo run -p $(RUN_PKG) -- $(ARGS)

run-gateway: ## Run the gateway with default logging
	$(MAKE) run RUN_PKG=utcp-gateway

test: ## Run all tests
	cargo test

test-core: ## Run tests for utcp-core
	cargo test -p utcp-core

test-gateway: ## Run tests for utcp-gateway
	cargo test -p utcp-gateway

fmt: ## Format code (rustfmt)
	cargo fmt --all

fmt-check: ## Check formatting without modifying files
	cargo fmt --all -- --check

clippy: ## Lint with clippy (deny warnings)
	cargo clippy --all-targets --all-features -D warnings

lint: fmt clippy ## Format and lint

lint-all: fmt-check clippy test ## Run fmt-check, clippy and tests

check: ## Type-check the whole workspace
	cargo check --all-targets --all-features

clean: ## Clean build artifacts
	cargo clean

# Docker targets
docker-build: ## Build all Docker images
	@echo "🔨 Building Docker images..."
	docker-compose build

docker-up: ## Start all services
	@./docker/start.sh

docker-down: ## Stop all services
	@./docker/stop.sh

docker-clean: ## Stop and remove volumes
	@./docker/stop.sh --clean

docker-logs: ## View all logs
	docker-compose logs -f

docker-logs-gateway: ## View gateway logs
	docker-compose logs -f gateway

docker-logs-orchestrator: ## View orchestrator logs
	docker-compose logs -f orchestrator

docker-test: ## Test Docker infrastructure
	@./docker/test.sh

docker-restart: ## Restart all services
	docker-compose restart

docker-ps: ## Show service status
	docker-compose ps

docker-stats: ## Show resource usage
	docker stats

# Development workflow
dev: docker-up ## Start development environment
	@echo ""
	@echo "✅ Development environment is running!"

# Ollama helpers
ollama-pull-llama: ## Pull Llama 3.1 8B model
	docker exec -it utcp-ollama ollama pull llama3.1:8b

ollama-pull-qwen: ## Pull Qwen 2.5 14B model
	docker exec -it utcp-ollama ollama pull qwen2.5:14b

ollama-pull-deepseek: ## Pull DeepSeek R1 8B model
	docker exec -it utcp-ollama ollama pull deepseek-r1:8b

ollama-list: ## List installed Ollama models
	docker exec -it utcp-ollama ollama list

# Monitoring
metrics: ## Show UTCP metrics
	@curl -s http://localhost:9090/metrics | grep "^utcp_"

grafana: ## Open Grafana
	@echo "Opening Grafana at http://localhost:3000"
	@open http://localhost:3000 || xdg-open http://localhost:3000 || echo "Please open http://localhost:3000"

prometheus: ## Open Prometheus
	@echo "Opening Prometheus at http://localhost:9091"
	@open http://localhost:9091 || xdg-open http://localhost:9091 || echo "Please open http://localhost:9091"

# Chat UI
chat-ui: ## Open Chat UI in browser
	@echo "Opening Chat UI at http://localhost:3001"
	@open http://localhost:3001 || xdg-open http://localhost:3001 || echo "Please open http://localhost:3001"

docker-logs-chat: ## View chat services logs
	docker-compose logs -f chat-ui chat-websocket-server

# gRPC testing
list-tools: ## List available tools
	grpcurl -plaintext -d '{"max_results": 20}' localhost:50051 utcp.v1.UtcpServiceV1/ListTools | jq

invoke-echo: ## Test echo tool
	grpcurl -plaintext -d '{"start": {"tool_name": "echo.v1", "parameters": {"text": {"string_value": "Hello!"}}}}' \
		localhost:50051 utcp.v1.UtcpServiceV1/Invoke

# CI pipeline
ci: fmt clippy test build ## Run full CI pipeline
	@echo "✅ CI pipeline passed!"
