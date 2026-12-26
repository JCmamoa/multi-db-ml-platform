.PHONY: help setup up up-infra down ps logs demo dashboard test lint validate-compose ci clean

PYTHON ?= python3
COMPOSE ?= docker compose
DATA_DIR ?= runtime_data

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

setup: ## Create .env from template and install editable package + dev deps
	@test -f .env || cp .env.example .env
	$(PYTHON) -m pip install -e ".[dev]"

up: ## Start full local stack (3 isolated DBs, RabbitMQ, MinIO, Redis, pipeline, dashboard)
	@test -f .env || cp .env.example .env
	$(COMPOSE) up -d --build

up-infra: ## Start infrastructure services only (3 DBs, RabbitMQ, MinIO, Redis)
	@test -f .env || cp .env.example .env
	$(COMPOSE) up -d extracted_db raw_db cleansing_db rabbitmq minio minio_init redis

down: ## Stop and remove containers (preserves volumes)
	$(COMPOSE) down

ps: ## Show status and health of Docker Compose services
	$(COMPOSE) ps

logs: ## Follow logs for all services
	$(COMPOSE) logs -f --tail=100

validate-compose: ## Validate Docker Compose topology without starting containers
	$(COMPOSE) config --quiet

demo: ## Run full end-to-end synthetic demo locally using 3 isolated SQLite DBs
	$(PYTHON) -m processing.run_demo --output-dir $(DATA_DIR)

dashboard: ## Launch local Streamlit dashboard reading from cleansing_db only
	DATA_DIR=$(DATA_DIR) streamlit run dashboard/app.py

test: ## Run automated pytest suite (lineage, append-only, DLQ, ML, drift, exporter)
	$(PYTHON) -m pytest -q

lint: ## Run ruff linter across Python packages
	$(PYTHON) -m ruff check .

ci: validate-compose lint test ## Run full local CI gate (compose validation + lint + tests)

clean: ## Remove generated local runtime artifacts and caches
	rm -rf $(DATA_DIR) .pytest_cache .ruff_cache __pycache__
	find . -type d -name "__pycache__" -exec rm -rf {} +
