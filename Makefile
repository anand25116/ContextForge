.DEFAULT_GOAL := help
PY ?= .venv/bin
COMPOSE ?= docker compose

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

install: ## Create .venv and install the package with dev tools
	uv venv .venv && uv pip install -e '.[dev]'

up: ## Start Postgres
	$(COMPOSE) up -d postgres

up-lake: ## Start Postgres, Kafka, Debezium, Kafka UI, SeaweedFS and the Iceberg catalog
	$(COMPOSE) --profile lake up -d --wait

down: ## Stop everything (keeps data volumes)
	$(COMPOSE) --profile load --profile sim --profile lake down

download: ## Download the Olist dataset from Kaggle into data/raw/olist
	$(PY)/contextforge download-olist

sample: ## Generate a small synthetic Olist-format dataset instead
	$(PY)/contextforge generate-sample

load: ## Load data/raw/olist into Postgres (in Docker)
	$(COMPOSE) --profile load run --rm loader

simulate: ## Run the simulator in Docker (stop any time, it resumes from its checkpoint)
	$(COMPOSE) --profile sim up -d simulator

backfill: ## Replay all history as fast as possible (host CLI)
	$(PY)/contextforge simulate --fast

status: ## Show shop row counts and replay progress
	$(PY)/contextforge status

cdc: ## Register the Debezium connector for the shop schema (run before simulate)
	$(COMPOSE) --profile load run --rm loader register-cdc

cdc-status: ## Show connector state and replication slot lag
	$(COMPOSE) --profile load run --rm loader cdc-status

lint: ## Ruff + mypy
	$(PY)/ruff check .
	$(PY)/ruff format --check .
	$(PY)/mypy

fmt: ## Auto-format
	$(PY)/ruff check --fix .
	$(PY)/ruff format .

test: ## Unit tests
	$(PY)/pytest -m "not integration"

test-all: ## Unit + integration tests (needs CONTEXTFORGE_TEST_DATABASE_URL)
	$(PY)/pytest

.PHONY: help install up up-lake down download sample load simulate backfill status cdc cdc-status \
	lint fmt test test-all
