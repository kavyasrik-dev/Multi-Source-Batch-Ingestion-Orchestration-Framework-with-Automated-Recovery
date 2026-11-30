.DEFAULT_GOAL := help
PYTHON ?= python
COMPOSE ?= docker compose
COMPOSE_FILE ?= infrastructure/docker/compose.yaml
ENV_FILE ?= .env
DAGSTER_PYTHON ?= .venv-dagster/bin/python
STACK = $(COMPOSE) --env-file "$(ENV_FILE)" -f "$(COMPOSE_FILE)"

.PHONY: help install-dev install-dagster lint format test-unit test-dagster test-metadata test-storage metadata-migrate compose-check compose-up compose-down compose-logs compose-verify

help:
	@echo "install-dev: install editable project and pinned development tools"
	@echo "lint: check lint and formatting; format: apply formatting"
	@echo "test-unit: run tests/unit (exit 5 means no tests exist yet)"
	@echo "test-metadata / test-storage: opt-in service integration tests"
	@echo "install-dagster / test-dagster: isolated Dagster environment lifecycle"
	@echo "compose-up / compose-down / compose-logs: local infrastructure lifecycle"
	@echo "compose-verify: verify health, bucket initialization and restart persistence"

install-dev:
	$(PYTHON) -m pip install -e ".[dev]"

install-dagster:
	$(DAGSTER_PYTHON) -m pip install -r orchestration/dagster/requirements-test.txt

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format:
	$(PYTHON) -m ruff format .

test-unit:
	$(PYTHON) -m pytest tests/unit

test-dagster:
	$(DAGSTER_PYTHON) -m pytest orchestration/dagster/tests

test-metadata:
	$(PYTHON) -m pytest tests/integration/test_metadata.py

test-storage:
	$(PYTHON) -m pytest tests/integration/test_minio_storage.py

metadata-migrate:
	$(PYTHON) -m app.common.metadata.migrate

# Explicit env-file resolves credentials from the repository root.
compose-check:
	$(STACK) config --quiet

compose-up: compose-check
	$(STACK) up -d --build --wait --wait-timeout 240
	$(STACK) run --rm minio-init

compose-down: compose-check
	$(STACK) down

compose-logs: compose-check
	$(STACK) logs -f

compose-verify:
	$(PYTHON) scripts/verify_infrastructure.py --env-file "$(ENV_FILE)" --compose-file "$(COMPOSE_FILE)"
