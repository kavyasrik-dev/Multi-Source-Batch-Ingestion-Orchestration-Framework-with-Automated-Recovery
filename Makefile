.DEFAULT_GOAL := help
PYTHON ?= python
COMPOSE ?= docker compose
COMPOSE_FILE ?= infrastructure/docker/compose.yaml
ENV_FILE ?= .env
DAGSTER_PYTHON ?= .venv-dagster/bin/python
STACK = $(COMPOSE) --env-file "$(ENV_FILE)" -f "$(COMPOSE_FILE)"
AIRFLOW_STACK = $(STACK) --profile airflow

.PHONY: help install-dev install-dagster lint format test-unit test-dagster test-metadata test-storage metadata-migrate compose-check compose-up compose-down compose-logs compose-verify airflow-check airflow-build airflow-init airflow-up airflow-stop airflow-logs airflow-verify recover-batch

help:
	@echo "install-dev: install editable project and pinned development tools"
	@echo "lint: check lint and formatting; format: apply formatting"
	@echo "test-unit: run tests/unit (exit 5 means no tests exist yet)"
	@echo "test-metadata / test-storage: opt-in service integration tests"
	@echo "install-dagster / test-dagster: isolated Dagster environment lifecycle"
	@echo "compose-up / compose-down / compose-logs: local infrastructure lifecycle"
	@echo "compose-verify: verify health, bucket initialization and restart persistence"
	@echo "airflow-init / airflow-up / airflow-stop: local Airflow lifecycle"
	@echo "airflow-verify: check API, scheduler, DAG discovery and smoke DAG"
	@echo "recover-batch: audited replay using BATCH_ID, OPERATOR_ID and REMEDIATION_REASON"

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

airflow-check:
	$(AIRFLOW_STACK) config --quiet

airflow-build: airflow-check
	$(STACK) --profile airflow --profile tools build airflow-api-server dagster-cli

airflow-init: airflow-build
	$(AIRFLOW_STACK) run --rm airflow-init

airflow-up: compose-up airflow-init
	$(AIRFLOW_STACK) up -d --wait --wait-timeout 300 airflow-api-server airflow-scheduler airflow-dag-processor

airflow-stop:
	$(AIRFLOW_STACK) stop airflow-api-server airflow-scheduler airflow-dag-processor airflow-postgres

airflow-logs:
	$(AIRFLOW_STACK) logs -f airflow-api-server airflow-scheduler airflow-dag-processor

airflow-verify:
	$(PYTHON) scripts/verify_airflow.py --env-file "$(ENV_FILE)" --compose-file "$(COMPOSE_FILE)"

recover-batch:
	@test -n "$(BATCH_ID)" || (echo "BATCH_ID is required" && exit 2)
	@test -n "$(OPERATOR_ID)" || (echo "OPERATOR_ID is required" && exit 2)
	@test -n "$(REMEDIATION_REASON)" || (echo "REMEDIATION_REASON is required" && exit 2)
	$(AIRFLOW_STACK) exec airflow-scheduler python -m app.recovery.cli \
		--batch-id "$(BATCH_ID)" --mode "$(or $(RECOVERY_MODE),auto)" \
		--operator "$(OPERATOR_ID)" --reason "$(REMEDIATION_REASON)"
