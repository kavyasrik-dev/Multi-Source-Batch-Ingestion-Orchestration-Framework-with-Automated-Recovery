"""Offline checks for pinned, isolated, secret-free Airflow runtime assets."""

import ast
from pathlib import Path

ROOT = Path(__file__).parents[2]
COMPOSE = ROOT / "infrastructure" / "docker" / "compose.yaml"
AIRFLOW = ROOT / "infrastructure" / "airflow"
DAGS = ROOT / "orchestration" / "airflow" / "dags"


def test_airflow_image_and_provider_are_compatible_and_isolated():
    dockerfile = (AIRFLOW / "Dockerfile").read_text(encoding="utf-8")
    requirements = (AIRFLOW / "requirements.txt").read_text(encoding="utf-8")
    assert "FROM apache/airflow:3.4.0-python3.12" in dockerfile
    assert '"apache-airflow==${AIRFLOW_VERSION}"' in dockerfile
    assert "apache-airflow-providers-docker==4.6.1" in requirements
    assert "sqlalchemy==2.0.50" in requirements
    packages = [
        line.strip().lower()
        for line in requirements.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert all("dagster" not in package for package in packages)


def test_compose_defines_required_airflow_services_health_and_persistence():
    compose = COMPOSE.read_text(encoding="utf-8")
    for service in (
        "airflow-postgres:",
        "airflow-init:",
        "airflow-api-server:",
        "airflow-scheduler:",
        "airflow-dag-processor:",
        "dagster-cli:",
    ):
        assert service in compose
    assert "AIRFLOW__CORE__EXECUTOR: LocalExecutor" in compose
    assert "/api/v2/monitor/health" in compose
    assert "SchedulerJob" in compose and "DagProcessorJob" in compose
    assert "airflow-postgres-data:" in compose
    assert "airflow-logs:" in compose
    assert "airflow-config:" in compose
    assert "/var/run/docker.sock:/var/run/docker.sock" in compose


def test_dags_parse_and_dagster_command_is_strictly_bounded():
    for path in DAGS.glob("*.py"):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    smoke = (DAGS / "runtime_smoke.py").read_text(encoding="utf-8")
    handoff = (DAGS / "dagster_batch.py").read_text(encoding="utf-8")
    assert 'dag_id="runtime_smoke"' in smoke
    assert 'dag_id="dagster_bounded_batch"' in handoff
    command = handoff.split("command=[", 1)[1].split("],", 1)[0]
    assert '"--dataset"' in command
    assert '"--batch-id"' in command
    assert "PASSWORD" not in command and "SECRET" not in command


def test_airflow_env_template_contains_placeholders_only():
    env_lines = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    airflow_values = {
        key: value
        for line in env_lines
        if line.startswith(("AIRFLOW_", "DOCKER_GID="))
        for key, value in (line.split("=", 1),)
    }
    assert airflow_values
    assert all(value.startswith("replace_with_") for value in airflow_values.values())
