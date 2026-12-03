"""Verify the local Airflow API, component health, DAG discovery, and smoke DAG."""

import argparse
import json
import shlex
import subprocess
import time
from pathlib import Path

import requests


def _env_values(path: Path) -> dict[str, str]:
    values = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _compose(base: list[str], compose_file: Path, env_file: Path, *args: str) -> str:
    command = [
        *base,
        "--env-file",
        str(env_file),
        "-f",
        str(compose_file),
        "--profile",
        "airflow",
        *args,
    ]
    return subprocess.run(command, check=True, text=True, capture_output=True).stdout


def _health(url: str, timeout_seconds: int) -> dict:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            response = requests.get(url, timeout=5)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            time.sleep(2)
    raise RuntimeError(f"Airflow API did not become healthy: {last_error}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument(
        "--compose-file", type=Path, default=Path("infrastructure/docker/compose.yaml")
    )
    parser.add_argument("--compose-command", default="docker compose")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()

    env_file = args.env_file.resolve(strict=True)
    compose_file = args.compose_file.resolve(strict=True)
    values = _env_values(env_file)
    port = values.get("AIRFLOW_API_PORT", "8080")
    health = _health(f"http://127.0.0.1:{port}/api/v2/monitor/health", args.timeout)
    for component in ("scheduler", "dag_processor"):
        status = health.get(component, {}).get("status")
        if status != "healthy":
            raise RuntimeError(f"Airflow {component} is not healthy: {status!r}")

    compose = shlex.split(args.compose_command, posix=False)
    dags_output = _compose(
        compose,
        compose_file,
        env_file,
        "exec",
        "-T",
        "airflow-scheduler",
        "airflow",
        "dags",
        "list",
        "--output",
        "json",
    )
    dags = {item["dag_id"] for item in json.loads(dags_output)}
    required = {"runtime_smoke", "dagster_bounded_batch", "main_batch_ingestion"}
    if not required <= dags:
        raise RuntimeError(f"missing DAGs: {', '.join(sorted(required - dags))}")

    import_errors = _compose(
        compose,
        compose_file,
        env_file,
        "exec",
        "-T",
        "airflow-scheduler",
        "airflow",
        "dags",
        "list-import-errors",
        "--output",
        "json",
    )
    if json.loads(import_errors):
        raise RuntimeError(f"Airflow DAG import errors: {import_errors}")

    _compose(
        compose,
        compose_file,
        env_file,
        "exec",
        "-T",
        "airflow-scheduler",
        "airflow",
        "dags",
        "test",
        "runtime_smoke",
    )
    print("Airflow API, scheduler, DAG discovery, and runtime_smoke are healthy")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
