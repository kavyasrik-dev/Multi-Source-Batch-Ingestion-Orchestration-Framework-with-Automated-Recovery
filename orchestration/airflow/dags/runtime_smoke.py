"""Minimal manually triggered DAG proving parsing and LocalExecutor task execution."""

from datetime import UTC, datetime

from airflow.sdk import DAG, task

with DAG(
    dag_id="runtime_smoke",
    description="Local Airflow API, scheduler, DAG processor, and task smoke test",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    tags=["local", "smoke"],
) as dag:

    @task
    def report_runtime() -> dict[str, str]:
        return {"status": "ok", "executor": "LocalExecutor"}

    report_runtime()
