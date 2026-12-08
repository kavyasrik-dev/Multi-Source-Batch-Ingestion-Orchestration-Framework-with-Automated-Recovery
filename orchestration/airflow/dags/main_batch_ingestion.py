"""Scheduled, bounded orchestration of one deterministic ingestion batch."""

import os
from datetime import UTC, datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.utils.task_group import TaskGroup

from app.ingestion.airflow_runtime import AirflowBatchRuntime
from app.recovery.airflow import (
    run_airflow_stage,
    task_retry_callback,
    task_success_callback,
    terminal_failure_callback,
)


def _runtime() -> AirflowBatchRuntime:
    return AirflowBatchRuntime.from_environment()


with DAG(
    dag_id="main_batch_ingestion",
    description="Discover, validate, check, and safely publish one deterministic source batch",
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=15),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": terminal_failure_callback,
        "on_retry_callback": task_retry_callback,
        "on_success_callback": task_success_callback,
    },
    params={
        "dataset": Param("orders", type="string", enum=["orders"]),
        "source": Param("", type="string", description="Optional exact enabled source name"),
    },
    tags=["ingestion", "orders", "scheduled"],
) as dag:

    @task(pool="ingestion_io")
    def discover_batch() -> dict[str, object]:
        context = get_current_context()
        runtime = _runtime()
        return run_airflow_stage(
            "discovery",
            runtime,
            lambda: runtime.discover(
                dataset=context["params"]["dataset"],
                source=context["params"]["source"] or None,
                logical_date=context["logical_date"],
            ),
        )

    @task(pool="metadata_db")
    def register_run(batch: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage(
            "run_registration", runtime, lambda: runtime.register(batch), batch
        )

    @task(pool="ingestion_io")
    def extract_batch(batch: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage("extraction", runtime, lambda: runtime.extract(batch), batch)

    @task(pool="ingestion_io")
    def land_raw(extraction: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage(
            "raw_landing", runtime, lambda: runtime.land(extraction), extraction
        )

    @task(pool="ingestion_io")
    def transform_batch(landed: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage(
            "transformation", runtime, lambda: runtime.transform(landed), landed
        )

    @task(pool="metadata_db")
    def validate_batch(transformed: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage(
            "validation", runtime, lambda: runtime.validate(transformed), transformed
        )

    @task(pool="ingestion_io")
    def publish_batch(validated: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage(
            "publication", runtime, lambda: runtime.publish(validated), validated
        )

    @task(pool="metadata_db")
    def finalize_run(published: dict[str, object]) -> dict[str, object]:
        runtime = _runtime()
        return run_airflow_stage(
            "finalization", runtime, lambda: runtime.finalize(published), published
        )

    with TaskGroup(group_id="batch_lifecycle"):
        discovered = discover_batch()
        registered = register_run(discovered)
        extracted = extract_batch(registered)
        landed = land_raw(extracted)
        transformed = transform_batch(landed)
        validated = validate_batch(transformed)

        dagster_checks = DockerOperator(
            task_id="dagster_checks",
            pool="dagster_checks",
            image=os.getenv("DAGSTER_IMAGE", "batch-ingestion/dagster:1.0.0"),
            command=[
                "--dataset",
                "{{ ti.xcom_pull(task_ids='batch_lifecycle.validate_batch')['dataset'] }}",
                "--batch-id",
                "{{ ti.xcom_pull(task_ids='batch_lifecycle.validate_batch')['batch_id'] }}",
                "--check-only",
            ],
            docker_url="unix://var/run/docker.sock",
            network_mode=os.getenv("AIRFLOW_DAGSTER_NETWORK", "batch-ingestion-local_default"),
            mount_tmp_dir=False,
            auto_remove="success",
            force_pull=False,
            environment={
                "METADATA_DATABASE_URL": "{{ var.value.dagster_metadata_database_url }}",
                "METADATA_SCHEMA": "{{ var.value.dagster_metadata_schema }}",
                "MINIO_ENDPOINT": "{{ var.value.dagster_minio_endpoint }}",
                "MINIO_ACCESS_KEY": "{{ var.value.dagster_minio_access_key }}",
                "MINIO_SECRET_KEY": "{{ var.value.dagster_minio_secret_key }}",
                "MINIO_SECURE": "{{ var.value.dagster_minio_secure }}",
                "DAGSTER_VALIDATION_RULES": "{{ var.value.dagster_validation_rules }}",
            },
            execution_timeout=timedelta(minutes=20),
            retries=0,
            do_xcom_push=False,
        )

        published = publish_batch(validated)
        finalized = finalize_run(published)
        validated >> dagster_checks >> published >> finalized
