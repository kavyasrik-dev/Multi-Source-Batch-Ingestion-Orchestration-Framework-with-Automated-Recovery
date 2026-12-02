"""Manual bounded handoff from Airflow to the isolated Dagster CLI container."""

import os
from datetime import UTC, datetime

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param

with DAG(
    dag_id="dagster_bounded_batch",
    description="Invoke one validated dataset/batch pair in the isolated Dagster image",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    params={
        "dataset": Param("orders", type="string", enum=["orders"]),
        "batch_id": Param(
            "12345678-1234-5678-9234-567812345678",
            type="string",
            pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
        ),
    },
    tags=["dagster", "bounded", "manual"],
) as dag:
    DockerOperator(
        task_id="materialize_dagster_batch",
        image=os.getenv("DAGSTER_IMAGE", "batch-ingestion/dagster:1.0.0"),
        command=[
            "--dataset",
            "{{ params.dataset }}",
            "--batch-id",
            "{{ params.batch_id }}",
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
        do_xcom_push=False,
    )
