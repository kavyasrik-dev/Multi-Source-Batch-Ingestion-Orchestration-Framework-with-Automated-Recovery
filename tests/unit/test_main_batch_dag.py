"""Static contract checks for the scheduled ingestion DAG."""

import ast
from pathlib import Path

ROOT = Path(__file__).parents[2]
DAG = ROOT / "orchestration" / "airflow" / "dags" / "main_batch_ingestion.py"


def _source() -> str:
    return DAG.read_text(encoding="utf-8")


def test_main_dag_parses_and_defines_every_required_stage():
    source = _source()
    ast.parse(source, filename=str(DAG))
    for task_name in (
        "discover_batch",
        "register_run",
        "extract_batch",
        "land_raw",
        "transform_batch",
        "validate_batch",
        "dagster_checks",
        "publish_batch",
        "finalize_run",
    ):
        assert task_name in source


def test_main_dag_is_bounded_scheduled_and_uses_only_small_xcom_references():
    source = _source()
    assert 'schedule="0 2 * * *"' in source
    assert "catchup=False" in source
    assert "max_active_runs=1" in source
    assert "max_active_tasks=4" in source
    assert "dagrun_timeout=" in source
    assert '"retry_exponential_backoff": True' in source
    assert '"max_retry_delay": timedelta(minutes=15)' in source
    assert '"on_failure_callback": terminal_failure_callback' in source
    assert '"on_retry_callback": task_retry_callback' in source
    assert '"on_success_callback": task_success_callback' in source
    assert 'pool="ingestion_io"' in source
    assert 'pool="metadata_db"' in source
    assert '"--check-only"' in source
    assert "retries=0" in source
    assert "do_xcom_push=False" in source
    assert "records" not in source.split("with DAG(", 1)[1]


def test_runtime_uses_minio_for_payloads_and_reconciles_before_success():
    runtime = (ROOT / "app" / "ingestion" / "airflow_runtime.py").read_text(encoding="utf-8")
    assert "upload_if_absent" in runtime
    assert "DataZone.RAW.bucket" in runtime
    assert "DataZone.STAGING.bucket" in runtime
    assert "SafeBatchPublisher" in runtime
    assert "extracted != accepted + rejected" in runtime
    assert '"ingestion_run"' in runtime and '"succeeded"' in runtime
