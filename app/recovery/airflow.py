"""Airflow boundary that records attempts and prevents terminal-error retries."""

import logging
from collections.abc import Callable
from uuid import UUID

from app.recovery.policy import classify_failure

LOGGER = logging.getLogger(__name__)


def run_airflow_stage[T](
    stage: str,
    runtime,
    operation: Callable[[], T],
    reference: dict[str, object] | None = None,
) -> T:
    """Run one stage, persist its try, and make non-transient errors terminal."""
    from airflow.exceptions import AirflowFailException
    from airflow.sdk import get_current_context

    context = get_current_context()
    task_instance = context["task_instance"]
    identity = {
        "dag_id": context["dag"].dag_id,
        "dag_run_id": context["run_id"],
        "task_id": task_instance.task_id,
        "try_number": task_instance.try_number,
    }
    try:
        result = operation()
    except Exception as exc:
        decision = classify_failure(exc)
        _record(
            runtime,
            identity,
            reference,
            status="retrying" if decision.retryable else "failed",
            category=decision.category.value,
            error_type=decision.error_type,
            error_message=decision.message,
        )
        if not decision.retryable:
            raise AirflowFailException(
                f"{stage} failed [{decision.category.value}]: {decision.message}"
            ) from exc
        raise
    successful_reference = result if isinstance(result, dict) else reference
    _record(runtime, identity, successful_reference, status="succeeded")
    return result


def terminal_failure_callback(context: dict[str, object]) -> None:
    """Mark a registered ingestion run failed after Airflow exhausts or suppresses retries."""
    exception = context.get("exception")
    decision = classify_failure(
        exception if isinstance(exception, BaseException) else RuntimeError("task failed")
    )
    task_instance = context["task_instance"]
    reference = task_instance.xcom_pull(task_ids="batch_lifecycle.register_run")
    if not isinstance(reference, dict) or "run_id" not in reference:
        return
    try:
        from app.ingestion.airflow_runtime import AirflowBatchRuntime

        runtime = AirflowBatchRuntime.from_environment()
        runtime.record_attempt(
            dag_id=context["dag"].dag_id,
            dag_run_id=context["run_id"],
            task_id=task_instance.task_id,
            try_number=task_instance.try_number,
            status="failed",
            ingestion_run_id=_optional_uuid(reference, "run_id"),
            batch_id=_optional_uuid(reference, "batch_id"),
            error_category=decision.category.value,
            error_type=decision.error_type,
            error_message=decision.message,
        )
        runtime.fail_run(
            reference,
            stage=task_instance.task_id,
            try_number=task_instance.try_number,
            category=decision.category.value,
            error_type=decision.error_type,
            error_message=decision.message,
        )
    except Exception:
        LOGGER.exception("failed to persist terminal ingestion-run outcome")


def _record(
    runtime,
    identity: dict[str, object],
    reference: dict[str, object] | None,
    *,
    status: str,
    category: str | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
) -> None:
    try:
        runtime.record_attempt(
            **identity,
            status=status,
            ingestion_run_id=_optional_uuid(reference, "run_id"),
            batch_id=_optional_uuid(reference, "batch_id"),
            error_category=category,
            error_type=error_type,
            error_message=error_message,
        )
    except Exception:
        LOGGER.exception("failed to persist task attempt; original task outcome is preserved")


def _optional_uuid(reference: dict[str, object] | None, key: str) -> UUID | None:
    value = reference.get(key) if reference else None
    try:
        return UUID(value) if isinstance(value, str) else None
    except ValueError:
        return None
