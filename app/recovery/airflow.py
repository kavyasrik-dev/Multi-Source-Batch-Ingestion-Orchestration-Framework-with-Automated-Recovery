"""Airflow boundary that records attempts and prevents terminal-error retries."""

import logging
from collections.abc import Callable
from uuid import UUID

from app.common.observability import event_trace_id, structured_log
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
    reference = _callback_reference(task_instance)
    if not isinstance(reference, dict) or "run_id" not in reference:
        _persist_callback_event(context, "task_failed", "error", decision=decision)
        return
    try:
        from app.ingestion.airflow_runtime import AirflowBatchRuntime

        runtime = AirflowBatchRuntime.from_environment()
        _persist_callback_event(
            context,
            "task_failed",
            "error",
            decision=decision,
            runtime=runtime,
            reference=reference,
        )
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
    except Exception as exc:
        structured_log(
            LOGGER,
            logging.ERROR,
            "callback_persistence_failed",
            {"callback": "terminal_failure", "error_type": type(exc).__name__},
        )


def task_success_callback(context: dict[str, object]) -> None:
    """Append one idempotent successful-task event with compact operational context."""
    _persist_callback_event(context, "task_succeeded", "info")


def task_retry_callback(context: dict[str, object]) -> None:
    """Append a retry event while preserving the original failed try."""
    exception = context.get("exception")
    decision = classify_failure(
        exception if isinstance(exception, BaseException) else RuntimeError("task retrying")
    )
    _persist_callback_event(context, "task_retrying", "warning", decision=decision)


def _persist_callback_event(
    context: dict[str, object],
    event_type: str,
    severity: str,
    *,
    decision=None,
    runtime=None,
    reference: dict[str, object] | None = None,
) -> None:
    task_instance = context["task_instance"]
    reference = reference or _callback_reference(task_instance)
    batch_id = _optional_uuid(reference, "batch_id")
    run_id = _optional_uuid(reference, "run_id")
    event_key = (
        f"airflow:{context['dag'].dag_id}:{context['run_id']}:"
        f"{task_instance.task_id}:{task_instance.try_number}:{event_type}"
    )
    event_context = {
        "map_index": getattr(task_instance, "map_index", -1),
        "operator": type(getattr(task_instance, "task", None)).__name__,
        "source": reference.get("source") if isinstance(reference, dict) else None,
        "error_category": decision.category.value if decision is not None else None,
        "error_type": decision.error_type if decision is not None else None,
        "error_message": decision.message if decision is not None else None,
    }
    try:
        if runtime is None:
            from app.ingestion.airflow_runtime import AirflowBatchRuntime

            runtime = AirflowBatchRuntime.from_environment()
        runtime.record_event(
            event_key=event_key,
            trace_id=event_trace_id(event_key, batch_id),
            event_type=event_type,
            severity=severity,
            source="airflow",
            ingestion_run_id=run_id,
            batch_id=batch_id,
            dag_id=context["dag"].dag_id,
            dag_run_id=context["run_id"],
            task_id=task_instance.task_id,
            try_number=task_instance.try_number,
            context=event_context,
        )
        structured_log(LOGGER, logging.INFO, event_type, {"event_key": event_key, **event_context})
    except Exception as exc:
        structured_log(
            LOGGER,
            logging.ERROR,
            "callback_event_failed",
            {"event_type": event_type, "error_type": type(exc).__name__},
        )


def _callback_reference(task_instance) -> dict[str, object] | None:
    current = task_instance.xcom_pull(task_ids=task_instance.task_id)
    if isinstance(current, dict):
        return current
    registered = task_instance.xcom_pull(task_ids="batch_lifecycle.register_run")
    return registered if isinstance(registered, dict) else None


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
    except Exception as exc:
        structured_log(
            LOGGER,
            logging.ERROR,
            "task_attempt_persistence_failed",
            {"error_type": type(exc).__name__, "status": status},
        )


def _optional_uuid(reference: dict[str, object] | None, key: str) -> UUID | None:
    value = reference.get(key) if reference else None
    try:
        return UUID(value) if isinstance(value, str) else None
    except ValueError:
        return None
