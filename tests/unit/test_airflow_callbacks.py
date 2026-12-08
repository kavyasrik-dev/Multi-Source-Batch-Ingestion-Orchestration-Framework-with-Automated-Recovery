"""Airflow callbacks produce idempotent, compact operational events."""

from types import SimpleNamespace
from uuid import UUID

from app.recovery.airflow import _persist_callback_event
from app.recovery.policy import classify_failure


class TaskInstance:
    task_id = "batch_lifecycle.validate"
    try_number = 2
    map_index = -1
    task = SimpleNamespace()

    def xcom_pull(self, *, task_ids):
        assert task_ids in {self.task_id, "batch_lifecycle.register_run"}
        return {
            "batch_id": "22222222-2222-4222-8222-222222222222",
            "run_id": "33333333-3333-4333-8333-333333333333",
            "source": "orders-api",
        }


class Runtime:
    def __init__(self):
        self.events = []

    def record_event(self, **event):
        self.events.append(event)


def test_terminal_failure_callback_event_has_stable_identity_and_context():
    runtime = Runtime()
    context = {
        "dag": SimpleNamespace(dag_id="multi_source_batch_ingestion"),
        "run_id": "scheduled__2026-12-08T00:00:00+00:00",
        "task_instance": TaskInstance(),
    }
    decision = classify_failure(ValueError("token=do-not-log"))

    _persist_callback_event(
        context,
        "task_failed",
        "error",
        decision=decision,
        runtime=runtime,
    )

    [event] = runtime.events
    assert event["event_key"].endswith(":2:task_failed")
    assert event["batch_id"] == UUID("22222222-2222-4222-8222-222222222222")
    assert event["event_type"] == "task_failed"
    assert event["context"]["source"] == "orders-api"
    assert event["context"]["error_category"] == "permanent"
