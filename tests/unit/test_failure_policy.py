"""Injected infrastructure/source failures verify category, retries, and terminal behavior."""

import psycopg
import pytest

from app.common.storage.minio import TransientObjectStoreError
from app.connectors.http_json import HTTPRetryExhausted, JSONShapeError
from app.recovery.policy import (
    DataQualityFailure,
    ErrorCategory,
    classify_failure,
    execute_with_retry,
)


@pytest.mark.parametrize(
    "error",
    [
        TransientObjectStoreError("temporary MinIO outage"),
        psycopg.OperationalError("temporary PostgreSQL outage"),
        HTTPRetryExhausted("temporary HTTP 503"),
    ],
)
def test_transient_failures_use_exact_bounded_exponential_retries(error):
    calls = 0
    delays = []
    observations = []

    def operation():
        nonlocal calls
        calls += 1
        if calls < 3:
            raise error
        return "recovered"

    assert (
        execute_with_retry(
            operation,
            max_attempts=3,
            base_delay_seconds=2,
            max_delay_seconds=10,
            sleep=delays.append,
            on_attempt=lambda attempt, decision: observations.append((attempt, decision)),
        )
        == "recovered"
    )
    assert calls == 3
    assert delays == [2, 4]
    assert [item[1].category for item in observations[:2]] == [
        ErrorCategory.TRANSIENT,
        ErrorCategory.TRANSIENT,
    ]
    assert observations[-1] == (3, None)


@pytest.mark.parametrize(
    ("error", "category"),
    [
        (JSONShapeError("items must be a list"), ErrorCategory.PERMANENT),
        (DataQualityFailure("blocking rule failed"), ErrorCategory.DATA_QUALITY),
    ],
)
def test_deterministic_failures_are_terminal_without_sleep(error, category):
    calls = 0
    delays = []

    def operation():
        nonlocal calls
        calls += 1
        raise error

    with pytest.raises(type(error)):
        execute_with_retry(operation, max_attempts=3, sleep=delays.append)
    assert calls == 1
    assert delays == []
    decision = classify_failure(error)
    assert decision.category is category
    assert decision.retryable is False


def test_unknown_errors_fail_closed_as_permanent():
    decision = classify_failure(RuntimeError("unexpected deterministic failure"))
    assert decision.category is ErrorCategory.PERMANENT
    assert decision.retryable is False
