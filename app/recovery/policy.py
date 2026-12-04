"""Central error taxonomy shared by Airflow tasks and failure-injection tests."""

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from time import sleep as default_sleep

import psycopg
import requests
from urllib3.exceptions import HTTPError

from app.common.contracts.orders import RecordValidationError
from app.common.contracts.parquet import ParquetSchemaError
from app.common.metadata.repository import PublicationConflict, ValidationConflict
from app.common.storage.minio import (
    ChecksumMismatch,
    ObjectConflict,
    ObjectNotFound,
    TransientObjectStoreError,
)
from app.connectors.csv import CSVHeaderError, CSVRecordError, DuplicateInputError
from app.connectors.http_json import (
    HTTPResponseError,
    HTTPRetryExhausted,
    JSONPayloadError,
    JSONShapeError,
)
from app.connectors.postgres import PostgresConnectionError, PostgresRowError
from app.ingestion.registry import DuplicateDiscovery, InvalidRegistryConfig
from app.publication.safe import ReconciliationError


class ErrorCategory(StrEnum):
    TRANSIENT = "transient"
    PERMANENT = "permanent"
    DATA_QUALITY = "data_quality"


class DataQualityFailure(ValueError):
    """A deterministic batch-content failure that must not be retried."""


@dataclass(frozen=True, slots=True)
class FailureDecision:
    category: ErrorCategory
    retryable: bool
    error_type: str
    message: str


_TRANSIENT = (
    TransientObjectStoreError,
    HTTPRetryExhausted,
    PostgresConnectionError,
    psycopg.OperationalError,
    psycopg.InterfaceError,
    requests.Timeout,
    requests.ConnectionError,
    HTTPError,
    ConnectionError,
    TimeoutError,
)

_DATA_QUALITY = (
    DataQualityFailure,
    RecordValidationError,
    ReconciliationError,
    PublicationConflict,
    ValidationConflict,
)

_PERMANENT = (
    InvalidRegistryConfig,
    DuplicateDiscovery,
    CSVHeaderError,
    CSVRecordError,
    DuplicateInputError,
    HTTPResponseError,
    JSONPayloadError,
    JSONShapeError,
    PostgresRowError,
    ParquetSchemaError,
    ObjectNotFound,
    ObjectConflict,
    ChecksumMismatch,
)


def classify_failure(error: BaseException) -> FailureDecision:
    """Classify the first recognized exception in a causal chain."""
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, _TRANSIENT):
            return _decision(current, ErrorCategory.TRANSIENT, True)
        if isinstance(current, _DATA_QUALITY):
            return _decision(current, ErrorCategory.DATA_QUALITY, False)
        if isinstance(current, _PERMANENT):
            return _decision(current, ErrorCategory.PERMANENT, False)
        current = current.__cause__ or current.__context__
    return _decision(error, ErrorCategory.PERMANENT, False)


def execute_with_retry[T](
    operation: Callable[[], T],
    *,
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
    max_delay_seconds: float = 60.0,
    sleep: Callable[[float], None] = default_sleep,
    on_attempt: Callable[[int, FailureDecision | None], None] | None = None,
) -> T:
    """Execute with bounded exponential backoff for classified transient failures only."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be positive")
    if base_delay_seconds < 0 or max_delay_seconds < 0:
        raise ValueError("retry delays must be nonnegative")
    for attempt in range(1, max_attempts + 1):
        try:
            result = operation()
        except Exception as exc:
            decision = classify_failure(exc)
            if on_attempt is not None:
                on_attempt(attempt, decision)
            if not decision.retryable or attempt == max_attempts:
                raise
            delay = min(base_delay_seconds * (2 ** (attempt - 1)), max_delay_seconds)
            sleep(delay)
        else:
            if on_attempt is not None:
                on_attempt(attempt, None)
            return result
    raise AssertionError("bounded retry loop ended without returning or raising")


def _decision(error: BaseException, category: ErrorCategory, retryable: bool) -> FailureDecision:
    message = str(error).strip() or type(error).__name__
    return FailureDecision(category, retryable, type(error).__name__, message[:2000])
