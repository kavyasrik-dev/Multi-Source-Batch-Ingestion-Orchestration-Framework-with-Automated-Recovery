"""Deterministic trace identifiers, redaction, and structured JSON logging."""

import json
import logging
import re
from collections.abc import Mapping
from uuid import NAMESPACE_URL, UUID, uuid5

REDACTED = "[REDACTED]"
_SENSITIVE_KEYS = frozenset(
    {
        "access_key",
        "api_key",
        "authorization",
        "buyer",
        "cookie",
        "customer_id",
        "headers",
        "memo",
        "notes",
        "password",
        "record",
        "secret",
        "secret_key",
        "token",
    }
)
_BEARER = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+")
_ASSIGNMENT = re.compile(
    r"(?i)\b(password|secret|token|api[_-]?key|authorization)\s*[:=]\s*([^\s,;]+)"
)
_URL_CREDENTIALS = re.compile(r"(?P<scheme>[a-z][a-z0-9+.-]*://)[^/@\s]+@", re.IGNORECASE)


def batch_trace_id(batch_id: UUID) -> UUID:
    """Return a stable non-secret trace UUID for all evidence belonging to one batch."""
    return uuid5(NAMESPACE_URL, f"batch:{batch_id}")


def event_trace_id(event_key: str, batch_id: UUID | None = None) -> UUID:
    return batch_trace_id(batch_id) if batch_id is not None else uuid5(NAMESPACE_URL, event_key)


def redact(value: object, *, key: str | None = None) -> object:
    """Recursively redact secrets and configured sensitive record fields."""
    normalized = key.casefold().replace("-", "_") if key else None
    if normalized is not None and (
        normalized in _SENSITIVE_KEYS
        or any(term in normalized for term in ("password", "secret", "token"))
    ):
        return REDACTED
    if isinstance(value, Mapping):
        return {str(item_key): redact(item, key=str(item_key)) for item_key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        text = _BEARER.sub(f"Bearer {REDACTED}", value)
        text = _ASSIGNMENT.sub(lambda match: f"{match.group(1)}={REDACTED}", text)
        return _URL_CREDENTIALS.sub(lambda match: f"{match.group('scheme')}{REDACTED}@", text)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return str(value)


def structured_log(
    logger: logging.Logger,
    level: int,
    event: str,
    context: Mapping[str, object],
) -> None:
    document = {"event": event, "context": redact(context)}
    logger.log(level, json.dumps(document, sort_keys=True, separators=(",", ":")))
