"""Sensitive operational context is consistently redacted and traceable."""

import json
import logging
from uuid import UUID

from app.common.observability import REDACTED, batch_trace_id, redact, structured_log


def test_redaction_covers_nested_secrets_sensitive_records_and_message_text():
    result = redact(
        {
            "headers": {"Authorization": "Bearer exposed"},
            "payload": {"customer_id": "customer-1", "notes": "private"},
            "message": "password=hunter2 https://user:pass@example.test token=abc",
        }
    )

    assert result["headers"] == REDACTED
    assert result["payload"] == {"customer_id": REDACTED, "notes": REDACTED}
    assert "hunter2" not in result["message"]
    assert "user:pass" not in result["message"]
    assert "token=[REDACTED]" in result["message"]


def test_batch_trace_is_stable_and_structured_logs_contain_no_secret(caplog):
    batch_id = UUID("22222222-2222-4222-8222-222222222222")
    assert batch_trace_id(batch_id) == batch_trace_id(batch_id)
    with caplog.at_level(logging.INFO):
        structured_log(
            logging.getLogger("observability-test"),
            logging.INFO,
            "task_failed",
            {"batch_id": batch_id, "authorization": "Bearer exposed"},
        )
    document = json.loads(caplog.records[-1].message)
    assert document["event"] == "task_failed"
    assert document["context"]["authorization"] == REDACTED
    assert "exposed" not in caplog.records[-1].message
