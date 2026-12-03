"""Pure serialization checks for restart-safe Airflow payload handoff."""

from datetime import UTC, datetime
from uuid import UUID

from app.connectors.base import ExtractedBatch, SourceMetadata, SourceObject, SourceRecord
from app.ingestion.airflow_runtime import _deserialize_extracted, _serialize_extracted


def test_extracted_payload_round_trip_is_deterministic():
    batch = ExtractedBatch(
        UUID("12345678-1234-5678-9234-567812345678"),
        SourceObject("file:///orders.csv", "orders.csv"),
        SourceMetadata(
            UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
            "b" * 64,
            42,
            datetime(2026, 12, 3, 7, 0, tzinfo=UTC),
            "text/csv",
        ),
        0,
        (SourceRecord({"order_id": "A-1", "amount": "10.00"}, 2),),
    )

    payload = _serialize_extracted(batch)

    assert _serialize_extracted(_deserialize_extracted(payload)) == payload
    assert b"file:///orders.csv" in payload
    assert payload.endswith(b"\n")
