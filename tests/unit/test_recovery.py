"""Restart boundaries replay retained objects without mutable-source reads."""

from datetime import date
from uuid import UUID

import pytest

from app.common.storage.manifest import BatchManifest
from app.common.storage.minio import sha256_bytes
from app.ingestion.airflow_runtime import AirflowBatchRuntime
from app.ingestion.registry import RegistryConfig
from app.recovery.cli import build_parser

BATCH_ID = UUID("12345678-1234-5678-9234-567812345678")
SOURCE = "csv_orders"
LOGICAL_DATE = date(2026, 12, 7)
RAW_KEY = f"source={SOURCE}/logical_date={LOGICAL_DATE}/batch_id={BATCH_ID}/data/extracted.v1.json"


class FakeStore:
    def __init__(self, objects):
        self.objects = dict(objects)

    def download(self, bucket, key, *, expected_sha256=None):
        payload = self.objects[(bucket, key)]
        if expected_sha256 is not None and sha256_bytes(payload) != expected_sha256:
            raise AssertionError("checksum mismatch")
        return payload


class CheckpointRuntime(AirflowBatchRuntime):
    def __init__(self, store, checkpoints, *, staging_rows=0):
        super().__init__("unused", "metadata", store, RegistryConfig(), {}, ("schema",))
        self.checkpoints = checkpoints
        self.staging_rows = staging_rows
        self.source_reads = 0

    def _load_checkpoint(self, batch_id, step):
        assert batch_id == BATCH_ID
        return self.checkpoints.get(step)

    def _find(self, logical_batch_key):
        self.source_reads += 1
        raise AssertionError("mutable source must not be read")

    def _staging_records(self, reference):
        return tuple(range(self.staging_rows))


def base_reference():
    return {
        "dataset": "orders",
        "source": SOURCE,
        "logical_batch_key": "v1:stable",
        "source_locator": "file:///mutable/orders.csv",
        "record_count": 2,
        "logical_date": LOGICAL_DATE.isoformat(),
        "run_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "batch_id": str(BATCH_ID),
    }


def test_interruption_after_raw_landing_replays_retained_payload_without_source_read():
    raw = b'{"retained":true}\n'
    manifest = BatchManifest(
        SOURCE,
        BATCH_ID,
        LOGICAL_DATE,
        RAW_KEY,
        sha256_bytes(raw),
        len(raw),
        2,
    )
    manifest_key = (
        f"source={SOURCE}/logical_date={LOGICAL_DATE}/batch_id={BATCH_ID}/manifest.v1.json"
    )
    checkpoint = {
        "position": 2,
        "payload": {
            "raw_key": RAW_KEY,
            "raw_checksum": sha256_bytes(raw),
            "raw_bytes": len(raw),
            "raw_manifest_uri": f"s3://raw/{manifest_key}",
        },
    }
    runtime = CheckpointRuntime(
        FakeStore({("raw", RAW_KEY): raw, ("raw", manifest_key): manifest.to_bytes()}),
        {"raw_landed": checkpoint},
    )

    restored = runtime.extract(base_reference())

    assert restored["raw_key"] == RAW_KEY
    assert runtime.source_reads == 0


def test_interruption_after_staging_write_skips_transformation_when_evidence_is_valid():
    key = f"source={SOURCE}/logical_date={LOGICAL_DATE}/batch_id={BATCH_ID}/data/part-00000.parquet"
    content = b"verified-parquet-placeholder"
    payload = {
        "accepted_count": 2,
        "rejected_count": 0,
        "staging_keys": [key],
        "staging_objects": [
            {"key": key, "checksum_sha256": sha256_bytes(content), "bytes": len(content)}
        ],
        "rejected_uri": None,
    }
    runtime = CheckpointRuntime(
        FakeStore({("staging", key): content}),
        {"staging_written": {"position": 2, "payload": payload}},
        staging_rows=2,
    )

    restored = runtime.transform(base_reference())

    assert restored["staging_keys"] == [key]
    assert runtime.source_reads == 0


def test_recovery_command_requires_explicit_canonical_batch_and_mode():
    args = build_parser().parse_args(
        [
            "--batch-id",
            str(BATCH_ID),
            "--mode",
            "staging",
            "--operator",
            "on-call@example.test",
            "--reason",
            "schema mapping corrected",
        ]
    )
    assert args.batch_id == BATCH_ID
    assert args.mode == "staging"
    assert args.operator == "on-call@example.test"
    assert args.reason == "schema mapping corrected"


def test_recovery_command_rejects_missing_audit_context():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["--batch-id", str(BATCH_ID)])
