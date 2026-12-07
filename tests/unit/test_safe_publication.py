"""Safe publication reconciliation, idempotency, corruption, and compensation tests."""

from datetime import date
from uuid import UUID

import pytest

from app.common.storage.minio import (
    ChecksumMismatch,
    ObjectConflict,
    StoredObject,
    sha256_bytes,
)
from app.publication.safe import (
    PublishCounts,
    PublishRequest,
    ReconciliationError,
    SafeBatchPublisher,
)

BATCH_ID = UUID("12345678-1234-5678-9234-567812345678")
PREFIX = f"source=csv_orders/logical_date=2026-12-01/batch_id={BATCH_ID}/data"
KEYS = (f"{PREFIX}/part-00000.parquet", f"{PREFIX}/part-00001.parquet")


class FakeStore:
    def __init__(self) -> None:
        self.objects = {
            ("staging", KEYS[0]): b"rows:2",
            ("staging", KEYS[1]): b"rows:1",
        }
        self.fail_final_key = None
        self.corrupt_temporary_download = False
        self.hard_interrupt_key = None

    def download(self, bucket, key, *, expected_sha256=None):
        payload = self.objects[(bucket, key)]
        if self.corrupt_temporary_download and key.startswith("_temporary/"):
            payload += b"-corrupt"
        actual = sha256_bytes(payload)
        if expected_sha256 is not None and actual != expected_sha256:
            raise ChecksumMismatch(f"expected {expected_sha256}, downloaded {actual}")
        return payload

    def exists(self, bucket, key):
        return (bucket, key) in self.objects

    def upload_if_absent(self, bucket, key, data, *, content_type):
        if bucket == "curated" and key == self.hard_interrupt_key:
            raise HardInterrupt("worker terminated")
        if bucket == "curated" and key == self.fail_final_key:
            raise ConnectionError("interrupted publish")
        location = (bucket, key)
        if location in self.objects and self.objects[location] != data:
            raise ObjectConflict(key)
        self.objects.setdefault(location, data)
        return StoredObject(bucket, key, sha256_bytes(data), len(data), None)

    def delete(self, bucket, key):
        self.objects.pop((bucket, key), None)

    def curated_keys(self):
        return {key for bucket, key in self.objects if bucket == "curated"}


class HardInterrupt(BaseException):
    pass


class FakeRepository:
    def __init__(self) -> None:
        self.ready = True
        self.fail_commit = False
        self.commits = []

    def assert_publishable(self, batch_id, *, required_rules, validation_attempt=1):
        if not self.ready:
            raise ValueError("blocking validation failed")
        return {"id": batch_id, "status": "staged"}

    def commit_publication(self, batch_id, **kwargs):
        if self.fail_commit:
            raise RuntimeError("metadata transaction rolled back")
        self.commits.append((batch_id, kwargs))
        return {"id": batch_id, "status": "curated", **kwargs}


def request(*, counts=None):
    counts = counts or PublishCounts(4, 3, 1)
    return PublishRequest(
        batch_id=BATCH_ID,
        dataset="orders",
        source="csv_orders",
        logical_date=date(2026, 12, 1),
        staging_keys=KEYS,
        counts=counts,
        required_validation_rules=("schema", "required_fields", "uniqueness"),
    )


def rows(payload: bytes) -> int:
    return int(payload.decode().split(":", 1)[1])


def test_publish_reconciles_counts_writes_manifest_and_commits_metadata():
    store, repository = FakeStore(), FakeRepository()
    result = SafeBatchPublisher(store, repository, row_counter=rows).publish(request())

    assert result.published_row_count == 3
    assert result.manifest.key.endswith("curated-manifest.v1.json")
    assert set(KEYS) < store.curated_keys()
    assert not any(key.startswith("_temporary/") for key in store.curated_keys())
    assert repository.commits[0][1]["published_record_count"] == 3


def test_interrupted_publish_removes_partial_final_and_temporary_objects():
    store, repository = FakeStore(), FakeRepository()
    store.fail_final_key = KEYS[1]

    with pytest.raises(ConnectionError, match="interrupted"):
        SafeBatchPublisher(store, repository, row_counter=rows).publish(request())

    assert store.curated_keys() == set()
    assert repository.commits == []


def test_repeated_publish_is_idempotent_and_preserves_identical_outputs():
    store, repository = FakeStore(), FakeRepository()
    publisher = SafeBatchPublisher(store, repository, row_counter=rows)
    first = publisher.publish(request())
    first_objects = dict(store.objects)
    second = publisher.publish(request())

    assert first.manifest.checksum_sha256 == second.manifest.checksum_sha256
    assert store.objects == first_objects
    assert len(repository.commits) == 2


def test_hard_interruption_during_publication_resumes_without_duplicate_curated_output():
    store, repository = FakeStore(), FakeRepository()
    store.hard_interrupt_key = KEYS[1]
    publisher = SafeBatchPublisher(store, repository, row_counter=rows)

    with pytest.raises(HardInterrupt, match="worker terminated"):
        publisher.publish(request())
    assert store.curated_keys() == {KEYS[0]}

    store.hard_interrupt_key = None
    result = publisher.publish(request())

    assert result.published_row_count == 3
    assert store.curated_keys() == {*KEYS, result.manifest.key}
    assert not any(key.startswith("_temporary/") for key in store.curated_keys())
    assert len(repository.commits) == 1


def test_checksum_mismatch_prevents_final_output_and_metadata_commit():
    store, repository = FakeStore(), FakeRepository()
    store.corrupt_temporary_download = True

    with pytest.raises(ChecksumMismatch):
        SafeBatchPublisher(store, repository, row_counter=rows).publish(request())

    assert store.curated_keys() == set()
    assert repository.commits == []


def test_metadata_failure_compensates_manifest_and_new_curated_objects():
    store, repository = FakeStore(), FakeRepository()
    repository.fail_commit = True

    with pytest.raises(RuntimeError, match="metadata transaction rolled back"):
        SafeBatchPublisher(store, repository, row_counter=rows).publish(request())

    assert store.curated_keys() == set()


def test_reconciliation_and_blocking_validation_fail_before_publication():
    with pytest.raises(ReconciliationError, match="extracted"):
        PublishCounts(5, 3, 1)

    store, repository = FakeStore(), FakeRepository()
    repository.ready = False
    with pytest.raises(ValueError, match="blocking validation"):
        SafeBatchPublisher(store, repository, row_counter=rows).publish(request())
    assert store.curated_keys() == set()

    with pytest.raises(ReconciliationError, match="accepted rows"):
        SafeBatchPublisher(store, FakeRepository(), row_counter=rows).publish(
            request(counts=PublishCounts(4, 2, 2))
        )
