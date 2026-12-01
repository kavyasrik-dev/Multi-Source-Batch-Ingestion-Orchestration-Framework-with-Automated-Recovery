"""Manifest-last, checksum-verified and compensating curated publication."""

import hashlib
import json
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import date
from io import BytesIO
from pathlib import PurePosixPath
from typing import Protocol
from uuid import UUID

from app.common.storage.minio import StoredObject, sha256_bytes
from app.common.storage.naming import DataZone, batch_prefix


class ReconciliationError(ValueError):
    """Input, transformation, staging, and publication counts do not reconcile."""


class PublicationCompensationError(RuntimeError):
    """Publication failed and one or more newly written objects could not be removed."""


class PublicationRepository(Protocol):
    def assert_publishable(
        self,
        batch_id: UUID,
        *,
        required_rules: tuple[str, ...],
        validation_attempt: int = 1,
    ) -> Mapping[str, object]: ...

    def commit_publication(self, batch_id: UUID, **kwargs) -> Mapping[str, object]: ...


class PublicationStore(Protocol):
    def download(self, bucket: str, key: str, *, expected_sha256: str | None = None) -> bytes: ...

    def exists(self, bucket: str, key: str) -> bool: ...

    def upload_if_absent(
        self, bucket: str, key: str, data: bytes, *, content_type: str
    ) -> StoredObject: ...

    def delete(self, bucket: str, key: str) -> None: ...


@dataclass(frozen=True, slots=True)
class PublishCounts:
    extracted: int
    accepted: int
    rejected: int

    def __post_init__(self) -> None:
        values = (self.extracted, self.accepted, self.rejected)
        if any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in values
        ):
            raise ValueError("publication counts must be nonnegative integers")
        if self.extracted != self.accepted + self.rejected:
            raise ReconciliationError("extracted must equal accepted plus rejected")


@dataclass(frozen=True, slots=True)
class PublishRequest:
    batch_id: UUID
    dataset: str
    source: str
    logical_date: date
    staging_keys: tuple[str, ...]
    counts: PublishCounts
    required_validation_rules: tuple[str, ...]
    validation_attempt: int = 1
    source_checkpoint: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if not self.staging_keys or len(set(self.staging_keys)) != len(self.staging_keys):
            raise ValueError("staging keys must be non-empty and unique")
        if not self.required_validation_rules:
            raise ValueError("at least one blocking validation rule is required")
        if self.validation_attempt < 1:
            raise ValueError("validation attempt must be positive")


@dataclass(frozen=True, slots=True)
class PublicationResult:
    manifest: StoredObject
    curated_objects: tuple[StoredObject, ...]
    published_row_count: int
    metadata_record: Mapping[str, object]


def _parquet_rows(payload: bytes) -> int:
    import pyarrow.parquet as pq

    return pq.ParquetFile(BytesIO(payload)).metadata.num_rows


class SafeBatchPublisher:
    """Publish a batch atomically from a consumer perspective using manifest-last visibility."""

    def __init__(
        self,
        store: PublicationStore,
        repository: PublicationRepository,
        *,
        row_counter: Callable[[bytes], int] = _parquet_rows,
    ) -> None:
        self.store = store
        self.repository = repository
        self.row_counter = row_counter

    def publish(self, request: PublishRequest) -> PublicationResult:
        """Verify, promote, write the final manifest, then atomically commit metadata."""
        self.repository.assert_publishable(
            request.batch_id,
            required_rules=request.required_validation_rules,
            validation_attempt=request.validation_attempt,
        )
        temporary_keys: list[str] = []
        created_final_keys: list[str] = []
        manifest_created = False
        manifest_key = (
            f"{batch_prefix(request.source, request.logical_date, request.batch_id)}"
            "/curated-manifest.v1.json"
        )
        try:
            prepared = self._prepare(request, temporary_keys)
            staged_rows = sum(item[3] for item in prepared)
            if staged_rows != request.counts.accepted:
                raise ReconciliationError("accepted rows must equal staged rows")
            curated = []
            for key, payload, digest, row_count in prepared:
                existed = self.store.exists(DataZone.CURATED.bucket, key)
                stored = self.store.upload_if_absent(
                    DataZone.CURATED.bucket,
                    key,
                    payload,
                    content_type="application/vnd.apache.parquet",
                )
                if not existed:
                    created_final_keys.append(key)
                self.store.download(DataZone.CURATED.bucket, key, expected_sha256=digest)
                curated.append((stored, row_count))
            published_rows = sum(row_count for _stored, row_count in curated)
            if staged_rows != published_rows:
                raise ReconciliationError("staged rows must equal published rows")
            manifest_payload = self._manifest_payload(request, curated, published_rows)
            manifest_existed = self.store.exists(DataZone.CURATED.bucket, manifest_key)
            manifest = self.store.upload_if_absent(
                DataZone.CURATED.bucket,
                manifest_key,
                manifest_payload,
                content_type="application/json",
            )
            manifest_created = not manifest_existed
            self.store.download(
                DataZone.CURATED.bucket,
                manifest_key,
                expected_sha256=manifest.checksum_sha256,
            )
            metadata = self.repository.commit_publication(
                request.batch_id,
                manifest_uri=manifest.uri,
                manifest_checksum_sha256=manifest.checksum_sha256,
                published_record_count=published_rows,
                required_rules=request.required_validation_rules,
                validation_attempt=request.validation_attempt,
                source_checkpoint=(
                    dict(request.source_checkpoint)
                    if request.source_checkpoint is not None
                    else None
                ),
            )
            return PublicationResult(
                manifest,
                tuple(stored for stored, _row_count in curated),
                published_rows,
                metadata,
            )
        except Exception as exc:
            failures = self._compensate(
                created_final_keys,
                manifest_key if manifest_created else None,
            )
            if failures:
                raise PublicationCompensationError(
                    f"publication failed and compensation left: {', '.join(failures)}"
                ) from exc
            raise
        finally:
            for key in temporary_keys:
                with suppress(Exception):
                    self.store.delete(DataZone.CURATED.bucket, key)

    def _prepare(
        self, request: PublishRequest, temporary_keys: list[str]
    ) -> list[tuple[str, bytes, str, int]]:
        prepared = []
        for key in request.staging_keys:
            payload = self.store.download(DataZone.STAGING.bucket, key)
            digest = sha256_bytes(payload)
            row_count = self.row_counter(payload)
            if row_count < 0:
                raise ReconciliationError("staged object row count cannot be negative")
            leaf = PurePosixPath(key).name
            key_digest = hashlib.sha256(key.encode()).hexdigest()[:16]
            temporary_key = f"_temporary/batch_id={request.batch_id}/{key_digest}/{leaf}"
            temporary_keys.append(temporary_key)
            self.store.upload_if_absent(
                DataZone.CURATED.bucket,
                temporary_key,
                payload,
                content_type="application/vnd.apache.parquet",
            )
            self.store.download(
                DataZone.CURATED.bucket,
                temporary_key,
                expected_sha256=digest,
            )
            prepared.append((key, payload, digest, row_count))
        return prepared

    @staticmethod
    def _manifest_payload(
        request: PublishRequest,
        curated: list[tuple[StoredObject, int]],
        published_rows: int,
    ) -> bytes:
        document = {
            "schema_version": 1,
            "dataset": request.dataset,
            "source": request.source,
            "batch_id": str(request.batch_id),
            "logical_date": request.logical_date.isoformat(),
            "counts": {
                "extracted": request.counts.extracted,
                "accepted": request.counts.accepted,
                "rejected": request.counts.rejected,
                "staged": published_rows,
                "published": published_rows,
            },
            "objects": [
                {
                    "key": stored.key,
                    "checksum_sha256": stored.checksum_sha256,
                    "bytes": stored.byte_count,
                    "rows": row_count,
                }
                for stored, row_count in curated
            ],
        }
        return json.dumps(document, sort_keys=True, separators=(",", ":")).encode()

    def _compensate(self, keys: list[str], manifest_key: str | None) -> list[str]:
        failures = []
        targets = [*keys, *((manifest_key,) if manifest_key else ())]
        for key in reversed(targets):
            try:
                self.store.delete(DataZone.CURATED.bucket, key)
            except Exception:
                failures.append(key)
        return failures
