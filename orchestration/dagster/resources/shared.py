"""Adapters for the same PostgreSQL and MinIO services used by ingestion."""

import os
from io import BytesIO
from uuid import UUID

import psycopg
from dagster import InitResourceContext, resource
from psycopg import sql
from psycopg.rows import dict_row

from app.common.contracts.parquet import ORDER_SCHEMA
from app.common.metadata.repository import MetadataRepository
from app.common.storage.minio import MinioObjectStore
from app.publication.safe import PublishCounts, PublishRequest, SafeBatchPublisher
from orchestration.dagster.models import BatchRecord


class BatchMetadataStore:
    """Read one batch through a fresh, short-lived PostgreSQL connection."""

    def __init__(self, database_url: str, schema: str = "metadata") -> None:
        self.database_url = database_url
        self.schema = schema

    def get_batch(self, batch_id: UUID, dataset: str) -> BatchRecord:
        query = sql.SQL(
            """SELECT batch.id, source.name AS source, batch.logical_date,
                      batch.object_uri, batch.record_count, batch.created_at
               FROM {}.batch_manifest AS batch
               JOIN {}.source_config AS source ON source.id = batch.source_id
               WHERE batch.id = %s"""
        ).format(sql.Identifier(self.schema), sql.Identifier(self.schema))
        with (
            psycopg.connect(self.database_url, row_factory=dict_row) as connection,
            connection.cursor() as cursor,
        ):
            cursor.execute(query, (batch_id,))
            row = cursor.fetchone()
        if row is None:
            raise KeyError(f"batch not found: {batch_id}")
        if row["logical_date"] is None:
            raise ValueError(f"batch has no registered logical date: {batch_id}")
        return BatchRecord(
            batch_id=row["id"],
            dataset=dataset,
            source=row["source"],
            logical_date=row["logical_date"],
            object_uri=row["object_uri"],
            record_count=row["record_count"],
            created_at=row["created_at"],
        )

    def assert_publishable(self, batch_id: UUID, **kwargs):
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            return MetadataRepository(connection, self.schema).assert_publishable(
                batch_id, **kwargs
            )

    def commit_publication(self, batch_id: UUID, **kwargs):
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            return MetadataRepository(connection, self.schema).commit_publication(
                batch_id, **kwargs
            )


class BatchObjectStore:
    """Batch-level operations layered on the reusable byte-oriented MinIO client."""

    def __init__(self, store: MinioObjectStore) -> None:
        self.store = store

    def list(self, bucket: str, prefix: str) -> tuple[str, ...]:
        return self.store.list(bucket, prefix)

    def exists(self, bucket: str, key: str) -> bool:
        return self.store.exists(bucket, key)

    def parquet_row_count(self, bucket: str, keys: tuple[str, ...]) -> int:
        import pyarrow.parquet as pq

        return sum(
            pq.ParquetFile(BytesIO(self.store.download(bucket, key))).metadata.num_rows
            for key in keys
        )

    def schemas_valid(self, bucket: str, keys: tuple[str, ...]) -> bool:
        import pyarrow.parquet as pq

        return all(
            pq.ParquetFile(BytesIO(self.store.download(bucket, key))).schema_arrow.equals(
                ORDER_SCHEMA, check_metadata=True
            )
            for key in keys
        )

    def publish(
        self,
        metadata_store: BatchMetadataStore,
        artifact,
        *,
        required_rules: tuple[str, ...],
        validation_attempt: int,
    ):
        extracted = artifact.batch.record_count
        request = PublishRequest(
            batch_id=artifact.batch.batch_id,
            dataset=artifact.batch.dataset,
            source=artifact.batch.source,
            logical_date=artifact.batch.logical_date,
            staging_keys=artifact.object_keys,
            counts=PublishCounts(extracted, artifact.row_count, extracted - artifact.row_count),
            required_validation_rules=required_rules,
            validation_attempt=validation_attempt,
        )
        return SafeBatchPublisher(self.store, metadata_store).publish(request)


def _required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"{name} is required")
    return value


@resource
def dagster_metadata_store(_context: InitResourceContext) -> BatchMetadataStore:
    """Build the shared metadata resource without putting secrets in run config."""
    return BatchMetadataStore(
        _required_env("METADATA_DATABASE_URL"), os.getenv("METADATA_SCHEMA", "metadata")
    )


@resource
def dagster_object_store(_context: InitResourceContext) -> BatchObjectStore:
    """Build the shared MinIO resource from the process environment."""
    secure = os.getenv("MINIO_SECURE", "false").lower()
    if secure not in {"true", "false"}:
        raise ValueError("MINIO_SECURE must be true or false")
    store = MinioObjectStore.connect(
        _required_env("MINIO_ENDPOINT"),
        _required_env("MINIO_ACCESS_KEY"),
        _required_env("MINIO_SECRET_KEY"),
        secure=secure == "true",
    )
    return BatchObjectStore(store)
