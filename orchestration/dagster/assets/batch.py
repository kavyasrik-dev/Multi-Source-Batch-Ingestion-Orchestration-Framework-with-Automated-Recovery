"""Explicit landed -> normalized -> curated asset graph and quality checks."""

from datetime import UTC, datetime
from urllib.parse import urlparse
from uuid import UUID

from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    MetadataValue,
    asset,
    asset_check,
)

from app.common.storage.naming import batch_prefix
from orchestration.dagster.models import BatchArtifact


def _selection(context: AssetExecutionContext) -> tuple[str, UUID, float]:
    configured = context.resources.batch_selection
    return configured["dataset"], UUID(configured["batch_id"]), configured["freshness_hours"]


def _metadata(artifact: BatchArtifact) -> dict:
    return {
        "dataset": artifact.batch.dataset,
        "batch_id": str(artifact.batch.batch_id),
        "source": artifact.batch.source,
        "zone": artifact.zone,
        "object_count": len(artifact.object_keys),
        "row_count": artifact.row_count,
        "upstream_row_count": artifact.upstream_row_count,
        "logical_date": artifact.batch.logical_date.isoformat(),
        "observed_at": datetime.now(UTC).isoformat(),
    }


@asset(required_resource_keys={"batch_selection", "metadata_store", "object_store"})
def landed_batch(context: AssetExecutionContext) -> BatchArtifact:
    """Resolve one immutable raw object registered in PostgreSQL."""
    dataset, batch_id, _freshness_hours = _selection(context)
    if dataset != "orders":
        raise ValueError(f"unsupported canonical dataset: {dataset}")
    batch = context.resources.metadata_store.get_batch(batch_id, dataset)
    parsed = urlparse(batch.object_uri)
    keys: tuple[str, ...] = ()
    if parsed.scheme == "s3" and parsed.netloc == "raw" and parsed.path.lstrip("/"):
        candidate = parsed.path.lstrip("/")
        if context.resources.object_store.exists("raw", candidate):
            keys = (candidate,)
    if not keys:
        prefix = f"{batch_prefix(batch.source, batch.logical_date, batch.batch_id)}/data/"
        keys = context.resources.object_store.list("raw", prefix)
    artifact = BatchArtifact(batch, "raw", keys, batch.record_count, batch.record_count)
    context.add_output_metadata(_metadata(artifact))
    return artifact


@asset(required_resource_keys={"object_store"})
def normalized_dataset(
    context: AssetExecutionContext, landed_batch: BatchArtifact
) -> BatchArtifact:
    """Read canonical staging Parquet created from the landed batch."""
    batch = landed_batch.batch
    prefix = f"{batch_prefix(batch.source, batch.logical_date, batch.batch_id)}/data/"
    keys = context.resources.object_store.list("staging", prefix)
    row_count = context.resources.object_store.parquet_row_count("staging", keys)
    artifact = BatchArtifact(batch, "staging", keys, row_count, landed_batch.row_count)
    context.add_output_metadata(_metadata(artifact))
    return artifact


@asset(required_resource_keys={"batch_selection", "metadata_store", "object_store"})
def curated_dataset(
    context: AssetExecutionContext, normalized_dataset: BatchArtifact
) -> BatchArtifact:
    """Idempotently promote validated staging Parquet into the curated zone."""
    selection = context.resources.batch_selection
    result = context.resources.object_store.publish(
        context.resources.metadata_store,
        normalized_dataset,
        required_rules=tuple(selection["validation_rules"]),
        validation_attempt=selection["validation_attempt"],
    )
    keys = tuple(item.key for item in result.curated_objects)
    row_count = result.published_row_count
    artifact = BatchArtifact(
        normalized_dataset.batch,
        "curated",
        keys,
        row_count,
        normalized_dataset.row_count,
    )
    context.add_output_metadata(_metadata(artifact))
    return artifact


@asset_check(asset=landed_batch, blocking=True)
def landed_batch_non_empty(landed_batch: BatchArtifact) -> AssetCheckResult:
    return AssetCheckResult(
        passed=landed_batch.non_empty,
        metadata={
            "object_count": len(landed_batch.object_keys),
            "row_count": landed_batch.row_count,
        },
    )


@asset_check(asset=landed_batch, required_resource_keys={"batch_selection"}, blocking=True)
def landed_batch_freshness(context, landed_batch: BatchArtifact) -> AssetCheckResult:
    """Require timezone-aware metadata no older than the configured bounded threshold."""
    created_at = landed_batch.batch.created_at
    if created_at.tzinfo is None or created_at.utcoffset() is None:
        return AssetCheckResult(passed=False, metadata={"reason": "created_at is timezone-naive"})
    age_seconds = (datetime.now(UTC) - created_at.astimezone(UTC)).total_seconds()
    age_hours = max(0.0, age_seconds / 3600)
    limit = context.resources.batch_selection["freshness_hours"]
    return AssetCheckResult(
        passed=age_hours <= limit,
        metadata={
            "age_hours": age_hours,
            "maximum_age_hours": limit,
            "created_at": MetadataValue.timestamp(created_at.timestamp()),
        },
    )


@asset_check(asset=normalized_dataset, required_resource_keys={"object_store"}, blocking=True)
def normalized_schema_validity(context, normalized_dataset: BatchArtifact) -> AssetCheckResult:
    passed = bool(normalized_dataset.object_keys) and context.resources.object_store.schemas_valid(
        "staging", normalized_dataset.object_keys
    )
    return AssetCheckResult(passed=passed, metadata={"schema": "canonical-orders-v1"})


@asset_check(asset=normalized_dataset, blocking=True)
def normalized_non_empty(normalized_dataset: BatchArtifact) -> AssetCheckResult:
    return AssetCheckResult(
        passed=normalized_dataset.non_empty,
        metadata={"row_count": normalized_dataset.row_count},
    )


@asset_check(asset=normalized_dataset, blocking=True)
def normalized_row_count(normalized_dataset: BatchArtifact) -> AssetCheckResult:
    return AssetCheckResult(
        passed=normalized_dataset.row_count == normalized_dataset.upstream_row_count,
        metadata={
            "expected_rows": normalized_dataset.upstream_row_count,
            "actual_rows": normalized_dataset.row_count,
        },
    )


@asset_check(asset=curated_dataset, blocking=True)
def curated_non_empty(curated_dataset: BatchArtifact) -> AssetCheckResult:
    return AssetCheckResult(
        passed=curated_dataset.non_empty,
        metadata={"row_count": curated_dataset.row_count},
    )


@asset_check(asset=curated_dataset, blocking=True)
def curated_row_count(curated_dataset: BatchArtifact) -> AssetCheckResult:
    return AssetCheckResult(
        passed=curated_dataset.row_count == curated_dataset.upstream_row_count,
        metadata={
            "expected_rows": curated_dataset.upstream_row_count,
            "actual_rows": curated_dataset.row_count,
        },
    )


ASSETS = [landed_batch, normalized_dataset, curated_dataset]
ASSET_CHECKS = [
    landed_batch_non_empty,
    landed_batch_freshness,
    normalized_schema_validity,
    normalized_non_empty,
    normalized_row_count,
    curated_non_empty,
    curated_row_count,
]
