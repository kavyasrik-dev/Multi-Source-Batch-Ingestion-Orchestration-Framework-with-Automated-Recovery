"""Local tests for successful and blocking-check asset executions."""

from datetime import UTC, date, datetime
from types import SimpleNamespace
from uuid import UUID

from dagster import Definitions, ResourceDefinition

from orchestration.dagster.assets import ASSET_CHECKS, ASSETS
from orchestration.dagster.definitions import batch_selection
from orchestration.dagster.jobs import batch_asset_job
from orchestration.dagster.models import BatchRecord

BATCH_ID = UUID("12345678-1234-5678-9234-567812345678")
KEY = (
    "source=csv_orders/logical_date=2026-11-30/"
    "batch_id=12345678-1234-5678-9234-567812345678/data/part-00000.parquet"
)


class FakeMetadataStore:
    def get_batch(self, batch_id: UUID, dataset: str) -> BatchRecord:
        assert batch_id == BATCH_ID
        return BatchRecord(
            batch_id,
            dataset,
            "csv_orders",
            date(2026, 11, 30),
            f"s3://raw/{KEY}",
            3,
            datetime.now(UTC),
        )


class FakeObjectStore:
    def __init__(self, *, schema_valid: bool = True) -> None:
        self.schema_valid = schema_valid
        self.curated: set[str] = set()

    def exists(self, bucket: str, key: str) -> bool:
        return bucket == "raw" and key == KEY

    def list(self, bucket: str, prefix: str) -> tuple[str, ...]:
        return (KEY,) if bucket in {"raw", "staging"} and KEY.startswith(prefix) else ()

    def parquet_row_count(self, bucket: str, keys: tuple[str, ...]) -> int:
        if bucket == "curated":
            assert set(keys) <= self.curated
        return 3 if keys else 0

    def schemas_valid(self, bucket: str, keys: tuple[str, ...]) -> bool:
        return bucket == "staging" and bool(keys) and self.schema_valid

    def publish(self, metadata_store, artifact, *, required_rules, validation_attempt):
        assert required_rules == ("schema", "required_fields")
        assert validation_attempt == 1
        self.curated.update(artifact.object_keys)
        return SimpleNamespace(
            curated_objects=tuple(SimpleNamespace(key=key) for key in artifact.object_keys),
            published_row_count=artifact.row_count,
        )


def _execute(store: FakeObjectStore):
    definitions = Definitions(
        assets=ASSETS,
        asset_checks=ASSET_CHECKS,
        jobs=[batch_asset_job],
        resources={
            "batch_selection": batch_selection,
            "metadata_store": ResourceDefinition.hardcoded_resource(FakeMetadataStore()),
            "object_store": ResourceDefinition.hardcoded_resource(store),
        },
    )
    return definitions.resolve_job_def("batch_asset_job").execute_in_process(
        run_config={
            "resources": {
                "batch_selection": {
                    "config": {
                        "dataset": "orders",
                        "batch_id": str(BATCH_ID),
                        "freshness_hours": 24.0,
                        "validation_rules": ["schema", "required_fields"],
                        "validation_attempt": 1,
                    }
                }
            }
        },
        raise_on_error=False,
    )


def test_asset_graph_and_checks_succeed() -> None:
    store = FakeObjectStore()
    assert _execute(store).success
    assert store.curated == {KEY}


def test_failing_schema_check_is_a_non_success_result() -> None:
    store = FakeObjectStore(schema_valid=False)
    result = _execute(store)
    assert not result.success
    evaluations = result.get_asset_check_evaluations()
    assert any(
        evaluation.check_name == "normalized_schema_validity" and not evaluation.passed
        for evaluation in evaluations
    )
    assert store.curated == set()
