"""Dagster code location with no schedules or sensors."""

from dagster import Definitions, resource

from orchestration.dagster.assets import ASSET_CHECKS, ASSETS
from orchestration.dagster.jobs import batch_asset_job, batch_check_job
from orchestration.dagster.resources import dagster_metadata_store, dagster_object_store


@resource(
    config_schema={
        "dataset": str,
        "batch_id": str,
        "freshness_hours": float,
        "validation_rules": [str],
        "validation_attempt": int,
    }
)
def batch_selection(context):
    """Safe non-secret run selection supplied by Airflow or the CLI."""
    return dict(context.resource_config)


defs = Definitions(
    assets=ASSETS,
    asset_checks=ASSET_CHECKS,
    jobs=[batch_asset_job, batch_check_job],
    resources={
        "batch_selection": batch_selection,
        "metadata_store": dagster_metadata_store,
        "object_store": dagster_object_store,
    },
)
