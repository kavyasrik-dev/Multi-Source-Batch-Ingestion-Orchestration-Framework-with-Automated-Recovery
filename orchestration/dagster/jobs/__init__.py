"""Bounded jobs exposed for external orchestrators."""

from orchestration.dagster.jobs.batch import batch_asset_job

__all__ = ["batch_asset_job"]
