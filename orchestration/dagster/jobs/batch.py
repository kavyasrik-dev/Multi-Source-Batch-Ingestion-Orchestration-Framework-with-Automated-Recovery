"""One externally invoked job; scheduling belongs to Airflow."""

from dagster import AssetSelection, define_asset_job

batch_asset_job = define_asset_job(
    "batch_asset_job",
    selection=AssetSelection.assets("landed_batch", "normalized_dataset", "curated_dataset"),
    description="Materialize and check exactly one dataset/batch pair.",
)

batch_check_job = define_asset_job(
    "batch_check_job",
    selection=AssetSelection.assets("landed_batch", "normalized_dataset"),
    description="Materialize landed and normalized evidence and run their blocking checks.",
)
