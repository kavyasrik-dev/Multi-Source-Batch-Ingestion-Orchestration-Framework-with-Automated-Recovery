# Dagster batch assets

Dagster runs in an isolated Python 3.12 environment. Its pinned dependency is in
`orchestration/dagster/requirements.txt`; Dagster is intentionally absent from the root project
dependencies and from the future Airflow environment. The supplied Dockerfile is an equivalent
isolated runtime option.

## Asset graph and checks

The bounded graph is `landed_batch -> normalized_dataset -> curated_dataset`. It uses the shared
PostgreSQL metadata schema and raw, staging and curated MinIO buckets. Blocking checks require
non-empty outputs, canonical orders v1 schema, row-count reconciliation, and fresh timezone-aware
batch metadata. A failed blocking check makes the run non-successful and prevents downstream work.

No Dagster schedule or sensor is defined. Airflow owns timing and invokes one bounded batch.

## Isolated local environment

```powershell
py -3.12 -m venv .venv-dagster
.venv-dagster\Scripts\python.exe -m pip install -r orchestration\dagster\requirements-test.txt
.venv-dagster\Scripts\python.exe -m pytest orchestration\dagster\tests
```

Provide the same `METADATA_DATABASE_URL`, optional `METADATA_SCHEMA`, `MINIO_ENDPOINT`,
`MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, and `MINIO_SECURE` values used by the application. Secrets
remain in the untracked `.env`; run config contains only dataset, batch ID, validation rule names,
validation attempt and freshness threshold.

```powershell
.venv-dagster\Scripts\python.exe -m orchestration.dagster.cli `
  --dataset orders `
  --batch-id 12345678-1234-5678-9234-567812345678 `
  --validation-rule schema `
  --validation-rule required_fields
```

The process exits zero only when materialization and all blocking checks succeed.
