# Main batch ingestion DAG

`main_batch_ingestion` runs daily at 02:00 UTC with catchup disabled. One DAG run selects one
deterministically ordered batch from the enabled-source registry. An optional manual `source`
parameter narrows discovery to an exact source name. The DAG allows one active run and four active
tasks, has a two-hour run deadline, and applies bounded retries and per-task execution timeouts.
Only failures classified as transient are retried; permanent and data-quality failures are terminal.

The `batch_lifecycle` task group executes discovery, atomic run registration, extraction, immutable
raw landing and manifest registration, canonical transformation, PostgreSQL-backed validation,
isolated Dagster asset checks, safe curated publication, and final reconciliation. Pools bound source
and MinIO I/O (`ingestion_io`), metadata transactions (`metadata_db`), and Dagster containers
(`dagster_checks`). `airflow-init` creates or updates these pools idempotently.

TaskFlow XCom contains only JSON-safe identifiers, counts, checksums, and object keys. Extracted
records are serialized into an immutable raw-zone object; canonical rows remain in staging Parquet;
rejections and curated data also remain in MinIO. The Dagster Docker task receives only the dataset
and metadata batch UUID and runs `batch_check_job` via `--check-only`. Publication remains a later,
separate Airflow task so a failed asset check cannot expose curated output.

## Local configuration

Set `SOURCE_REGISTRY_CONFIG` to the JSON runtime overrides accepted by `RegistryConfig` and
`ORDER_MAPPINGS` to a JSON object keyed by source name. Each mapping contains the `OrderMapping`
field names and conversion settings, excluding `source_system`, which is set from the source name.
Keep connector credentials outside these JSON values; use environment variables or secret
references. PostgreSQL sources additionally require `POSTGRES_SOURCE_DATABASE_URL`.

## Happy-path verification

Start the infrastructure and Airflow, ensure metadata migrations and at least one enabled source are
present, unpause `main_batch_ingestion`, and trigger it with `dataset=orders`. After success, verify:

1. Every task is successful and the final task returns the stable run and batch UUIDs.
2. The raw object and manifest, staging Parquet, and curated manifest/objects exist in MinIO.
3. `ingestion_run.status` is `succeeded` and `batch_manifest.status` is `curated`.
4. Required validation rows passed and `record_count = accepted + rejected` while
   `accepted = published_record_count`.

The runtime deliberately fails finalization if any count or persisted state does not reconcile.
Task-try evidence and terminal run behavior are defined in
[failure classification and retry policy](failure-policy.md).
Durable output checkpoints and explicit batch replay are defined in
[checkpointing and restart-safe recovery](restart-safe-recovery.md).
