# Failure classification and retry policy

Every Airflow Python stage passes through one failure boundary. The boundary inspects the complete
exception cause chain, persists the task try, and either allows Airflow's bounded retry or raises an
explicit terminal failure. Unknown exceptions fail closed as permanent rather than being retried
blindly.

| Category | Examples | Airflow behavior |
| --- | --- | --- |
| `transient` | MinIO retry exhaustion, PostgreSQL connection loss, HTTP timeout/429/5xx exhaustion | Up to three total tries with exponential delay capped at 15 minutes |
| `permanent` | Invalid source configuration, schema/shape mismatch, malformed CSV/JSON, checksum conflict | No retry; task becomes terminal immediately |
| `data_quality` | Blocking quality gate, invalid canonical record, reconciliation or publishability failure | No retry; retained evidence remains available in MinIO/PostgreSQL |

All Python tasks have a 30-minute execution timeout. The isolated Dagster check has a 20-minute
timeout and no Airflow retry because its non-zero result represents a deterministic blocking check;
its underlying clients already use bounded transport retries.

Migration `0007_task_attempts` records DAG ID, DAG-run ID, task ID, try number, optional ingestion
run/batch IDs, outcome, category, exception type and a bounded message. The unique try identity makes
callback updates idempotent. When Airflow exhausts transient retries or receives a terminal failure,
the final callback changes the registered ingestion run from `running` to `failed`. Successful final
reconciliation remains the only path to `succeeded`.

## Failure injection verification

Unit tests inject the concrete MinIO, PostgreSQL and HTTP transient exception types. Each succeeds
on the third call and asserts exactly three calls plus delays of 2 and 4 seconds. Separate permanent
schema and data-quality injections assert one call, zero sleeps and terminal categorization. Run:

```powershell
python -m pytest tests/unit/test_failure_policy.py
```

Live service-level injection still requires the Docker stack. Stop or pause one dependency briefly,
trigger a batch, restore it before the third try, then query `metadata.task_attempt`. The first tries
must be `retrying/transient`, the recovered try `succeeded`, and `ingestion_run` must finish
`succeeded`. Leave a dependency unavailable through the third try to verify the final attempt and
ingestion run become `failed`.
