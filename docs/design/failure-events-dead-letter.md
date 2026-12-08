# Failure events and dead-letter handling

Airflow configures success, retry and terminal-failure callbacks for every batch task. Callbacks
append `task_succeeded`, `task_retrying` or `task_failed` rows to `operational_event`. The event key
is deterministic for DAG, run, task, try and event type, so a repeated callback is idempotent while
conflicting content is rejected. Context is deliberately compact: map index, operator type, source,
failure category and error type/message. Run and batch UUIDs are foreign-keyed when available.

Every event and rejected document uses a stable UUID trace derived from the batch UUID. Events
created before batch registration derive their trace from the event key. JSON logs contain the same
event name and compact context; recursive redaction removes authorization headers, cookies,
credentials, access/API keys, passwords, secrets, tokens, customer identifiers and notes. The
metadata repository repeats redaction at the persistence boundary.

## Rejected evidence

Permanently invalid transformation records are stored under:

```text
s3://rejected/source=<source>/logical_date=YYYY-MM-DD/batch_id=<batch-uuid>/
  rejected/reason=transformation/trace_id=<trace-uuid>/rejected-<digest>.jsonl
```

Quality-rule violations use `reason=data_quality` and `quality-<digest>.jsonl`. Each JSONL document
contains source, batch ID, trace ID, reason category, the actionable rule or field reasons, and
redacted source/canonical values. Content-derived names and immutable writes make reruns stable.

## Operator remediation

Replay is always explicit and requires batch UUID, mode, operator identity and reason:

```powershell
make recover-batch BATCH_ID=<uuid> RECOVERY_MODE=auto `
  OPERATOR_ID=on-call@example.test REMEDIATION_REASON="corrected source mapping"
```

Each attempt retains its original `recovery_event` and appends operational start plus success or
failure events. No prior audit row is overwritten. Replay validates retained outputs and resumes at
the selected safe boundary; it does not create a duplicate curated batch.

Unit tests cover callback context, terminal event identity, redaction, rejected-row traceability,
deterministic reruns and required remediation context. PostgreSQL integration tests cover migration,
append-only event conflicts, idempotent callback replay and redacted stored context.
