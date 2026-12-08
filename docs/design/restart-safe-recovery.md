# Checkpointing and restart-safe recovery

Each registered batch owns durable PostgreSQL checkpoints at safe boundaries:

| Step | Durable evidence | Recovery behavior |
| --- | --- | --- |
| `raw_landed` | Raw object key, SHA-256, byte count and manifest URI | Verify raw bytes and manifest, then avoid the mutable source |
| `staging_written` | Accepted/rejected counts plus every Parquet key, SHA-256 and byte count | Verify every object and reconciled Parquet row count, then skip transformation |
| `validated` | Required rule names and validation attempt | Recheck persisted passing validation rows, then skip deterministic validation |
| `publish` | Curated manifest URI/checksum and published count | Recheck batch state, manifest and every curated object before skipping publication |
| `finalized` | Final identifiers, counts, manifest URI and successful status | Return the identical terminal result |

`MetadataRepository.complete_step` inserts evidence once and accepts only an identical repeat. It
does not weaken the existing strictly advancing cursor checkpoint API. A mismatched repeated
completion raises `StaleCheckpoint`, preventing corrupt or stale evidence from being treated as
finished work.

If raw manifest registration committed but the worker stopped before saving `raw_landed`, recovery
reconstructs that checkpoint from the immutable manifest columns in `batch_manifest`. If staging
objects were written before their checkpoint, transformation reruns from retained raw bytes and the
deterministic object writer reuses identical Parquet objects. It never needs to reread the source.

Publication remains manifest-last. A normal exception compensates new curated objects. A hard
termination may leave an identical partial final object, but retry uses deterministic keys and
`upload_if_absent`, verifies checksums, writes one manifest, and commits metadata once. Consumers
still see a batch only when both its final manifest and PostgreSQL `curated` state exist.

## Explicit recovery command

Run recovery only with an explicit metadata batch UUID:

```powershell
make recover-batch BATCH_ID=12345678-1234-5678-9234-567812345678 RECOVERY_MODE=auto `
  OPERATOR_ID=on-call@example.test REMEDIATION_REASON="corrected source mapping"
```

Explicit recovery requires a durable raw landing boundary; a failure before raw registration has no
immutable replay input and must be handled as a new discovery run.

The equivalent container command is:

```powershell
docker compose --env-file .env -f infrastructure/docker/compose.yaml --profile airflow `
  exec airflow-scheduler python -m app.recovery.cli `
  --batch-id 12345678-1234-5678-9234-567812345678 --mode auto `
  --operator on-call@example.test --reason "corrected source mapping"
```

Modes are:

- `auto`: select the earliest available verified checkpoint, with raw landing as the minimum safe
  explicit-recovery boundary.
- `raw`: require retained raw evidence and replay/verify downstream work.
- `staging`: require verified staging evidence and resume with validation.
- `publish`: require verified staging and validation evidence and resume with publication.

Each invocation requires operator identity and a remediation reason, creates a numbered
`recovery_event`, and appends `recovery_started` plus a terminal `recovery_succeeded` or
`recovery_failed` operational event. Earlier attempts remain immutable. A failed ingestion run is
changed back to `running`, and both recovery and ingestion terminal states become explicit. The
command emits only a compact JSON result.

## Verification

Unit tests interrupt after raw landing and staging completion and assert that the source adapter is
not called. A hard interruption during the second curated object leaves one partial deterministic
object; retry produces exactly the expected curated keys and one metadata commit. PostgreSQL
integration tests verify identical checkpoint completion, conflicting evidence rejection, recovery
lookup and atomic attempt allocation.
