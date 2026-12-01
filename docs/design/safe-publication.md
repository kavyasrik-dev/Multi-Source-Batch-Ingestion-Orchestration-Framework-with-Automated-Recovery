# Safe publication and reconciliation

Curated batches use manifest-last visibility. `SafeBatchPublisher` first confirms that every
required validation result exists and no blocking result failed. It then downloads the exact
staging objects, counts their Parquet rows, calculates SHA-256 checksums, and writes immutable
copies below a batch-scoped temporary prefix in the curated bucket. Every temporary object is
downloaded and checksum-verified before final keys are created.

Final objects remain invisible to consumers until the deterministic
`curated-manifest.v1.json` is present and the PostgreSQL batch status is `curated`. The manifest
contains extracted, accepted, rejected, staged and published counts plus each object's key,
checksum, byte count and row count. Publication requires:

- `extracted = accepted + rejected`;
- `accepted = staged`; and
- `staged = published`.

The metadata commit locks the batch, rechecks the required validation evidence, records the
manifest checksum and published count, saves the batch publication checkpoint, optionally
advances the incremental source watermark, and transitions the batch through `staged` to
`curated` in one database transaction. A metadata rollback therefore also rolls back checkpoint
and source-watermark advancement.

Retries reuse only byte-identical final objects and manifests. If an object write, checksum
verification, reconciliation, or metadata commit fails, objects newly created by that attempt are
removed and temporary objects are cleaned up. Pre-existing identical objects are retained so an
interrupted worker can be retried safely. Consumers must use both the final manifest and curated
metadata status as the batch visibility boundary; they must never enumerate temporary prefixes.

Migration `0006_safe_publication` adds the final curated manifest reference, checksum, published
row count and publication timestamp to `batch_manifest` with completeness and format constraints.
