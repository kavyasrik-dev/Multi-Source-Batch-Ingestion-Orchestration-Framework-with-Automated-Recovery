"""Concrete, restart-safe stage runtime used by the Airflow ingestion DAG.

Only compact identifiers and object references cross task boundaries. Extracted rows,
canonical Parquet, rejected rows, and manifests remain in MinIO.
"""

import json
import os
from datetime import UTC, date, datetime
from decimal import Decimal
from io import BytesIO
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

import psycopg
import pyarrow.parquet as pq

from app.common.contracts.orders import OrderRecord, parse_order
from app.common.metadata.repository import MetadataRepository
from app.common.observability import batch_trace_id
from app.common.storage.manifest import BatchManifest, ManifestRegistrar
from app.common.storage.minio import MinioObjectStore
from app.common.storage.naming import DataZone, data_object_key
from app.connectors.base import ExtractedBatch, SourceMetadata, SourceObject, SourceRecord
from app.ingestion.registry import DefaultAdapterFactory, RegistryConfig, SourceRegistry
from app.publication.safe import PublishCounts, PublishRequest, SafeBatchPublisher
from app.recovery.policy import DataQualityFailure, classify_failure
from app.transformation.orders import OrderMapping, OrderTransformer
from app.transformation.pipeline import TransformationPipeline
from app.transformation.publication import MinioParquetPublisher
from app.validation.gate import QualityCheck, QualityGate, RuleThresholds
from app.validation.rules import RequiredFieldsRule, SchemaTypesRule, UniquenessRule


class AirflowBatchRuntime:
    """Execute idempotent stages against shared PostgreSQL and MinIO services."""

    def __init__(
        self,
        database_url: str,
        schema: str,
        store: MinioObjectStore,
        registry_config: RegistryConfig,
        order_mappings: dict[str, OrderMapping],
        required_rules: tuple[str, ...],
    ) -> None:
        self.database_url = database_url
        self.schema = schema
        self.store = store
        self.registry_config = registry_config
        self.order_mappings = order_mappings
        self.required_rules = required_rules

    @classmethod
    def from_environment(cls) -> "AirflowBatchRuntime":
        database_url = _required_env("METADATA_DATABASE_URL")
        secure = os.getenv("MINIO_SECURE", "false").lower()
        if secure not in {"true", "false"}:
            raise ValueError("MINIO_SECURE must be true or false")
        store = MinioObjectStore.connect(
            _required_env("MINIO_ENDPOINT"),
            _required_env("MINIO_ACCESS_KEY"),
            _required_env("MINIO_SECRET_KEY"),
            secure=secure == "true",
        )
        registry = RegistryConfig.from_mapping(_json_env("SOURCE_REGISTRY_CONFIG", {}))
        raw_mappings = _json_env("ORDER_MAPPINGS", {})
        if not isinstance(raw_mappings, dict):
            raise ValueError("ORDER_MAPPINGS must be a JSON object keyed by source name")
        mappings = {name: _order_mapping(name, value) for name, value in raw_mappings.items()}
        rules = tuple(
            dict.fromkeys(
                item.strip()
                for item in os.getenv(
                    "DAGSTER_VALIDATION_RULES", "batch_non_empty,schema,required_fields"
                ).split(",")
                if item.strip()
            )
        )
        if not rules:
            raise ValueError("DAGSTER_VALIDATION_RULES must contain at least one rule")
        return cls(
            database_url,
            os.getenv("METADATA_SCHEMA", "metadata"),
            store,
            registry,
            mappings,
            rules,
        )

    def _repository(self, connection: psycopg.Connection) -> MetadataRepository:
        return MetadataRepository(connection, self.schema)

    def _registry(self, connection: psycopg.Connection) -> SourceRegistry:
        repository = self._repository(connection)
        factory = DefaultAdapterFactory(
            repository,
            object_store=self.store,
            postgres_connection_factory=lambda: psycopg.connect(
                _required_env("POSTGRES_SOURCE_DATABASE_URL")
            ),
        )
        return SourceRegistry(repository, self.registry_config, factory)

    def _find(self, logical_batch_key: str) -> Any:
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            matches = [
                item
                for item in self._registry(connection).discover()
                if item.logical_batch_key == logical_batch_key
            ]
        if len(matches) != 1:
            raise LookupError(
                f"expected one discovered batch for {logical_batch_key}, got {len(matches)}"
            )
        return matches[0]

    def discover(
        self, *, dataset: str, source: str | None, logical_date: datetime
    ) -> dict[str, object]:
        if dataset != "orders":
            raise ValueError("only the canonical orders dataset is supported")
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            discovered = self._registry(connection).discover()
        candidates = [item for item in discovered if source is None or item.source.name == source]
        if not candidates:
            raise LookupError("no undiscovered enabled-source batch matched this run")
        selected = candidates[0]
        return {
            "dataset": dataset,
            "source": selected.source.name,
            "logical_batch_key": selected.logical_batch_key,
            "adapter_batch_id": str(selected.extracted.batch_id),
            "record_count": len(selected.extracted.records),
            "source_locator": selected.object_uri,
            "logical_date": logical_date.astimezone(UTC).date().isoformat(),
        }

    def register(self, reference: dict[str, object]) -> dict[str, object]:
        discovered = self._find(_text(reference, "logical_batch_key"))
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            registration = self._registry(connection).register(discovered)
            if registration.created:
                run = registration.run
                batch = registration.batch
                if run is None or batch is None:
                    raise RuntimeError("created registration did not return run and batch records")
                repository.transition("ingestion_run", run["id"], "created", "running")
            else:
                batch = repository.get_registered_batch(
                    discovered.source.source_id, discovered.logical_batch_key
                )
                if batch is None or batch["run_status"] not in {
                    "created",
                    "running",
                    "failed",
                    "succeeded",
                }:
                    raise RuntimeError("logical batch belongs to a non-resumable run")
                run = {"id": batch["run_id"], "status": batch["run_status"]}
                if run["status"] == "created":
                    repository.transition("ingestion_run", run["id"], "created", "running")
                elif run["status"] == "failed":
                    repository.transition("ingestion_run", run["id"], "failed", "running")
        return {
            **reference,
            "run_id": str(run["id"]),
            "batch_id": str(batch["id"]),
        }

    def extract(self, reference: dict[str, object]) -> dict[str, object]:
        restored = self._restore_raw(reference)
        if restored is not None:
            return restored
        discovered = self._find(_text(reference, "logical_batch_key"))
        batch_id = UUID(_text(reference, "batch_id"))
        logical_date = date.fromisoformat(_text(reference, "logical_date"))
        payload = _serialize_extracted(discovered.extracted)
        key = data_object_key(
            _text(reference, "source"), logical_date, batch_id, "extracted.v1.json"
        )
        stored = self.store.upload_if_absent(
            DataZone.RAW.bucket, key, payload, content_type="application/json"
        )
        return {
            **reference,
            "raw_key": stored.key,
            "raw_checksum": stored.checksum_sha256,
            "raw_bytes": stored.byte_count,
        }

    def land(self, reference: dict[str, object]) -> dict[str, object]:
        restored = self._restore_raw(reference)
        if restored is not None:
            return restored
        batch_id = UUID(_text(reference, "batch_id"))
        manifest = BatchManifest(
            source=_text(reference, "source"),
            batch_id=batch_id,
            logical_date=date.fromisoformat(_text(reference, "logical_date")),
            object_key=_text(reference, "raw_key"),
            checksum_sha256=_text(reference, "raw_checksum"),
            byte_count=_integer(reference, "raw_bytes"),
            record_count=_integer(reference, "record_count"),
        )
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            repository.bind_landed_object(
                batch_id,
                expected_object_uri=_text(reference, "source_locator"),
                landed_object_uri=f"s3://{DataZone.RAW.bucket}/{manifest.object_key}",
            )
            registrar = ManifestRegistrar(self.store, repository)
            registered = registrar.register(manifest)
            completed = {
                "raw_key": manifest.object_key,
                "raw_checksum": manifest.checksum_sha256,
                "raw_bytes": manifest.byte_count,
                "raw_manifest_uri": registered.manifest_object.uri,
            }
            repository.complete_step(batch_id, "raw_landed", manifest.record_count, completed)
        return {**reference, **completed}

    def transform(self, reference: dict[str, object]) -> dict[str, object]:
        restored = self._restore_staging(reference)
        if restored is not None:
            return restored
        source = _text(reference, "source")
        try:
            mapping = self.order_mappings[source]
        except KeyError as exc:
            raise ValueError(f"ORDER_MAPPINGS has no mapping for source {source!r}") from exc
        payload = self.store.download(
            DataZone.RAW.bucket,
            _text(reference, "raw_key"),
            expected_sha256=_text(reference, "raw_checksum"),
        )
        extracted = _deserialize_extracted(payload)
        extracted = ExtractedBatch(
            UUID(_text(reference, "batch_id")),
            extracted.source,
            extracted.source_metadata,
            extracted.start_record,
            extracted.records,
        )
        result = TransformationPipeline(
            OrderTransformer(mapping), self.store, MinioParquetPublisher(self.store)
        ).process(
            extracted,
            source=source,
            ingested_at=datetime.combine(
                date.fromisoformat(_text(reference, "logical_date")),
                datetime.min.time(),
                tzinfo=UTC,
            ),
        )
        if not result.staging_objects:
            raise DataQualityFailure("transformation produced no staging objects")
        completed = {
            "accepted_count": result.accepted_count,
            "rejected_count": result.rejected_count,
            "staging_keys": [item.key for item in result.staging_objects],
            "staging_objects": [
                {
                    "key": item.key,
                    "checksum_sha256": item.checksum_sha256,
                    "bytes": item.byte_count,
                }
                for item in result.staging_objects
            ],
            "rejected_uri": result.rejected_object.uri if result.rejected_object else None,
        }
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            self._repository(connection).complete_step(
                UUID(_text(reference, "batch_id")),
                "staging_written",
                result.accepted_count,
                completed,
            )
        return {**reference, **completed}

    def validate(self, reference: dict[str, object]) -> dict[str, object]:
        restored = self._restore_validation(reference)
        if restored is not None:
            return restored
        records = self._staging_records(reference)
        checks = (
            QualityCheck(
                "schema",
                SchemaTypesRule(
                    {
                        "schema_version": int,
                        "order_id": str,
                        "customer_id": str,
                        "order_timestamp": datetime,
                        "amount": Decimal,
                        "currency": str,
                        "source_system": str,
                        "ingested_at": datetime,
                        "batch_id": str,
                    }
                ),
            ),
            QualityCheck(
                "required_fields",
                RequiredFieldsRule(("order_id", "customer_id", "order_timestamp", "amount")),
            ),
            QualityCheck(
                "unique_order_id",
                UniquenessRule(("order_id",)),
                RuleThresholds(warning_at=1, blocking_at=None),
            ),
        )
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            gate = QualityGate(checks, self._repository(connection), self.store)
            report = gate.validate_and_persist(
                records,
                metadata_batch_id=UUID(_text(reference, "batch_id")),
                source=_text(reference, "source"),
                ingest_date=date.fromisoformat(_text(reference, "logical_date")),
                output_batch_id=UUID(_text(reference, "batch_id")),
                existing_rejected_uris=(
                    (_text(reference, "rejected_uri"),) if reference.get("rejected_uri") else ()
                ),
            )
        if report.blocking_failed:
            raise DataQualityFailure("blocking data-quality validation failed")
        completed = {"validation_rules": list(self.required_rules), "validation_attempt": 1}
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            self._repository(connection).complete_step(
                UUID(_text(reference, "batch_id")),
                "validated",
                len(records),
                completed,
            )
        return {**reference, **completed}

    def publish(self, reference: dict[str, object]) -> dict[str, object]:
        restored = self._restore_publication(reference)
        if restored is not None:
            return restored
        request = PublishRequest(
            batch_id=UUID(_text(reference, "batch_id")),
            dataset=_text(reference, "dataset"),
            source=_text(reference, "source"),
            logical_date=date.fromisoformat(_text(reference, "logical_date")),
            staging_keys=tuple(_strings(reference, "staging_keys")),
            counts=PublishCounts(
                _integer(reference, "record_count"),
                _integer(reference, "accepted_count"),
                _integer(reference, "rejected_count"),
            ),
            required_validation_rules=self.required_rules,
        )
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            result = SafeBatchPublisher(self.store, self._repository(connection)).publish(request)
        return {
            **reference,
            "curated_manifest_uri": result.manifest.uri,
            "published_count": result.published_row_count,
            "curated_keys": [item.key for item in result.curated_objects],
        }

    def finalize(self, reference: dict[str, object]) -> dict[str, object]:
        restored = self._restore_finalization(reference)
        if restored is not None:
            return restored
        extracted = _integer(reference, "record_count")
        accepted = _integer(reference, "accepted_count")
        rejected = _integer(reference, "rejected_count")
        published = _integer(reference, "published_count")
        if extracted != accepted + rejected or accepted != published:
            raise DataQualityFailure("final reconciliation failed")
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            batch = repository.get("batch_manifest", UUID(_text(reference, "batch_id")))
            if batch is None or batch["status"] != "curated":
                raise ValueError("published batch metadata is not curated")
            run_id = UUID(_text(reference, "run_id"))
            run = repository.get("ingestion_run", run_id)
            if run is None or run["status"] not in {"running", "succeeded"}:
                raise ValueError("ingestion run is not finalizable")
            if run["status"] == "running":
                repository.transition("ingestion_run", run_id, "running", "succeeded")
        completed = {
            "dataset": _text(reference, "dataset"),
            "source": _text(reference, "source"),
            "run_id": _text(reference, "run_id"),
            "batch_id": _text(reference, "batch_id"),
            "status": "succeeded",
            "record_count": extracted,
            "published_count": published,
            "curated_manifest_uri": _text(reference, "curated_manifest_uri"),
        }
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            self._repository(connection).complete_step(
                UUID(_text(reference, "batch_id")), "finalized", published, completed
            )
        return completed

    def record_attempt(self, **values: object) -> dict:
        """Persist one Airflow task try without exposing credentials through XCom."""
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            return self._repository(connection).record_task_attempt(**values)

    def record_event(self, **values: object) -> dict:
        """Append one immutable redacted operational event."""
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            return self._repository(connection).append_operational_event(**values)

    def fail_run(
        self,
        reference: dict[str, object],
        *,
        stage: str,
        try_number: int,
        category: str,
        error_type: str,
        error_message: str,
    ) -> dict[str, object]:
        """Make an exhausted or terminal task failure explicit in ingestion metadata."""
        run_id = UUID(_text(reference, "run_id"))
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            run = repository.get("ingestion_run", run_id)
            if run is None:
                raise KeyError(run_id)
            if run["status"] == "running":
                run = repository.transition("ingestion_run", run_id, "running", "failed")
            elif run["status"] != "failed":
                raise ValueError(f"cannot fail ingestion run in state {run['status']}")
        return {
            "run_id": str(run_id),
            "status": "failed",
            "stage": stage,
            "try_number": try_number,
            "error_category": category,
            "error_type": error_type,
            "error_message": error_message,
        }

    def recover(
        self,
        batch_id: UUID,
        mode: str,
        operator_id: str,
        remediation_reason: str,
    ) -> dict[str, object]:
        """Resume an explicit failed batch with immutable operator audit evidence."""
        if mode not in {"auto", "raw", "staging", "publish"}:
            raise ValueError("mode must be auto, raw, staging, or publish")
        if not operator_id.strip() or not remediation_reason.strip():
            raise ValueError("operator ID and remediation reason are required")
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            state = repository.load_batch_recovery(batch_id)
            if state["run_status"] not in {"failed", "running", "succeeded"}:
                raise ValueError(f"batch run is not recoverable from {state['run_status']}")
            if state["logical_date"] is None:
                raise ValueError("batch has no durable raw landing boundary to recover")
            event = repository.start_recovery(batch_id, mode, operator_id, remediation_reason)
            if state["run_status"] == "failed":
                repository.transition("ingestion_run", state["run_id"], "failed", "running")
            self._append_recovery_event(
                repository,
                event,
                state,
                "recovery_started",
                "info",
                operator_id,
                remediation_reason,
            )
        reference = {
            "dataset": "orders",
            "source": state["source_name"],
            "logical_batch_key": state["logical_batch_key"],
            "source_locator": state["object_uri"],
            "record_count": state["record_count"],
            "logical_date": state["logical_date"].isoformat(),
            "run_id": str(state["run_id"]),
            "batch_id": str(batch_id),
        }
        try:
            if mode in {"staging", "publish"}:
                reference = self._required_restored(
                    self._restore_staging(reference), "staging_written"
                )
            else:
                if mode == "raw":
                    reference = self._required_restored(self._restore_raw(reference), "raw_landed")
                else:
                    reference = self.extract(reference)
                    reference = self.land(reference)
                reference = self.transform(reference)
            if mode == "publish":
                reference = self._required_restored(
                    self._restore_validation(reference), "validated"
                )
            else:
                reference = self.validate(reference)
            reference = self.publish(reference)
            result = self.finalize(reference)
        except Exception as exc:
            with psycopg.connect(self.database_url, autocommit=True) as connection:
                repository = self._repository(connection)
                decision = classify_failure(exc)
                self._append_recovery_event(
                    repository,
                    event,
                    state,
                    "recovery_failed",
                    "error",
                    operator_id,
                    remediation_reason,
                    error_category=decision.category.value,
                    error_type=decision.error_type,
                    error_message=decision.message,
                )
                repository.transition("recovery_event", event["id"], "running", "failed")
                run = repository.get("ingestion_run", state["run_id"])
                if run is not None and run["status"] == "running":
                    repository.transition("ingestion_run", state["run_id"], "running", "failed")
            raise
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            self._append_recovery_event(
                repository,
                event,
                state,
                "recovery_succeeded",
                "info",
                operator_id,
                remediation_reason,
            )
            repository.transition("recovery_event", event["id"], "running", "succeeded")
        return {
            **result,
            "recovery_attempt": event["attempt"],
            "replay_mode": mode,
            "operator_id": operator_id,
        }

    @staticmethod
    def _append_recovery_event(
        repository: MetadataRepository,
        recovery: dict[str, object],
        state: dict[str, object],
        event_type: str,
        severity: str,
        operator_id: str,
        remediation_reason: str,
        **error: object,
    ) -> dict:
        batch_id = state["id"]
        event_key = f"recovery:{batch_id}:{recovery['attempt']}:{event_type}"
        return repository.append_operational_event(
            event_key=event_key,
            trace_id=batch_trace_id(batch_id),
            event_type=event_type,
            severity=severity,
            source="operator_replay",
            ingestion_run_id=state["run_id"],
            batch_id=batch_id,
            context={
                "operator_id": operator_id,
                "remediation_reason": remediation_reason,
                "mode": recovery["details"]["mode"],
                "recovery_attempt": recovery["attempt"],
                "original_run_status": state["run_status"],
                **error,
            },
        )

    @staticmethod
    def _required_restored(reference: dict[str, object] | None, step: str) -> dict[str, object]:
        if reference is None:
            raise ValueError(f"recovery mode requires completed {step} checkpoint")
        return reference

    def _restore_raw(self, reference: dict[str, object]) -> dict[str, object] | None:
        batch_id = _optional_batch_id(reference)
        if batch_id is None:
            return None
        checkpoint = self._load_checkpoint(batch_id, "raw_landed")
        if checkpoint is None:
            with psycopg.connect(self.database_url, autocommit=True) as connection:
                repository = self._repository(connection)
                batch = repository.get("batch_manifest", batch_id)
                if batch is None or batch.get("manifest_uri") is None:
                    return None
                bucket, key = _s3_location(batch["object_uri"])
                if bucket != DataZone.RAW.bucket:
                    raise ValueError("registered landed object is outside the raw bucket")
                payload = {
                    "raw_key": key,
                    "raw_checksum": batch["content_checksum_sha256"],
                    "raw_bytes": batch["content_bytes"],
                    "raw_manifest_uri": batch["manifest_uri"],
                }
                checkpoint = repository.complete_step(
                    batch_id, "raw_landed", batch["record_count"], payload
                )
        payload = checkpoint["payload"]
        key = _text(payload, "raw_key")
        checksum = _text(payload, "raw_checksum")
        content = self.store.download(DataZone.RAW.bucket, key, expected_sha256=checksum)
        if len(content) != _integer(payload, "raw_bytes"):
            raise ValueError("raw checkpoint byte count does not match retained payload")
        manifest_uri = _text(payload, "raw_manifest_uri")
        manifest_bucket, manifest_key = _s3_location(manifest_uri)
        if manifest_bucket != DataZone.RAW.bucket:
            raise ValueError("raw checkpoint manifest is outside the raw bucket")
        manifest = BatchManifest.from_bytes(self.store.download(manifest_bucket, manifest_key))
        if (
            manifest.batch_id != batch_id
            or manifest.object_key != key
            or manifest.checksum_sha256 != checksum
            or manifest.byte_count != len(content)
            or manifest.record_count != checkpoint["position"]
        ):
            raise ValueError("raw checkpoint manifest does not match batch identity")
        return {**reference, **payload}

    def _restore_staging(self, reference: dict[str, object]) -> dict[str, object] | None:
        batch_id = _optional_batch_id(reference)
        if batch_id is None:
            return None
        checkpoint = self._load_checkpoint(batch_id, "staging_written")
        if checkpoint is None:
            return None
        payload = checkpoint["payload"]
        objects = payload.get("staging_objects")
        if not isinstance(objects, list) or not objects:
            raise ValueError("staging checkpoint contains no object evidence")
        keys = []
        for item in objects:
            if not isinstance(item, dict):
                raise ValueError("staging checkpoint object evidence is invalid")
            key = _text(item, "key")
            content = self.store.download(
                DataZone.STAGING.bucket,
                key,
                expected_sha256=_text(item, "checksum_sha256"),
            )
            if len(content) != _integer(item, "bytes"):
                raise ValueError("staging checkpoint byte count does not match object")
            keys.append(key)
        if keys != payload.get("staging_keys"):
            raise ValueError("staging checkpoint keys do not match object evidence")
        restored = {**reference, **payload}
        if len(self._staging_records(restored)) != checkpoint["position"]:
            raise ValueError("staging checkpoint row count does not match Parquet objects")
        return restored

    def _restore_validation(self, reference: dict[str, object]) -> dict[str, object] | None:
        batch_id = _optional_batch_id(reference)
        if batch_id is None:
            return None
        checkpoint = self._load_checkpoint(batch_id, "validated")
        if checkpoint is None:
            return None
        payload = checkpoint["payload"]
        rules = tuple(_strings(payload, "validation_rules"))
        if rules != self.required_rules:
            raise ValueError("validation checkpoint rules differ from runtime policy")
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            self._repository(connection).assert_publishable(
                batch_id,
                required_rules=rules,
                validation_attempt=_integer(payload, "validation_attempt"),
            )
        return {**reference, **payload}

    def _restore_publication(self, reference: dict[str, object]) -> dict[str, object] | None:
        batch_id = _optional_batch_id(reference)
        if batch_id is None:
            return None
        checkpoint = self._load_checkpoint(batch_id, "publish")
        if checkpoint is None:
            return None
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            batch = self._repository(connection).get("batch_manifest", batch_id)
        if batch is None or batch["status"] != "curated":
            raise ValueError("publish checkpoint exists without curated batch state")
        manifest_uri = batch["curated_manifest_uri"]
        bucket, key = _s3_location(manifest_uri)
        if bucket != DataZone.CURATED.bucket:
            raise ValueError("curated manifest is outside the curated bucket")
        self.store.download(
            bucket,
            key,
            expected_sha256=batch["curated_manifest_checksum_sha256"],
        )
        staging = self._required_restored(self._restore_staging(reference), "staging_written")
        for item in staging["staging_objects"]:
            self.store.download(
                DataZone.CURATED.bucket,
                _text(item, "key"),
                expected_sha256=_text(item, "checksum_sha256"),
            )
        return {
            **staging,
            "curated_manifest_uri": manifest_uri,
            "published_count": batch["published_record_count"],
            "curated_keys": list(staging["staging_keys"]),
        }

    def _restore_finalization(self, reference: dict[str, object]) -> dict[str, object] | None:
        batch_id = _optional_batch_id(reference)
        if batch_id is None:
            return None
        checkpoint = self._load_checkpoint(batch_id, "finalized")
        if checkpoint is None:
            return None
        payload = checkpoint["payload"]
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            repository = self._repository(connection)
            run = repository.get("ingestion_run", UUID(_text(payload, "run_id")))
            batch = repository.get("batch_manifest", batch_id)
        if run is None or run["status"] != "succeeded":
            raise ValueError("finalized checkpoint exists without succeeded run state")
        if batch is None or batch["status"] != "curated":
            raise ValueError("finalized checkpoint exists without curated batch state")
        if checkpoint["position"] != batch["published_record_count"]:
            raise ValueError("finalized checkpoint count differs from curated batch")
        return payload

    def _load_checkpoint(self, batch_id: UUID, step: str) -> dict | None:
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            return self._repository(connection).load_checkpoint(batch_id, step)

    def _staging_records(self, reference: dict[str, object]) -> tuple[OrderRecord, ...]:
        records: list[OrderRecord] = []
        for key in _strings(reference, "staging_keys"):
            payload = self.store.download(DataZone.STAGING.bucket, key)
            table = pq.ParquetFile(BytesIO(payload)).read()
            records.extend(parse_order(row) for row in table.to_pylist())
        return tuple(records)


def _required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"{name} is required")
    return value


def _json_env(name: str, default: object) -> object:
    value = os.getenv(name, "").strip()
    if not value:
        return default
    try:
        return json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{name} must contain valid JSON") from exc


def _order_mapping(source: str, value: object) -> OrderMapping:
    if not isinstance(value, dict):
        raise ValueError(f"ORDER_MAPPINGS[{source!r}] must be an object")
    return OrderMapping(source_system=source, **value)


def _text(values: dict[str, object], key: str) -> str:
    value = values.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} must be a non-empty string")
    return value


def _integer(values: dict[str, object], key: str) -> int:
    value = values.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{key} must be a nonnegative integer")
    return value


def _strings(values: dict[str, object], key: str) -> tuple[str, ...]:
    value = values.get(key)
    valid = (
        isinstance(value, list) and value and all(isinstance(item, str) and item for item in value)
    )
    if not valid:
        raise ValueError(f"{key} must contain non-empty strings")
    return tuple(value)


def _serialize_extracted(batch: ExtractedBatch) -> bytes:
    document = {
        "schema_version": 1,
        "batch_id": str(batch.batch_id),
        "source": {"locator": batch.source.locator, "name": batch.source.name},
        "source_metadata": {
            "identity": str(batch.source_metadata.identity),
            "checksum_sha256": batch.source_metadata.checksum_sha256,
            "byte_count": batch.source_metadata.byte_count,
            "modified_at": batch.source_metadata.modified_at.astimezone(UTC).isoformat(),
            "media_type": batch.source_metadata.media_type,
        },
        "start_record": batch.start_record,
        "records": [
            {"line_number": row.line_number, "values": _json_value(dict(row.values))}
            for row in batch.records
        ],
    }
    return (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _deserialize_extracted(payload: bytes) -> ExtractedBatch:
    raw = json.loads(payload)
    if raw.get("schema_version") != 1:
        raise ValueError("unsupported extracted payload schema")
    metadata = raw["source_metadata"]
    return ExtractedBatch(
        UUID(raw["batch_id"]),
        SourceObject(**raw["source"]),
        SourceMetadata(
            UUID(metadata["identity"]),
            metadata["checksum_sha256"],
            metadata["byte_count"],
            datetime.fromisoformat(metadata["modified_at"]),
            metadata["media_type"],
        ),
        raw["start_record"],
        tuple(SourceRecord(row["values"], row["line_number"]) for row in raw["records"]),
    )


def _json_value(value: object) -> object:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (UUID, Decimal)):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    raise TypeError(f"unsupported extracted value type: {type(value).__name__}")


def _optional_batch_id(reference: dict[str, object]) -> UUID | None:
    value = reference.get("batch_id")
    if not isinstance(value, str):
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


def _s3_location(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    key = parsed.path.lstrip("/")
    if parsed.scheme != "s3" or not parsed.netloc or not key:
        raise ValueError("checkpoint object URI must be a complete s3:// URI")
    return parsed.netloc, key
