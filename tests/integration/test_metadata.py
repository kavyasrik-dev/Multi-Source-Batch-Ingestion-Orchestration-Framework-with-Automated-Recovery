"""Real PostgreSQL tests. Set TEST_DATABASE_URL to opt into a dedicated test database."""

import os
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.errors import (
    CheckViolation,
    DivisionByZero,
    ForeignKeyViolation,
    RestrictViolation,
    UniqueViolation,
)

from app.common.metadata.migrate import MIGRATIONS, migrate
from app.common.metadata.repository import (
    DuplicateBatch,
    ManifestConflict,
    MetadataRepository,
    OperationalEventConflict,
    PublicationConflict,
    StaleCheckpoint,
    StateConflict,
    ValidationConflict,
)
from app.common.observability import REDACTED, batch_trace_id

pytestmark = pytest.mark.integration


@pytest.fixture
def database():
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL to run real PostgreSQL integration tests")
    schema = "test_metadata_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            migrate(conn, schema)
            yield conn, schema, dsn
        finally:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def repo(database):
    conn, schema, _ = database
    return MetadataRepository(conn, schema)


def seed(repo):
    source = repo.create_source("source-" + uuid4().hex, "http", {"secret_ref": "local/source"})
    run, batch = repo.create_run(source["id"], "daily-2026-11-16", "s3://raw/example.json")
    return source, run, batch


def test_migrations_reapply_and_rollback(database):
    conn, schema, _ = database
    assert migrate(conn, schema) == 8
    with pytest.raises(ValueError, match="Downgrade"):
        migrate(conn, schema, target=0)
    assert migrate(conn, schema, target=0, allow_downgrade=True) == 0
    assert (
        conn.execute("SELECT to_regclass(%s)", (schema + ".source_config",)).fetchone()[0] is None
    )
    assert migrate(conn, schema) == 8


def test_failed_migration_rolls_back_all_pending_ddl(database, tmp_path):
    conn, schema, _ = database
    for path in MIGRATIONS.glob("*.sql"):
        shutil.copy(path, tmp_path)
    (tmp_path / "0009_broken.up.sql").write_text(
        "CREATE TABLE must_rollback(id integer); SELECT 1 / 0;", encoding="utf-8"
    )
    (tmp_path / "0009_broken.down.sql").write_text("DROP TABLE must_rollback;", encoding="utf-8")
    with pytest.raises(DivisionByZero):
        migrate(conn, schema, directory=tmp_path)
    assert (
        conn.execute("SELECT to_regclass(%s)", (schema + ".must_rollback",)).fetchone()[0] is None
    )
    assert migrate(conn, schema) == 8


def test_migration_checksum_tampering_is_rejected(database, tmp_path):
    conn, schema, _ = database
    for path in MIGRATIONS.glob("*.sql"):
        shutil.copy(path, tmp_path)
    with (tmp_path / "0001_metadata.up.sql").open("a", encoding="utf-8") as file:
        file.write("\n-- changed\n")
    with pytest.raises(ValueError, match="has changed"):
        migrate(conn, schema, directory=tmp_path)


def test_source_crud_and_history_protection(repo):
    source = repo.create_source("unused", "file")
    disabled = repo.create_source("disabled-list", "file")
    repo.update_source(disabled["id"], config={}, enabled=False)
    assert source["id"] in {row["id"] for row in repo.list_sources()}
    assert disabled["id"] not in {row["id"] for row in repo.list_sources()}
    assert disabled["id"] in {row["id"] for row in repo.list_sources(enabled_only=False)}
    assert repo.get("source_config", source["id"])["enabled"] is True
    updated = repo.update_source(source["id"], config={"path": "fixtures"}, enabled=False)
    assert updated["config"] == {"path": "fixtures"}
    assert updated["updated_at"] >= updated["created_at"]
    with pytest.raises(ValueError, match="disabled"):
        repo.create_run(source["id"], "disabled", "s3://raw/x")
    assert repo.delete_source(source["id"])
    assert not repo.delete_source(source["id"])
    assert repo.get("source_config", source["id"]) is None
    source, _, _ = seed(repo)
    with pytest.raises((ForeignKeyViolation, RestrictViolation)):
        repo.delete_source(source["id"])


def test_all_metadata_records_and_state_transitions(repo):
    source, run, batch = seed(repo)
    assert run["source_id"] == source["id"]
    running = repo.transition("ingestion_run", run["id"], "created", "running")
    assert running["started_at"] is not None
    with pytest.raises(StateConflict):
        repo.transition("ingestion_run", run["id"], "created", "running")
    failed = repo.transition("ingestion_run", run["id"], "running", "failed")
    assert failed["finished_at"] is not None
    retry = repo.transition("ingestion_run", run["id"], "failed", "running")
    assert retry["finished_at"] is None
    assert retry["started_at"] == running["started_at"]
    result = repo.add_validation(batch["id"], "schema", "passed", 10, 0)
    assert repo.get("validation_result", result["id"])["checked_count"] == 10
    recovery = repo.add_recovery(batch["id"], run["id"], 1, "retry")
    repo.transition("recovery_event", recovery["id"], "pending", "running")
    repo.transition("recovery_event", recovery["id"], "running", "succeeded")
    assert repo.get("recovery_event", recovery["id"])["status"] == "succeeded"
    attempt = repo.record_task_attempt(
        dag_id="main_batch_ingestion",
        dag_run_id="scheduled__2026-12-04T07:00:00+00:00",
        task_id="batch_lifecycle.extract_batch",
        try_number=1,
        ingestion_run_id=run["id"],
        batch_id=batch["id"],
        status="retrying",
        error_category="transient",
        error_type="PostgresConnectionError",
        error_message="temporary outage",
    )
    final_attempt = repo.record_task_attempt(
        dag_id="main_batch_ingestion",
        dag_run_id="scheduled__2026-12-04T07:00:00+00:00",
        task_id="batch_lifecycle.extract_batch",
        try_number=1,
        ingestion_run_id=run["id"],
        batch_id=batch["id"],
        status="failed",
        error_category="transient",
        error_type="PostgresConnectionError",
        error_message="retry limit exhausted",
    )
    assert final_attempt["id"] == attempt["id"]
    assert repo.get("task_attempt", attempt["id"])["status"] == "failed"
    repo.transition("batch_manifest", batch["id"], "registered", "staged")
    repo.transition("batch_manifest", batch["id"], "staged", "curated")
    done = repo.transition("ingestion_run", run["id"], "running", "succeeded")
    assert done["finished_at"] >= done["started_at"]
    with pytest.raises(CheckViolation):
        repo.transition("ingestion_run", run["id"], "succeeded", "running")
    with pytest.raises(CheckViolation):
        repo.transition("batch_manifest", batch["id"], "curated", "staged")


def test_publication_commit_is_atomic_idempotent_and_advances_source_checkpoint(repo):
    source, _run, batch = seed(repo)
    for rule in ("schema", "required_fields"):
        repo.register_validation_summary(batch["id"], rule, "passed", 3, 0)
    state = repo.load_source_watermark(source["id"])
    checkpoint = {
        "source_id": source["id"],
        "expected_version": state["version"],
        "watermark": datetime(2026, 12, 1, tzinfo=UTC),
        "tie_breaker": 3,
    }
    values = {
        "manifest_uri": "s3://curated/example/curated-manifest.v1.json",
        "manifest_checksum_sha256": "a" * 64,
        "published_record_count": 3,
        "required_rules": ("schema", "required_fields"),
        "source_checkpoint": checkpoint,
    }
    published = repo.commit_publication(batch["id"], **values)
    repeated = repo.commit_publication(batch["id"], **values)

    assert published["status"] == repeated["status"] == "curated"
    assert published["published_record_count"] == 3
    advanced = repo.load_source_watermark(source["id"])
    assert advanced["version"] == 1
    assert advanced["publication_uri"] == values["manifest_uri"]

    _run2, batch2 = repo.create_run(source["id"], "daily-2026-12-02", "s3://raw/example-2.json")
    for rule in ("schema", "required_fields"):
        repo.register_validation_summary(batch2["id"], rule, "passed", 1, 0)
    conflicting = dict(values)
    conflicting["manifest_uri"] = "s3://curated/example-2/curated-manifest.v1.json"
    conflicting["source_checkpoint"] = {
        **checkpoint,
        "watermark": datetime(2026, 12, 2, tzinfo=UTC),
    }
    with pytest.raises(PublicationConflict, match="source checkpoint"):
        repo.commit_publication(batch2["id"], **conflicting)
    assert repo.get("batch_manifest", batch2["id"])["status"] == "registered"


def test_validation_summary_warning_is_idempotent_and_conflict_safe(repo):
    _, _, batch = seed(repo)
    details = {
        "outcome": "warning",
        "violation_count": 1,
        "rejected_uris": ["s3://rejected/orders/issues.jsonl"],
    }
    first = repo.register_validation_summary(
        batch["id"], "amount_warning", "warning", 10, 1, details=details
    )
    second = repo.register_validation_summary(
        batch["id"], "amount_warning", "warning", 10, 1, details=details
    )
    assert first["id"] == second["id"]
    assert second["details"]["rejected_uris"] == details["rejected_uris"]
    with pytest.raises(ValidationConflict):
        repo.register_validation_summary(
            batch["id"], "amount_warning", "failed", 10, 2, details=details
        )


def test_duplicate_batch_rolls_back_new_run_and_connection_remains_usable(repo, database):
    source, _, _ = seed(repo)
    with pytest.raises(DuplicateBatch):
        repo.create_run(source["id"], "daily-2026-11-16", "s3://raw/duplicate")
    conn, schema, _ = database
    count = conn.execute(
        sql.SQL("SELECT count(*) FROM {}.ingestion_run").format(sql.Identifier(schema))
    ).fetchone()[0]
    assert count == 1
    assert repo.create_run(source["id"], "different-key", "s3://raw/new")[0]["status"] == "created"


def test_outer_transaction_rolls_back_every_repository_write(repo):
    source = repo.create_source("transaction-source", "http")
    run_id = batch_id = None
    with pytest.raises(RuntimeError, match="abort"), repo.conn.transaction():
        run, batch = repo.create_run(source["id"], "rollback", "s3://raw/x")
        run_id, batch_id = run["id"], batch["id"]
        repo.save_checkpoint(batch_id, "extract", 10)
        repo.transition("ingestion_run", run_id, "created", "running")
        raise RuntimeError("abort")
    assert repo.get("ingestion_run", run_id) is None
    assert repo.get("batch_manifest", batch_id) is None


def test_checkpoints_reject_stale_and_equal_positions(repo):
    _, _, batch = seed(repo)
    first = repo.save_checkpoint(batch["id"], "extract", 0)
    advanced = repo.save_checkpoint(batch["id"], "extract", 10, {"cursor": "next"})
    assert advanced["id"] == first["id"]
    for position in (0, 10):
        with pytest.raises(StaleCheckpoint):
            repo.save_checkpoint(batch["id"], "extract", position)
    assert repo.get("checkpoint", first["id"])["position"] == 10


def test_completed_boundaries_and_recovery_lookup_are_idempotent(repo):
    source, run, batch = seed(repo)
    evidence = {"object_uri": "s3://raw/orders/manifest.json", "checksum": "a" * 64}
    first = repo.complete_step(batch["id"], "raw_landed", 5, evidence)
    repeated = repo.complete_step(batch["id"], "raw_landed", 5, evidence)
    assert repeated["id"] == first["id"]
    assert repo.load_checkpoint(batch["id"], "raw_landed")["payload"] == evidence
    assert [item["step"] for item in repo.list_checkpoints(batch["id"])] == ["raw_landed"]
    with pytest.raises(StaleCheckpoint, match="conflicts"):
        repo.complete_step(batch["id"], "raw_landed", 5, {"checksum": "b" * 64})

    repo.transition("ingestion_run", run["id"], "created", "running")
    repo.transition("ingestion_run", run["id"], "running", "failed")
    state = repo.load_batch_recovery(batch["id"])
    assert state["source_name"] == source["name"]
    assert state["run_status"] == "failed"
    recovery = repo.start_recovery(batch["id"], "raw", "integration-test", "retry fixture")
    assert recovery["attempt"] == 1
    assert recovery["status"] == "running"
    assert recovery["details"] == {
        "mode": "raw",
        "operator_id": "integration-test",
        "remediation_reason": "retry fixture",
    }
    repo.transition("recovery_event", recovery["id"], "running", "succeeded")


def test_operational_events_are_redacted_idempotent_and_append_only(repo):
    source, run, batch = seed(repo)
    trace_id = batch_trace_id(batch["id"])
    values = {
        "event_key": f"test:{batch['id']}:failed",
        "trace_id": trace_id,
        "event_type": "task_failed",
        "severity": "error",
        "source": "airflow",
        "ingestion_run_id": run["id"],
        "batch_id": batch["id"],
        "dag_id": "main_batch_ingestion",
        "dag_run_id": "manual__trace-test",
        "task_id": "batch_lifecycle.validate_batch",
        "try_number": 1,
        "context": {
            "authorization": "Bearer should-not-persist",
            "record": {"customer_id": "customer-7", "amount": "10.00"},
            "category": "data_quality",
        },
    }
    first = repo.append_operational_event(**values)
    repeated = repo.append_operational_event(**values)
    assert repeated["id"] == first["id"]
    assert first["trace_id"] == trace_id
    assert first["context"]["authorization"] == REDACTED
    assert first["context"]["record"] == REDACTED
    assert repo.list_operational_events(batch["id"])[0]["event_key"] == values["event_key"]
    with pytest.raises(OperationalEventConflict):
        repo.append_operational_event(**{**values, "severity": "warning"})


def test_manifest_registration_is_idempotent_and_conflict_safe(repo):
    source, _, batch = seed(repo)
    values = {
        "source": source["name"],
        "logical_date": date(2026, 11, 16),
        "object_uri": batch["object_uri"],
        "record_count": batch["record_count"],
        "content_checksum_sha256": "a" * 64,
        "content_bytes": 123,
        "manifest_uri": f"s3://raw/manifests/{batch['id']}.json",
        "manifest_checksum_sha256": "b" * 64,
    }
    first = repo.register_manifest(batch["id"], **values)
    second = repo.register_manifest(batch["id"], **values)
    assert first["manifest_uri"] == second["manifest_uri"]
    assert first["updated_at"] == second["updated_at"]
    with pytest.raises(ManifestConflict):
        repo.register_manifest(batch["id"], **{**values, "manifest_checksum_sha256": "c" * 64})


def test_constraints_and_composite_relationships(repo, database):
    source, run, batch = seed(repo)
    other = repo.create_source("other", "http")
    other_run, _ = repo.create_run(other["id"], "other-key", "s3://raw/other")
    with pytest.raises(ForeignKeyViolation):
        repo.add_recovery(batch["id"], other_run["id"], 1, "retry")
    with pytest.raises(CheckViolation):
        repo.add_validation(batch["id"], "counts", "passed", 1, 2)
    with pytest.raises(CheckViolation):
        repo.save_checkpoint(batch["id"], "extract", -1)
    with pytest.raises(CheckViolation):
        repo.create_run(source["id"], "negative", "s3://raw/x", record_count=-1)
    repo.add_validation(batch["id"], "unique-rule", "failed", 1, 1)
    with pytest.raises(UniqueViolation):
        repo.add_validation(batch["id"], "unique-rule", "passed", 1, 0)
    repo.add_recovery(batch["id"], run["id"], 1, "retry")
    with pytest.raises(UniqueViolation):
        repo.add_recovery(batch["id"], run["id"], 1, "retry")
    conn, schema, _ = database
    with pytest.raises(ForeignKeyViolation), conn.transaction():
        conn.execute(
            sql.SQL("""INSERT INTO {}.batch_manifest
            (id, run_id, source_id, logical_batch_key, object_uri)
            VALUES (%s, %s, %s, 'wrong-source', 's3://raw/x')""").format(sql.Identifier(schema)),
            (uuid4(), run["id"], other["id"]),
        )
    with pytest.raises(CheckViolation), conn.transaction():
        conn.execute(
            sql.SQL("UPDATE {}.ingestion_run SET status = 'unknown' WHERE id = %s").format(
                sql.Identifier(schema)
            ),
            (run["id"],),
        )


def test_simultaneous_duplicate_claims_have_one_winner(repo, database):
    source = repo.create_source("concurrent", "http")
    _, schema, dsn = database
    barrier = Barrier(2)

    def claim():
        with psycopg.connect(dsn, autocommit=True) as conn:
            worker = MetadataRepository(conn, schema)
            barrier.wait(timeout=10)
            try:
                worker.create_run(source["id"], "same-batch", "s3://raw/x")
                return "created"
            except DuplicateBatch:
                return "duplicate"

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(lambda _: claim(), range(2))) == ["created", "duplicate"]


def test_simultaneous_state_transitions_have_one_winner(repo, database):
    _, run, _ = seed(repo)
    repo.transition("ingestion_run", run["id"], "created", "running")
    _, schema, dsn = database
    barrier = Barrier(2)

    def finish(status):
        with psycopg.connect(dsn, autocommit=True) as conn:
            worker = MetadataRepository(conn, schema)
            barrier.wait(timeout=10)
            try:
                worker.transition("ingestion_run", run["id"], "running", status)
                return "updated"
            except StateConflict:
                return "conflict"

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(finish, ["succeeded", "failed"])) == ["conflict", "updated"]
