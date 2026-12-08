"""Offline checks for migration packaging and fail-fast version validation."""

from unittest.mock import Mock

import pytest

from app.common.metadata.migrate import MIGRATIONS, migrate


def test_migration_assets_are_packaged_as_paired_versions():
    assert {p.name for p in MIGRATIONS.glob("*.sql")} == {
        "0001_metadata.up.sql",
        "0001_metadata.down.sql",
        "0002_states_indexes.up.sql",
        "0002_states_indexes.down.sql",
        "0003_manifest_registration.up.sql",
        "0003_manifest_registration.down.sql",
        "0004_source_watermark.up.sql",
        "0004_source_watermark.down.sql",
        "0005_validation_warning.up.sql",
        "0005_validation_warning.down.sql",
        "0006_safe_publication.up.sql",
        "0006_safe_publication.down.sql",
        "0007_task_attempts.up.sql",
        "0007_task_attempts.down.sql",
        "0008_operational_events.up.sql",
        "0008_operational_events.down.sql",
    }


def test_invalid_target_does_not_open_transaction():
    conn = Mock()
    with pytest.raises(ValueError, match="Unknown target"):
        migrate(conn, target=99)
    conn.transaction.assert_not_called()


def test_task_attempt_migration_persists_category_and_unique_try_identity():
    sql = (MIGRATIONS / "0007_task_attempts.up.sql").read_text(encoding="utf-8")
    assert "CREATE TABLE task_attempt" in sql
    assert "error_category" in sql
    assert "'transient', 'permanent', 'data_quality'" in sql
    assert "UNIQUE (dag_id, dag_run_id, task_id, try_number)" in sql


def test_operational_event_migration_is_append_only_and_traceable():
    sql = (MIGRATIONS / "0008_operational_events.up.sql").read_text(encoding="utf-8")
    assert "CREATE TABLE operational_event" in sql
    assert "event_key text NOT NULL UNIQUE" in sql
    assert "trace_id uuid NOT NULL" in sql
    assert "task_succeeded" in sql and "recovery_failed" in sql


def test_missing_migration_version_does_not_open_transaction(tmp_path):
    (tmp_path / "0002_gap.up.sql").write_text("SELECT 1;", encoding="utf-8")
    (tmp_path / "0002_gap.down.sql").write_text("SELECT 1;", encoding="utf-8")
    conn = Mock()
    with pytest.raises(ValueError, match="contiguous"):
        migrate(conn, directory=tmp_path)
    conn.transaction.assert_not_called()
