"""The external entry point is strict and the code location has no scheduler."""

import pytest

from orchestration.dagster.cli import _configured_validation_rules, build_parser
from orchestration.dagster.definitions import defs


def test_cli_accepts_one_dataset_and_canonical_batch_id() -> None:
    args = build_parser().parse_args(
        [
            "--dataset",
            "orders",
            "--batch-id",
            "12345678-1234-5678-9234-567812345678",
            "--validation-rule",
            "schema",
        ]
    )
    assert args.dataset == "orders"
    assert args.freshness_hours == 24.0


def test_cli_accepts_check_only_mode() -> None:
    args = build_parser().parse_args(
        [
            "--dataset",
            "orders",
            "--batch-id",
            "12345678-1234-5678-9234-567812345678",
            "--check-only",
        ]
    )
    assert args.check_only is True


@pytest.mark.parametrize(
    "arguments",
    [
        ["--dataset", "Orders!", "--batch-id", "12345678-1234-5678-9234-567812345678"],
        ["--dataset", "orders", "--batch-id", "not-a-uuid"],
    ],
)
def test_cli_rejects_invalid_identifiers(arguments: list[str]) -> None:
    with pytest.raises(SystemExit):
        build_parser().parse_args(arguments)


def test_definitions_do_not_create_an_independent_schedule() -> None:
    assert not defs.schedules
    assert not defs.sensors


def test_validation_rules_can_come_from_the_isolated_container_environment(monkeypatch) -> None:
    monkeypatch.setenv("DAGSTER_VALIDATION_RULES", "schema, required_fields")
    assert _configured_validation_rules() == ["schema", "required_fields"]
