"""Bounded Dagster entry point intended for Airflow subprocess invocation."""

import argparse
import os
import re
from collections.abc import Sequence
from uuid import UUID

from orchestration.dagster.definitions import defs

_DATASET = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")


def _configured_validation_rules() -> list[str]:
    values = [value.strip() for value in os.getenv("DAGSTER_VALIDATION_RULES", "").split(",")]
    rules = [value for value in values if value]
    if not rules:
        raise argparse.ArgumentTypeError(
            "provide --validation-rule or set DAGSTER_VALIDATION_RULES"
        )
    return rules


def _dataset(value: str) -> str:
    if not _DATASET.fullmatch(value):
        raise argparse.ArgumentTypeError("must match [a-z][a-z0-9_-]{0,62}")
    if value != "orders":
        raise argparse.ArgumentTypeError("only the canonical orders dataset is supported")
    return value


def _batch_id(value: str) -> str:
    try:
        parsed = UUID(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a UUID") from exc
    if str(parsed) != value:
        raise argparse.ArgumentTypeError("must use canonical UUID form")
    return value


def _positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Materialize one bounded ingestion batch")
    parser.add_argument("--dataset", required=True, type=_dataset)
    parser.add_argument("--batch-id", required=True, type=_batch_id)
    parser.add_argument(
        "--freshness-hours",
        type=_positive_float,
        default=_positive_float(os.getenv("DAGSTER_FRESHNESS_HOURS", "24")),
    )
    parser.add_argument(
        "--validation-rule",
        action="append",
        dest="validation_rules",
        help="Required persisted blocking rule; repeat for each rule.",
    )
    parser.add_argument("--validation-attempt", type=_positive_int, default=1)
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Run landed/normalized asset checks without publishing curated output.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    validation_rules = args.validation_rules or _configured_validation_rules()
    job_name = "batch_check_job" if args.check_only else "batch_asset_job"
    result = defs.resolve_job_def(job_name).execute_in_process(
        run_config={
            "resources": {
                "batch_selection": {
                    "config": {
                        "dataset": args.dataset,
                        "batch_id": args.batch_id,
                        "freshness_hours": args.freshness_hours,
                        "validation_rules": validation_rules,
                        "validation_attempt": args.validation_attempt,
                    }
                }
            }
        },
        raise_on_error=False,
    )
    return 0 if result.success else 1


if __name__ == "__main__":
    raise SystemExit(main())
