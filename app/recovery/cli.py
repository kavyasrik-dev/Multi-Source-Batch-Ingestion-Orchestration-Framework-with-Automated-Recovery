"""Explicit restart-safe recovery command for one registered batch UUID."""

import argparse
import json
from collections.abc import Sequence
from uuid import UUID

from app.ingestion.airflow_runtime import AirflowBatchRuntime


def _batch_id(value: str) -> UUID:
    try:
        parsed = UUID(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("batch ID must be a UUID") from exc
    if str(parsed) != value:
        raise argparse.ArgumentTypeError("batch ID must use canonical UUID form")
    return parsed


def _required_text(value: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise argparse.ArgumentTypeError("value must not be blank")
    if len(normalized) > 500:
        raise argparse.ArgumentTypeError("value must not exceed 500 characters")
    return normalized


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-id", required=True, type=_batch_id)
    parser.add_argument(
        "--mode",
        choices=("auto", "raw", "staging", "publish"),
        default="auto",
        help="Earliest retained boundary permitted for replay.",
    )
    parser.add_argument("--operator", required=True, type=_required_text)
    parser.add_argument("--reason", required=True, type=_required_text)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    result = AirflowBatchRuntime.from_environment().recover(
        args.batch_id,
        args.mode,
        args.operator,
        args.reason,
    )
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
