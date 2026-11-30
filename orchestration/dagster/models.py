"""Small immutable values passed between Dagster assets."""

from dataclasses import dataclass
from datetime import date, datetime
from uuid import UUID


@dataclass(frozen=True, slots=True)
class BatchRecord:
    """Authoritative PostgreSQL metadata for one registered batch."""

    batch_id: UUID
    dataset: str
    source: str
    logical_date: date
    object_uri: str
    record_count: int
    created_at: datetime


@dataclass(frozen=True, slots=True)
class BatchArtifact:
    """Bounded asset output containing no credentials or record payloads."""

    batch: BatchRecord
    zone: str
    object_keys: tuple[str, ...]
    row_count: int
    upstream_row_count: int

    @property
    def non_empty(self) -> bool:
        return bool(self.object_keys) and self.row_count > 0
