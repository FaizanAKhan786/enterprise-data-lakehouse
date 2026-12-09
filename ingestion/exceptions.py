"""Custom exceptions for the incremental ingestion layer."""

from __future__ import annotations

from typing import Any


class IngestionError(Exception):
    """Base exception for all ingestion pipeline errors."""


class SourceConnectionError(IngestionError):
    """Raised when a source file, database, or REST API cannot be reached."""


class CheckpointError(IngestionError):
    """Raised when reading or persisting watermark checkpoints fails."""


class SchemaValidationError(IngestionError):
    """Raised when incoming records violate an entity's schema contract."""

    def __init__(
        self,
        entity_name: str,
        invalid_count: int,
        sample_errors: list[dict[str, Any]] | None = None,
    ) -> None:
        self.entity_name = entity_name
        self.invalid_count = invalid_count
        self.sample_errors = sample_errors or []
        super().__init__(
            f"Schema validation failed for '{entity_name}' ({invalid_count} invalid records)."
        )
