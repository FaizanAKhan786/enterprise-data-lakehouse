"""Incremental ingestion connectors, contracts, checkpoints, and pipeline."""

from ingestion.adapters import (
    CsvSourceAdapter,
    JsonlSourceAdapter,
    PostgresSourceAdapter,
    RestApiSourceAdapter,
    SourceAdapter,
)
from ingestion.contracts import CORE_ENTITIES, ENTITY_SPECS, EntityIngestionResult
from ingestion.exceptions import (
    CheckpointError,
    IngestionError,
    SchemaValidationError,
    SourceConnectionError,
)
from ingestion.landing import IdempotentLandingWriter
from ingestion.pipeline import IncrementalIngestionPipeline
from ingestion.watermarks import (
    CompositeWatermarkStore,
    JsonWatermarkStore,
    PostgresWatermarkStore,
    WatermarkState,
    WatermarkStore,
)

__all__ = [
    "CORE_ENTITIES",
    "CheckpointError",
    "CompositeWatermarkStore",
    "CsvSourceAdapter",
    "ENTITY_SPECS",
    "EntityIngestionResult",
    "IdempotentLandingWriter",
    "IncrementalIngestionPipeline",
    "IngestionError",
    "JsonWatermarkStore",
    "JsonlSourceAdapter",
    "PostgresSourceAdapter",
    "PostgresWatermarkStore",
    "RestApiSourceAdapter",
    "SchemaValidationError",
    "SourceAdapter",
    "SourceConnectionError",
    "WatermarkState",
    "WatermarkStore",
]
