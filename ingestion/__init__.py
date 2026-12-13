"""Incremental ingestion connectors, contracts, checkpoints, and pipeline."""

from ingestion.adapters import (
    CsvSourceAdapter,
    JsonlSourceAdapter,
    ParquetSourceAdapter,
    PostgresSourceAdapter,
    RestApiSourceAdapter,
    SourceAdapter,
)
from ingestion.contracts import (
    ALL_RETAIL_ENTITIES,
    CORE_ENTITIES,
    ENTITY_SPECS,
    EXTENDED_ENTITIES,
    EntityIngestionResult,
)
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
    "ALL_RETAIL_ENTITIES",
    "CORE_ENTITIES",
    "CheckpointError",
    "CompositeWatermarkStore",
    "CsvSourceAdapter",
    "ENTITY_SPECS",
    "EXTENDED_ENTITIES",
    "EntityIngestionResult",
    "IdempotentLandingWriter",
    "IncrementalIngestionPipeline",
    "IngestionError",
    "JsonWatermarkStore",
    "JsonlSourceAdapter",
    "ParquetSourceAdapter",
    "PostgresSourceAdapter",
    "PostgresWatermarkStore",
    "RestApiSourceAdapter",
    "SchemaValidationError",
    "SourceAdapter",
    "SourceConnectionError",
    "WatermarkState",
    "WatermarkStore",
]
