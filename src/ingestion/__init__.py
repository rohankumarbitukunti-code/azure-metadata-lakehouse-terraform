"""Ingestion modules for the metadata-driven Lakehouse framework."""

from ingestion.metadata_loader import (
    EntityConfig,
    IngestionResult,
    MetadataLoader,
    WatermarkStore,
    load_ingestion_configs,
)

__all__ = [
    "EntityConfig",
    "IngestionResult",
    "MetadataLoader",
    "WatermarkStore",
    "load_ingestion_configs",
]
