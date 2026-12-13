"""Metadata-driven PySpark ingestion framework for Azure Lakehouse Bronze zones.

Supports:
- JSON-driven entity configuration (source format, load type, partitioning, schema evolution)
- Incremental high-watermark filtering and persistent watermark state tracking
- Schema evolution (automatic additive column alignment or strict schema enforcement)
- Standard Lakehouse audit columns (_ingested_at, _batch_id, _source_file)
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


@dataclass(frozen=True)
class EntityConfig:
    """Configuration definition for a single ingested source entity."""

    entity_name: str
    source_format: str
    source_subpath: str
    target_table: str
    load_type: str = "incremental"
    watermark_column: str | None = None
    primary_keys: list[str] = field(default_factory=list)
    partition_by: list[str] = field(default_factory=list)
    schema_evolution: bool = True
    enabled: bool = True
    source_options: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.load_type not in {"incremental", "full"}:
            raise ValueError(
                f"Entity '{self.entity_name}' has invalid load_type='{self.load_type}'. "
                "Expected 'incremental' or 'full'."
            )
        if self.load_type == "incremental" and not self.watermark_column:
            raise ValueError(
                f"Entity '{self.entity_name}' is incremental and must specify watermark_column."
            )


@dataclass(frozen=True)
class IngestionResult:
    """Execution summary returned for each processed entity."""

    entity_name: str
    batch_id: str
    status: str
    records_read: int
    records_written: int
    previous_watermark: str | None
    new_watermark: str | None
    evolved_columns: list[str]
    target_path: str


def load_ingestion_configs(config_path: str | Path) -> list[EntityConfig]:
    """Load and validate enabled entity configurations from a JSON manifest."""
    path = Path(config_path)
    raw = json.loads(path.read_text(encoding="utf-8"))
    entities = raw.get("entities", [])
    configs: list[EntityConfig] = []
    for item in entities:
        cfg = EntityConfig(
            entity_name=item["entity_name"],
            source_format=item["source_format"].lower(),
            source_subpath=item["source_subpath"],
            target_table=item["target_table"],
            load_type=item.get("load_type", "incremental").lower(),
            watermark_column=item.get("watermark_column"),
            primary_keys=list(item.get("primary_keys", [])),
            partition_by=list(item.get("partition_by", [])),
            schema_evolution=bool(item.get("schema_evolution", True)),
            enabled=bool(item.get("enabled", True)),
            source_options=dict(item.get("source_options", {})),
        )
        if cfg.enabled:
            configs.append(cfg)
    return configs


class WatermarkStore:
    """Persistent high-watermark state tracker backed by a local or DBFS JSON file."""

    def __init__(self, state_path: str | Path) -> None:
        self.state_path = Path(state_path)
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        if not self.state_path.exists():
            self.state_path.write_text("{}", encoding="utf-8")

    def _read_all(self) -> dict[str, dict[str, str]]:
        content = self.state_path.read_text(encoding="utf-8").strip()
        return json.loads(content) if content else {}

    def get_watermark(self, entity_name: str) -> str | None:
        """Return the last recorded watermark string for an entity, if present."""
        state = self._read_all()
        entry = state.get(entity_name)
        return entry.get("last_watermark") if entry else None

    def update_watermark(
        self,
        entity_name: str,
        watermark_column: str,
        new_watermark: str,
        batch_id: str,
    ) -> None:
        """Persist the latest high-watermark value for an entity."""
        state = self._read_all()
        state[entity_name] = {
            "watermark_column": watermark_column,
            "last_watermark": str(new_watermark),
            "last_batch_id": batch_id,
            "updated_at": datetime.now(UTC).isoformat(),
        }
        self.state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def _needs_windows_local_io(path_str: str) -> bool:
    """Detect Windows environments without winutils.exe for local filesystem paths."""
    if os.name != "nt":
        return False
    if path_str.startswith(("abfss://", "dbfs:/", "s3://", "gs://")):
        return False
    hadoop_home = os.environ.get("HADOOP_HOME", "")
    return not (hadoop_home and (Path(hadoop_home) / "bin" / "winutils.exe").exists())


def _arrow_type_to_spark(arrow_type: object) -> DataType:
    """Map PyArrow data types to PySpark SQL DataTypes."""
    import pyarrow as pa

    if pa.types.is_boolean(arrow_type):
        return BooleanType()
    if pa.types.is_integer(arrow_type):
        return LongType()
    if pa.types.is_floating(arrow_type) or pa.types.is_decimal(arrow_type):
        return DoubleType()
    if pa.types.is_timestamp(arrow_type):
        return TimestampType()
    if pa.types.is_date(arrow_type):
        return DateType()
    return StringType()


class MetadataLoader:
    """Metadata-driven PySpark ingestion engine for Lakehouse Bronze tables."""

    AUDIT_COLUMNS = ("_ingested_at", "_batch_id", "_source_file")

    def __init__(
        self,
        spark: SparkSession,
        watermark_store: WatermarkStore,
        output_format: str = "parquet",
    ) -> None:
        self.spark = spark
        self.watermark_store = watermark_store
        self.output_format = output_format

    def read_source(self, entity: EntityConfig, landing_root: str | Path) -> DataFrame:
        """Read landing zone files for an entity using its configured format and options."""
        source_path = str(Path(landing_root) / entity.source_subpath)
        if _needs_windows_local_io(source_path):
            return self._read_local_windows_source(entity, Path(source_path))

        reader = self.spark.read.format(entity.source_format)
        for opt_key, opt_val in entity.source_options.items():
            reader = reader.option(opt_key, opt_val)
        if entity.source_format == "parquet" and entity.schema_evolution:
            reader = reader.option("mergeSchema", "true")
        return reader.load(source_path)

    def _read_local_windows_source(self, entity: EntityConfig, source_dir: Path) -> DataFrame:
        """Read local JSON/CSV/Parquet into Spark DataFrames when winutils.exe is absent."""
        import csv

        files = sorted(
            p for p in source_dir.rglob("*") if p.is_file() and not p.name.startswith(".")
        )
        if not files:
            raise FileNotFoundError(f"No source files found under {source_dir}")

        if entity.source_format == "json":
            rows: list[dict[str, object]] = []
            for file_path in files:
                for raw_line in file_path.read_text(encoding="utf-8").splitlines():
                    stripped = raw_line.strip()
                    if stripped:
                        rows.append(json.loads(stripped))
            return self._dicts_to_spark_df(rows)

        if entity.source_format == "csv":
            infer = entity.source_options.get("inferSchema", "false").lower() == "true"
            csv_rows: list[dict[str, object]] = []
            for file_path in files:
                with file_path.open("r", encoding="utf-8", newline="") as fh:
                    reader = csv.DictReader(fh)
                    for row in reader:
                        parsed: dict[str, object] = {}
                        for k, v in row.items():
                            parsed[k] = self._parse_csv_scalar(v) if infer else v
                        csv_rows.append(parsed)
            return self._dicts_to_spark_df(csv_rows)

        if entity.source_format == "parquet":
            return self._read_parquet_via_pyarrow(source_dir)

        raise ValueError(f"Unsupported local source_format: {entity.source_format}")

    @staticmethod
    def _parse_csv_scalar(value: str | None) -> object:
        if value is None or value == "":
            return None
        lowered = value.lower()
        if lowered == "true":
            return True
        if lowered == "false":
            return False
        try:
            return int(value)
        except ValueError:
            pass
        try:
            return float(value)
        except ValueError:
            return value

    def _dicts_to_spark_df(self, rows: list[dict[str, object]]) -> DataFrame:
        if not rows:
            return self.spark.createDataFrame([], StructType([]))
        ordered_keys: list[str] = []
        seen: set[str] = set()
        for row in rows:
            for k in row:
                if k not in seen:
                    seen.add(k)
                    ordered_keys.append(k)

        fields: list[StructField] = []
        for k in ordered_keys:
            non_null = [r[k] for r in rows if r.get(k) is not None]
            dtype: DataType
            if not non_null:
                dtype = StringType()
            elif all(isinstance(v, bool) for v in non_null):
                dtype = BooleanType()
            elif all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
                dtype = LongType()
            elif all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
                dtype = DoubleType()
            else:
                dtype = StringType()
            fields.append(StructField(k, dtype, nullable=True))

        normalized: list[dict[str, object]] = []
        for row in rows:
            item: dict[str, object] = {}
            for f in fields:
                val = row.get(f.name)
                if val is not None:
                    if isinstance(f.dataType, DoubleType) and isinstance(val, int):
                        val = float(val)
                    elif isinstance(f.dataType, StringType) and not isinstance(val, str):
                        val = str(val)
                item[f.name] = val
            normalized.append(item)

        return self.spark.createDataFrame(normalized, schema=StructType(fields))

    @staticmethod
    def _open_unified_parquet_dataset(path: Path) -> tuple[object, object]:
        import pyarrow as pa
        import pyarrow.dataset as ds

        probe = ds.dataset(str(path), format="parquet", partitioning="hive")
        schemas = [frag.physical_schema for frag in probe.get_fragments()]
        if probe.partitioning and probe.partitioning.schema:
            schemas.append(probe.partitioning.schema)
        unified_schema = pa.unify_schemas(schemas)
        dataset = ds.dataset(
            str(path),
            format="parquet",
            partitioning="hive",
            schema=unified_schema,
        )
        return dataset, unified_schema

    def _read_parquet_via_pyarrow(self, path: Path) -> DataFrame:
        dataset, unified_schema = self._open_unified_parquet_dataset(path)
        rows = dataset.to_table().to_pylist()
        schema = self._pyarrow_schema_to_spark(unified_schema)
        return self.spark.createDataFrame(rows, schema=schema)

    @staticmethod
    def _pyarrow_schema_to_spark(pa_schema: object) -> StructType:
        fields = [
            StructField(f.name, _arrow_type_to_spark(f.type), nullable=True)
            for f in pa_schema
        ]
        return StructType(fields)

    def read_target(self, target_path: str | Path) -> DataFrame:
        """Read a persisted Bronze table (used in downstream steps and tests)."""
        target_str = str(target_path)
        if _needs_windows_local_io(target_str) and self.output_format == "parquet":
            return self._read_parquet_via_pyarrow(Path(target_path))
        reader = self.spark.read.format(self.output_format)
        if self.output_format == "parquet":
            reader = reader.option("mergeSchema", "true")
        return reader.load(target_str)

    @staticmethod
    def apply_watermark_filter(
        df: DataFrame,
        watermark_column: str,
        last_watermark: str | None,
    ) -> DataFrame:
        """Filter DataFrame rows strictly newer than last_watermark."""
        if not last_watermark:
            return df
        return df.filter(F.col(watermark_column).cast("string") > F.lit(str(last_watermark)))

    @staticmethod
    def align_schema(
        incoming_df: DataFrame,
        existing_schema: StructType | None,
        allow_evolution: bool,
    ) -> tuple[DataFrame, list[str]]:
        """Align incoming DataFrame against an existing target schema.

        When allow_evolution is True, new columns are preserved and any target columns
        absent from the incoming batch are backfilled as NULL with target types.
        When allow_evolution is False, unexpected new columns raise a ValueError.
        """
        if existing_schema is None:
            return incoming_df, []

        existing_fields = {f.name: f for f in existing_schema.fields}
        incoming_fields = {f.name: f for f in incoming_df.schema.fields}

        new_columns = [
            name
            for name in incoming_fields
            if name not in existing_fields and name not in MetadataLoader.AUDIT_COLUMNS
        ]

        if new_columns and not allow_evolution:
            raise ValueError(
                f"Schema evolution disabled; unexpected columns detected: {new_columns}"
            )

        aligned_df = incoming_df
        for col_name, field_def in existing_fields.items():
            if col_name not in incoming_fields and col_name not in MetadataLoader.AUDIT_COLUMNS:
                aligned_df = aligned_df.withColumn(col_name, F.lit(None).cast(field_def.dataType))

        return aligned_df, new_columns

    @staticmethod
    def add_audit_columns(
        df: DataFrame,
        batch_id: str,
        fallback_source: str = "in-memory",
    ) -> DataFrame:
        """Attach standard Lakehouse audit metadata columns."""
        source_file_expr = F.when(
            F.length(F.input_file_name()) > 0, F.input_file_name()
        ).otherwise(F.lit(fallback_source))

        return (
            df.withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_source_file", source_file_expr)
        )

    def _get_existing_schema(self, target_path: Path) -> StructType | None:
        if not target_path.exists():
            return None
        has_files = any(
            p.is_file() and not p.name.startswith(".") and p.name != "_SUCCESS"
            for p in target_path.rglob("*")
        )
        if not has_files:
            return None
        if _needs_windows_local_io(str(target_path)) and self.output_format == "parquet":
            _, unified_schema = self._open_unified_parquet_dataset(target_path)
            return self._pyarrow_schema_to_spark(unified_schema)

        reader = self.spark.read.format(self.output_format)
        if self.output_format == "parquet":
            reader = reader.option("mergeSchema", "true")
        return reader.load(str(target_path)).schema

    def _write_target(
        self,
        enriched_df: DataFrame,
        target_path: Path,
        write_mode: str,
        entity: EntityConfig,
    ) -> None:
        if _needs_windows_local_io(str(target_path)) and self.output_format == "parquet":
            import pyarrow as pa
            import pyarrow.parquet as pq

            if write_mode == "overwrite" and target_path.exists():
                shutil.rmtree(target_path)
            target_path.mkdir(parents=True, exist_ok=True)
            rows = [row.asDict(recursive=True) for row in enriched_df.collect()]
            table = pa.Table.from_pylist(rows)
            pq.write_to_dataset(
                table,
                root_path=str(target_path),
                partition_cols=entity.partition_by or None,
            )
            return

        writer = enriched_df.write.format(self.output_format).mode(write_mode)
        if self.output_format == "delta" and entity.schema_evolution:
            writer = writer.option("mergeSchema", "true")
        if entity.partition_by:
            writer = writer.partitionBy(*entity.partition_by)
        target_path.mkdir(parents=True, exist_ok=True)
        writer.save(str(target_path))

    def ingest_entity(
        self,
        entity: EntityConfig,
        landing_root: str | Path,
        output_root: str | Path,
        batch_id: str | None = None,
    ) -> IngestionResult:
        """Execute end-to-end Bronze ingestion for a single configured entity."""
        resolved_batch_id = batch_id or str(uuid.uuid4())
        target_path = Path(output_root) / entity.target_table

        raw_df = self.read_source(entity, landing_root)
        records_read = raw_df.count()

        prev_watermark: str | None = None
        filtered_df = raw_df
        if entity.load_type == "incremental" and entity.watermark_column:
            prev_watermark = self.watermark_store.get_watermark(entity.entity_name)
            filtered_df = self.apply_watermark_filter(
                raw_df, entity.watermark_column, prev_watermark
            )

        existing_schema = self._get_existing_schema(target_path)
        aligned_df, evolved_columns = self.align_schema(
            filtered_df,
            existing_schema=existing_schema,
            allow_evolution=entity.schema_evolution,
        )

        records_to_write = aligned_df.count()
        if records_to_write == 0:
            return IngestionResult(
                entity_name=entity.entity_name,
                batch_id=resolved_batch_id,
                status="NO_NEW_DATA",
                records_read=records_read,
                records_written=0,
                previous_watermark=prev_watermark,
                new_watermark=prev_watermark,
                evolved_columns=evolved_columns,
                target_path=str(target_path),
            )

        enriched_df = self.add_audit_columns(
            aligned_df,
            batch_id=resolved_batch_id,
            fallback_source=str(Path(landing_root) / entity.source_subpath),
        )

        write_mode = "overwrite" if entity.load_type == "full" else "append"
        self._write_target(enriched_df, target_path, write_mode, entity)

        new_watermark = prev_watermark
        if entity.load_type == "incremental" and entity.watermark_column:
            max_row = aligned_df.agg(
                F.max(F.col(entity.watermark_column).cast("string")).alias("max_wm")
            ).collect()[0]
            if max_row["max_wm"] is not None:
                new_watermark = str(max_row["max_wm"])
                self.watermark_store.update_watermark(
                    entity_name=entity.entity_name,
                    watermark_column=entity.watermark_column,
                    new_watermark=new_watermark,
                    batch_id=resolved_batch_id,
                )

        return IngestionResult(
            entity_name=entity.entity_name,
            batch_id=resolved_batch_id,
            status="SUCCEEDED",
            records_read=records_read,
            records_written=records_to_write,
            previous_watermark=prev_watermark,
            new_watermark=new_watermark,
            evolved_columns=evolved_columns,
            target_path=str(target_path),
        )

    def run_all(
        self,
        config_path: str | Path,
        landing_root: str | Path,
        output_root: str | Path,
        batch_id: str | None = None,
    ) -> list[IngestionResult]:
        """Run ingestion for every enabled entity in the metadata configuration."""
        configs = load_ingestion_configs(config_path)
        resolved_batch_id = batch_id or str(uuid.uuid4())
        return [
            self.ingest_entity(
                entity=cfg,
                landing_root=landing_root,
                output_root=output_root,
                batch_id=resolved_batch_id,
            )
            for cfg in configs
        ]


def build_spark_session(app_name: str = "MetadataLakehouseLoader") -> SparkSession:
    """Create a local or cluster SparkSession configured for Lakehouse ingestion."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    if os.name == "nt":
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        builder = (
            builder.master("local[2]")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2")
        )
    return builder.getOrCreate()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Metadata-driven Lakehouse Bronze loader.")
    parser.add_argument("--config", default="config/ingestion_config.json")
    parser.add_argument("--landing-root", default="data/landing")
    parser.add_argument("--output-root", default="data/bronze")
    parser.add_argument("--watermark-state", default="data/state/watermarks.json")
    parser.add_argument("--output-format", default="parquet", choices=["parquet", "delta"])
    parser.add_argument("--catalog", default="dev_lakehouse", help="Target Unity Catalog name.")
    args = parser.parse_args(argv)

    spark = build_spark_session()
    try:
        store = WatermarkStore(args.watermark_state)
        loader = MetadataLoader(spark, store, output_format=args.output_format)
        results = loader.run_all(
            config_path=args.config,
            landing_root=args.landing_root,
            output_root=args.output_root,
        )
        print(json.dumps([r.__dict__ for r in results], indent=2))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
