"""Local PySpark unit tests for the metadata-driven Lakehouse ingestion framework."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from scripts.generate_sample_data import generate_all, generate_orders

from ingestion.metadata_loader import (
    EntityConfig,
    MetadataLoader,
    WatermarkStore,
    load_ingestion_configs,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("MetadataLoaderUnitTests")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_load_ingestion_configs_filters_disabled(tmp_path: Path) -> None:
    config_file = tmp_path / "ingestion_config.json"
    config_file.write_text(
        json.dumps(
            {
                "entities": [
                    {
                        "entity_name": "orders",
                        "source_format": "json",
                        "source_subpath": "orders",
                        "target_table": "bronze_orders",
                        "load_type": "incremental",
                        "watermark_column": "updated_at",
                        "enabled": True,
                    },
                    {
                        "entity_name": "legacy_events",
                        "source_format": "csv",
                        "source_subpath": "legacy",
                        "target_table": "bronze_legacy",
                        "load_type": "full",
                        "enabled": False,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    configs = load_ingestion_configs(config_file)
    assert len(configs) == 1
    assert configs[0].entity_name == "orders"


def test_incremental_watermark_and_audit_columns(spark: SparkSession, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    bronze = tmp_path / "bronze"
    wm_file = tmp_path / "state" / "watermarks.json"

    generate_all(landing, include_evolved_batch=False)

    store = WatermarkStore(wm_file)
    loader = MetadataLoader(spark, store, output_format="parquet")

    orders_cfg = EntityConfig(
        entity_name="orders",
        source_format="json",
        source_subpath="orders",
        target_table="bronze_orders",
        load_type="incremental",
        watermark_column="updated_at",
        partition_by=["order_date"],
        schema_evolution=True,
    )

    # First run ingests all 3 initial records
    res1 = loader.ingest_entity(orders_cfg, landing, bronze, batch_id="batch-001")
    assert res1.status == "SUCCEEDED"
    assert res1.records_written == 3
    assert res1.new_watermark == "2026-12-02T14:45:00Z"

    df1 = loader.read_target(bronze / "bronze_orders")
    assert df1.count() == 3
    for audit_col in ("_ingested_at", "_batch_id", "_source_file"):
        assert audit_col in df1.columns
    assert {r["_batch_id"] for r in df1.select("_batch_id").collect()} == {"batch-001"}

    # Re-running with no new landing files skips writes idempotently
    res_noop = loader.ingest_entity(orders_cfg, landing, bronze, batch_id="batch-002")
    assert res_noop.status == "NO_NEW_DATA"
    assert res_noop.records_written == 0

    # Adding batch 2 with a new evolved column ('promo_code')
    generate_orders(landing, include_evolved_batch=True)
    res2 = loader.ingest_entity(orders_cfg, landing, bronze, batch_id="batch-003")
    assert res2.status == "SUCCEEDED"
    assert res2.records_written == 2
    assert res2.previous_watermark == "2026-12-02T14:45:00Z"
    assert res2.new_watermark == "2026-12-03T11:20:00Z"
    assert res2.evolved_columns == ["promo_code"]

    df_all = loader.read_target(bronze / "bronze_orders")
    assert df_all.count() == 5
    assert "promo_code" in df_all.columns


def test_strict_schema_rejects_unexpected_columns(spark: SparkSession, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    bronze = tmp_path / "bronze"
    wm_file = tmp_path / "state" / "watermarks.json"
    products_dir = landing / "products"
    products_dir.mkdir(parents=True)

    (products_dir / "products.json").write_text(
        json.dumps({"product_id": "P1", "sku": "S1", "unit_price": 10.0}) + "\n",
        encoding="utf-8",
    )

    store = WatermarkStore(wm_file)
    loader = MetadataLoader(spark, store, output_format="parquet")
    strict_cfg = EntityConfig(
        entity_name="products",
        source_format="json",
        source_subpath="products",
        target_table="bronze_products",
        load_type="full",
        schema_evolution=False,
    )

    res1 = loader.ingest_entity(strict_cfg, landing, bronze, batch_id="b1")
    assert res1.records_written == 1

    # Add unexpected column to source
    (products_dir / "products.json").write_text(
        json.dumps({"product_id": "P1", "sku": "S1", "unit_price": 10.0, "unexpected": "x"}) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Schema evolution disabled"):
        loader.ingest_entity(strict_cfg, landing, bronze, batch_id="b2")


def test_full_config_pipeline_execution(spark: SparkSession, tmp_path: Path) -> None:
    landing = tmp_path / "landing"
    bronze = tmp_path / "bronze"
    wm_file = tmp_path / "state" / "watermarks.json"
    generate_all(landing, include_evolved_batch=False)

    repo_config = Path(__file__).resolve().parents[1] / "config" / "ingestion_config.json"
    store = WatermarkStore(wm_file)
    loader = MetadataLoader(spark, store, output_format="parquet")

    results = loader.run_all(repo_config, landing, bronze, batch_id="full-run-01")
    assert len(results) == 3
    assert all(r.status == "SUCCEEDED" for r in results)
    assert {r.entity_name: r.records_written for r in results} == {
        "orders": 3,
        "customers": 4,
        "products": 3,
    }
