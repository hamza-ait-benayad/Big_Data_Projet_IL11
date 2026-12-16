"""Print a small, readable sample from the Bronze, Silver, and Gold layers."""

from __future__ import annotations

import argparse
import os

from kafka_to_bronze import create_spark_session
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PREVIEW_COLUMNS = {
    "bronze": ("kafka_offset", "kafka_timestamp", "ingested_at", "raw_event"),
    "silver": (
        "event_id",
        "event_type",
        "event_timestamp",
        "property_user_id",
        "is_valid",
        "event_date",
        "kafka_offset",
    ),
    "gold": (
        "event_date",
        "event_type",
        "currency",
        "event_count",
        "unique_users",
        "unique_sessions",
        "purchase_count",
        "purchase_amount",
        "average_view_duration_seconds",
    ),
}


def load_layer(spark: SparkSession, layer: str) -> DataFrame:
    """Read Bronze as Parquet and Silver/Gold as Hudi snapshots."""
    if layer == "bronze":
        path = os.getenv("BRONZE_PATH", "s3a://datalake/bronze/events")
        return spark.read.parquet(path)
    if layer == "silver":
        path = os.getenv("SILVER_PATH", "s3a://datalake/silver/events")
    elif layer == "gold":
        path = os.getenv("GOLD_PATH", "s3a://datalake/gold/daily-event-metrics")
    else:
        raise ValueError(f"Unknown layer: {layer}")
    return spark.read.format("hudi").load(path)


def preview_layer(spark: SparkSession, layer: str, limit: int) -> None:
    """Print the schema and latest sample rows for one layer."""
    if limit < 1:
        raise ValueError("The row limit must be greater than zero")

    sample = load_layer(spark, layer).select(*PREVIEW_COLUMNS[layer])
    print(f"\n[{layer.upper()}]")
    sample.printSchema()

    if layer == "bronze":
        sample = sample.orderBy(F.col("kafka_offset").desc())
    elif layer == "silver":
        sample = sample.orderBy(
            F.col("ingested_at").desc(),
            F.col("kafka_offset").desc(),
        )
    else:
        sample = sample.orderBy(F.col("event_date").desc(), F.col("event_type"))

    sample.limit(limit).show(truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--layer",
        choices=("bronze", "silver", "gold", "all"),
        default="all",
        help="Layer to preview; defaults to all three",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Maximum number of rows to display per layer",
    )
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be greater than zero")

    spark = create_spark_session("preview-data-layers")
    try:
        layers = PREVIEW_COLUMNS if args.layer == "all" else (args.layer,)
        for layer in layers:
            preview_layer(spark, layer, args.limit)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
