"""Rebuild the Gold analytical metrics table from the committed Silver snapshot."""

from __future__ import annotations

import os

from kafka_to_bronze import create_spark_session
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_daily_metrics(silver_snapshot: DataFrame) -> DataFrame:
    """Aggregate valid Silver events by event date, type, and currency."""
    valid_events = silver_snapshot.filter(F.col("is_valid"))
    currency = F.when(
        F.col("event_type") == "purchase",
        F.coalesce(F.col("property_currency"), F.lit("UNKNOWN")),
    ).otherwise(F.lit("N/A"))

    metrics = (
        valid_events.withColumn("currency", currency)
        .groupBy("event_date", "event_type", "currency")
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.countDistinct("property_user_id").alias("unique_users"),
            F.countDistinct("property_session_id").alias("unique_sessions"),
            F.sum(F.when(F.col("event_type") == "purchase", F.lit(1)).otherwise(F.lit(0))).alias(
                "purchase_count"
            ),
            F.sum(
                F.when(F.col("event_type") == "purchase", F.col("property_amount")).otherwise(
                    F.lit(0.0)
                )
            ).alias("purchase_amount"),
            F.avg(
                F.when(
                    F.col("event_type") == "view",
                    F.col("property_duration"),
                )
            ).alias("average_view_duration_seconds"),
        )
        .withColumn("updated_at", F.current_timestamp())
        .withColumn(
            "metric_key",
            F.concat_ws(
                "|",
                F.col("event_date").cast("string"),
                F.col("event_type"),
                F.col("currency"),
            ),
        )
    )
    return metrics


def refresh_gold_snapshot(
    spark: SparkSession,
    silver_path: str,
    gold_path: str,
) -> None:
    """Recompute Gold from Silver and verify its event totals before writing."""
    silver_snapshot = spark.read.format("hudi").load(silver_path)
    valid_events = silver_snapshot.filter(F.col("is_valid"))
    metrics = build_daily_metrics(silver_snapshot)

    expected_event_count = valid_events.count()
    actual_event_count = (
        metrics.agg(F.sum("event_count").alias("event_count")).first()["event_count"] or 0
    )
    if actual_event_count != expected_event_count:
        raise RuntimeError(
            f"Gold consistency check failed: expected {expected_event_count} events, "
            f"aggregated {actual_event_count}"
        )
    if metrics.isEmpty():
        return

    options = {
        "hoodie.table.name": "gold_daily_event_metrics",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "insert_overwrite_table",
        "hoodie.datasource.write.recordkey.field": "metric_key",
        "hoodie.datasource.write.precombine.field": "updated_at",
        "hoodie.datasource.write.partitionpath.field": "event_date",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "true",
    }
    metrics.write.format("hudi").options(**options).mode("append").save(gold_path)


def main() -> None:
    """Refresh the Gold snapshot once from the latest committed Silver table."""
    silver_path = os.getenv("SILVER_PATH", "s3a://datalake/silver/events")
    gold_path = os.getenv("GOLD_PATH", "s3a://datalake/gold/daily-event-metrics")
    spark = create_spark_session("silver-to-gold")
    try:
        refresh_gold_snapshot(spark, silver_path, gold_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
