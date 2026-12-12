"""Process Bronze events into Silver and Gold Hudi tables."""

from __future__ import annotations

import os
import time

from kafka_to_bronze import bronze_filesystem, create_spark_session
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window
from schemas.event_contract import event_validator, validated_event_json
from silver_to_gold import refresh_gold_snapshot

BRONZE_SCHEMA = StructType(
    [
        StructField("raw_event", StringType()),
        StructField("kafka_key", StringType()),
        StructField("kafka_topic", StringType()),
        StructField("kafka_partition", IntegerType()),
        StructField("kafka_offset", LongType()),
        StructField("kafka_timestamp", TimestampType()),
        StructField("ingested_at", TimestampType()),
        StructField("ingestion_date", DateType()),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("session_id", StringType()),
        StructField("event_type", StringType()),
        StructField("timestamp", StringType()),
        StructField(
            "properties",
            StructType(
                [
                    StructField("user_id", StringType()),
                    StructField("session_id", StringType()),
                    StructField("page_url", StringType()),
                    StructField("element", StringType()),
                    StructField("duration", IntegerType()),
                    StructField("product_id", StringType()),
                    StructField("amount", DoubleType()),
                    StructField("currency", StringType()),
                    StructField("method", StringType()),
                ]
            ),
        ),
    ]
)


def normalize_bronze_batch(bronze_batch: DataFrame) -> DataFrame:
    """Parse and normalize events while retaining invalid records for audit."""
    validate_json = F.udf(validated_event_json, StringType())
    parsed = bronze_batch.withColumn("_validated_json", validate_json("raw_event")).withColumn(
        "_event",
        F.from_json(F.coalesce(F.col("_validated_json"), F.col("raw_event")), EVENT_SCHEMA),
    )
    event_type = F.lower(F.trim(F.col("_event.event_type")))
    normalized = parsed.select(
        F.trim(F.col("_event.event_id")).alias("event_id"),
        F.when(event_type == "screen_view", F.lit("view"))
        .otherwise(event_type)
        .alias("event_type"),
        F.try_to_timestamp(F.col("_event.timestamp")).alias("event_timestamp"),
        F.coalesce(F.col("_event.user_id"), F.col("_event.properties.user_id")).alias(
            "property_user_id"
        ),
        F.coalesce(F.col("_event.session_id"), F.col("_event.properties.session_id")).alias(
            "property_session_id"
        ),
        F.col("_event.properties.page_url").alias("property_page_url"),
        F.col("_event.properties.element").alias("property_element"),
        F.col("_event.properties.duration").alias("property_duration"),
        F.col("_event.properties.product_id").alias("property_product_id"),
        F.col("_event.properties.amount").alias("property_amount"),
        F.upper(F.trim(F.col("_event.properties.currency"))).alias("property_currency"),
        F.col("_event.properties.method").alias("property_method"),
        F.col("raw_event"),
        F.col("kafka_key"),
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        F.col("ingested_at"),
        F.col("ingestion_date"),
        F.col("_validated_json").isNotNull().alias("_schema_valid"),
    )

    normalized = normalized.withColumn(
        "is_valid",
        F.col("_schema_valid") & (F.length("event_id") > 0) & F.col("event_timestamp").isNotNull(),
    ).withColumn(
        "event_date",
        F.coalesce(
            F.to_date("event_timestamp"),
            F.col("ingestion_date"),
            F.to_date("ingested_at"),
        ),
    )

    record_key = F.when(F.col("is_valid"), F.col("event_id")).otherwise(
        F.concat_ws(
            "-",
            F.lit("invalid"),
            F.col("kafka_topic"),
            F.col("kafka_partition").cast("string"),
            F.col("kafka_offset").cast("string"),
        )
    )
    return (
        normalized.withColumn("_record_key", record_key)
        .drop("_schema_valid")
        .withColumn("device", F.when(F.col("is_valid"), F.get_json_object("raw_event", "$.device")))
        .withColumn("screen", F.when(F.col("is_valid"), F.get_json_object("raw_event", "$.screen")))
    )


def _hudi_options(
    table_name: str,
    record_key: str,
    precombine_field: str,
    partition_field: str,
    operation: str = "upsert",
) -> dict[str, str]:
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": operation,
        "hoodie.index.type": "GLOBAL_BLOOM",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine_field,
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "true",
    }


def _write_hudi(
    batch: DataFrame,
    path: str,
    options: dict[str, str],
) -> None:
    batch.write.format("hudi").options(**options).mode("append").save(path)


def _write_silver_batch(
    bronze_batch: DataFrame,
    silver_path: str,
) -> None:
    silver_records = normalize_bronze_batch(bronze_batch)
    window = Window.partitionBy("_record_key").orderBy(
        F.col("ingested_at").desc(),
        F.col("kafka_timestamp").desc(),
        F.col("kafka_partition").desc(),
        F.col("kafka_offset").desc(),
    )
    silver_records = (
        silver_records.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )
    _write_hudi(
        silver_records,
        silver_path,
        _hudi_options("silver_events", "_record_key", "ingested_at", "event_date"),
    )


def process_bronze_batch(
    bronze_batch: DataFrame,
    _batch_id: int,
    spark: SparkSession,
    silver_path: str,
    gold_path: str,
) -> None:
    """Upsert one Bronze microbatch, then refresh Gold from committed Silver."""
    _write_silver_batch(bronze_batch, silver_path)
    refresh_gold_snapshot(spark, silver_path, gold_path)


def start_silver_processing(spark: SparkSession) -> None:
    """Consume Bronze Parquet files and maintain the Silver and Gold Hudi tables."""
    event_validator()
    bronze_path = os.getenv("BRONZE_PATH", "s3a://datalake/bronze/events")
    checkpoint_path = os.getenv(
        "SILVER_CHECKPOINT_PATH",
        "s3a://datalake/checkpoints/bronze-to-silver",
    )
    silver_path = os.getenv("SILVER_PATH", "s3a://datalake/silver/events")
    gold_path = os.getenv("GOLD_PATH", "s3a://datalake/gold/daily-event-metrics")

    filesystem, path = bronze_filesystem(spark, bronze_path)
    timeout = int(os.getenv("BRONZE_PATH_WAIT_SECONDS", "300"))
    deadline = time.monotonic() + timeout
    while not filesystem.exists(path):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Bronze output path {bronze_path} did not appear after {timeout}s")
        time.sleep(min(2, remaining))

    bronze_stream = (
        spark.readStream.format("parquet")
        .schema(BRONZE_SCHEMA)
        .option("maxFilesPerTrigger", os.getenv("BRONZE_MAX_FILES_PER_TRIGGER", "1000"))
        .load(bronze_path)
    )

    query = (
        bronze_stream.writeStream.foreachBatch(
            lambda batch, batch_id: process_bronze_batch(
                batch,
                batch_id,
                spark,
                silver_path,
                gold_path,
            )
        )
        .option("checkpointLocation", checkpoint_path)
        .start()
    )
    query.awaitTermination()


def main() -> None:
    spark = create_spark_session("bronze-to-silver")
    try:
        start_silver_processing(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
