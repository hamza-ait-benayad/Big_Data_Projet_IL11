"""Copy Kafka events into the Bronze object store with Spark Structured Streaming.

The Bronze layer deliberately keeps the original Kafka value as a string. Parsing
and validation belong to the next layer, so changes to the producer schema do not
silently discard fields at ingestion time.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def create_spark_session(app_name: str = "kafka-to-bronze") -> SparkSession:
    """Build a Spark session configured to access MinIO through S3A."""
    endpoint = _required_env("MINIO_ENDPOINT")
    access_key = _required_env("MINIO_ACCESS_KEY")
    secret_key = _required_env("MINIO_SECRET_KEY")
    ssl_enabled = os.getenv("MINIO_SECURE", "false").lower() == "true"

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(ssl_enabled).lower())
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .getOrCreate()
    )


def bronze_filesystem(spark: SparkSession, bronze_path: str):
    """Resolve the Bronze path with Spark's S3A configuration."""
    path = spark._jvm.org.apache.hadoop.fs.Path(bronze_path)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()), path


def start_bronze_ingestion(spark: SparkSession) -> None:
    """Stream raw Kafka records to partitioned Parquet files in MinIO."""
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    topic = os.getenv("KAFKA_TOPIC", "evenements_app")
    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
    bronze_path = os.getenv("BRONZE_PATH", "s3a://datalake/bronze/events")
    checkpoint_path = os.getenv(
        "BRONZE_CHECKPOINT_PATH", "s3a://datalake/checkpoints/kafka-to-bronze"
    )
    filesystem, path = bronze_filesystem(spark, bronze_path)
    if not filesystem.mkdirs(path):
        raise RuntimeError(f"Could not initialize Bronze output path {bronze_path}")

    kafka_records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )

    # Keep the producer payload unchanged and retain Kafka coordinates for audit.
    bronze_records = kafka_records.select(
        F.col("value").cast("string").alias("raw_event"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    ).withColumn("ingestion_date", F.to_date("ingested_at"))

    query = (
        bronze_records.writeStream.format("parquet")
        .outputMode("append")
        .option("path", bronze_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("ingestion_date")
        .start()
    )
    query.awaitTermination()


def main() -> None:
    spark = create_spark_session()
    try:
        start_bronze_ingestion(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
