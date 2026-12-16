"""Build Gold product and churn snapshots and publish them for Superset."""

import logging
import os
from uuid import uuid4

from churn import build_churn_outputs
from kafka_to_bronze import create_spark_session
from product_metrics import analytics_events, build_product_metrics
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def publish_dashboard_tables(connection, tables, jdbc_options, run_id):
    """Stage Spark outputs, then publish all dashboard tables in one transaction."""
    statement = connection.createStatement()
    staged = {}
    try:
        for table, (frame, _) in tables.items():
            staging = f"stage_{table}_{run_id}"
            staged[table] = staging
            frame.coalesce(4).write.format("jdbc").options(**jdbc_options, dbtable=staging).mode(
                "error"
            ).save()

        connection.setAutoCommit(False)
        for table, staging in staged.items():
            statement.executeUpdate(f'CREATE TABLE IF NOT EXISTS "{table}" (LIKE "{staging}")')
            statement.executeUpdate(f'DELETE FROM "{table}"')
            statement.executeUpdate(f'INSERT INTO "{table}" SELECT * FROM "{staging}"')
        connection.commit()
    except Exception:
        if not connection.getAutoCommit():
            connection.rollback()
        raise
    finally:
        connection.setAutoCommit(True)
        try:
            for staging in staged.values():
                statement.executeUpdate(f'DROP TABLE IF EXISTS "{staging}"')
        finally:
            statement.close()


def write_gold(frame: DataFrame, destination: str, name: str, key: str) -> None:
    (
        frame.write.format("hudi")
        .options(
            **{
                "hoodie.table.name": name,
                "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
                "hoodie.datasource.write.operation": "insert_overwrite_table",
                "hoodie.datasource.write.recordkey.field": key,
                "hoodie.datasource.write.precombine.field": key,
                "hoodie.datasource.write.partitionpath.field": "",
                "hoodie.datasource.write.keygenerator.class": (
                    "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
                ),
            }
        )
        .mode("append")
        .save(destination)
    )


def main() -> str:
    logging.basicConfig(level=logging.INFO)
    spark = create_spark_session("publish-product-analytics")
    try:
        jdbc_options = {
            "url": os.environ["ANALYTICS_JDBC_URL"],
            "user": os.environ["ANALYTICS_DB_USER"],
            "password": os.environ["ANALYTICS_DB_PASSWORD"],
            "driver": "org.postgresql.Driver",
        }
        jvm = spark.sparkContext._jvm
        credentials = jvm.java.util.Properties()
        credentials.setProperty("user", jdbc_options["user"])
        credentials.setProperty("password", jdbc_options["password"])
        connection = jvm.org.postgresql.Driver().connect(jdbc_options["url"], credentials)
        try:
            lock = connection.createStatement()
            try:
                result = lock.executeQuery("SELECT pg_try_advisory_lock(110030)")
                result.next()
                if not result.getBoolean(1):
                    raise RuntimeError("Another analytics refresh is already running.")
            finally:
                lock.close()

            silver_path = os.environ["SILVER_PATH"]
            gold_root = os.environ["ANALYTICS_GOLD_ROOT"].rstrip("/")
            run_id = uuid4().hex[:12]
            silver = spark.read.format("hudi").load(silver_path)
            events = analytics_events(silver).filter(F.col("event_date").isNotNull()).cache()
            try:
                bounds = events.agg(F.min("event_date"), F.max("event_date")).first()
                first_date, as_of = bounds
                if as_of is None:
                    raise RuntimeError("Silver contains no valid events. Publish events first.")

                tables = build_product_metrics(events, as_of)
                risk, evaluation = build_churn_outputs(
                    events, first_date, as_of, f"{gold_root}/models/churn/{as_of}/{run_id}"
                )
                tables["churn_risk"] = (risk, "user_id")
                tables["churn_evaluation"] = (evaluation, "as_of")

                for name, (frame, key) in tables.items():
                    if not frame.isEmpty():
                        write_gold(frame, f"{gold_root}/{name}", name, key)
                publish_dashboard_tables(connection, tables, jdbc_options, run_id)
                logging.info("Published dashboard data through %s.", as_of)
            finally:
                events.unpersist()
        finally:
            connection.close()
    finally:
        spark.stop()
    return as_of.isoformat()


if __name__ == "__main__":
    print(f"ANALYTICS_AS_OF={main()}", flush=True)
