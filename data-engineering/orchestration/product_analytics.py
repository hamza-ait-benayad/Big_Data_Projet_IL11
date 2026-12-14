"""Schedule and verify the IL-11 Silver-to-dashboard batch."""

import logging
import os
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlsplit

import boto3
import psycopg2
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task
from botocore.config import Config

DASHBOARD_TABLES = [
    "daily_activity",
    "monthly_activity",
    "cohort_retention",
    "screen_views",
    "device_activity",
    "event_categories",
    "churn_risk",
    "churn_evaluation",
]


@task
def check_silver() -> None:
    silver = urlsplit(os.environ["SILVER_PATH"])
    prefix = silver.path.strip("/")
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, connect_timeout=10, read_timeout=20),
    )
    client.head_object(Bucket=silver.netloc, Key=f"{prefix}/.hoodie/hoodie.properties")
    logging.info("Silver Hudi table is available at %s.", os.environ["SILVER_PATH"])


@task
def verify_publication(published_date: str) -> None:
    expected_date = date.fromisoformat(published_date)
    with (
        closing(
            psycopg2.connect(
                os.environ["ANALYTICS_JDBC_URL"].removeprefix("jdbc:"),
                user=os.environ["ANALYTICS_DB_USER"],
                password=os.environ["ANALYTICS_DB_PASSWORD"],
                connect_timeout=10,
            )
        ) as connection,
        connection.cursor() as cursor,
    ):
        cursor.execute(
            """
            SELECT tablename FROM pg_catalog.pg_tables
            WHERE schemaname = 'public' AND tablename = ANY(%s)
            """,
            (DASHBOARD_TABLES,),
        )
        available = {name for (name,) in cursor}
        missing = set(DASHBOARD_TABLES) - available
        if missing:
            raise RuntimeError(f"Missing dashboard tables: {', '.join(sorted(missing))}")

        cursor.execute("SELECT MAX(event_date) FROM public.daily_activity")
        (actual_date,) = cursor.fetchone()
        if actual_date != expected_date:
            raise RuntimeError(
                f"Expected dashboard data through {expected_date}, got {actual_date}."
            )
    logging.info("All dashboard tables are available. Daily activity ends on %s.", expected_date)


with DAG(
    dag_id="il11_product_analytics",
    description="Refresh Gold KPIs, churn predictions, and the Superset data source.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["il11", "spark", "analytics"],
):
    refresh = BashOperator(
        task_id="refresh_product_analytics",
        bash_command=r"""
            set -euo pipefail
            output=$(mktemp)
            trap 'rm -f "$output"' EXIT
            /opt/spark/bin/spark-submit --master 'local[2]' \
                --conf spark.jars.ivy=/opt/spark/analytics-ivy \
                --conf spark.sql.shuffle.partitions=8 \
                /opt/spark/work-dir/src/streaming/publish_analytics.py | tee "$output"
            published_date=$(sed -n 's/^ANALYTICS_AS_OF=//p' "$output")
            test -n "$published_date"
            printf '%s\n' "$published_date"
        """,
        do_xcom_push=True,
        skip_on_exit_code=None,
        execution_timeout=timedelta(minutes=45),
    )
    check_silver() >> refresh
    verify_publication(refresh.output)
