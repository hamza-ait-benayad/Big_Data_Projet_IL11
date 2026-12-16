"""Compute product metrics from a committed Silver snapshot."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def analytics_events(silver: DataFrame) -> DataFrame:
    """Read screen and device from legacy payloads when structured values are absent."""
    events = silver.filter(F.col("is_valid") & F.col("property_user_id").isNotNull())
    for field in ("screen", "device"):
        legacy_value = F.get_json_object("raw_event", f"$.{field}")
        value = F.coalesce(F.col(field), legacy_value) if field in silver.columns else legacy_value
        events = events.withColumn(field, value)
    return events.select(
        "event_date",
        "event_timestamp",
        "event_type",
        F.col("property_user_id").alias("user_id"),
        F.col("property_session_id").alias("session_id"),
        "screen",
        "device",
    )


def cohort_retention(events: DataFrame, as_of: date) -> DataFrame:
    activity = events.select("user_id", "event_date").distinct()
    cohorts = activity.groupBy("user_id").agg(F.min("event_date").alias("cohort_date"))
    horizons = (
        cohorts.withColumn(
            "days_after_first_use", F.explode(F.array(*(F.lit(n) for n in (1, 7, 30))))
        )
        .withColumn("return_date", F.date_add("cohort_date", F.col("days_after_first_use")))
        .filter(F.col("return_date") <= F.lit(as_of))
    )
    returned = activity.select("user_id", F.col("event_date").alias("return_date")).withColumn(
        "returned", F.lit(1)
    )
    return (
        horizons.join(returned, ["user_id", "return_date"], "left")
        .groupBy("cohort_date", "days_after_first_use")
        .agg(
            F.count("*").alias("cohort_users"),
            F.count("returned").alias("returning_users"),
        )
        .withColumn("retention_pct", 100.0 * F.col("returning_users") / F.col("cohort_users"))
        .withColumn("metric_key", F.concat_ws("|", "cohort_date", "days_after_first_use"))
    )


def build_product_metrics(events: DataFrame, as_of: date) -> dict[str, tuple[DataFrame, str]]:
    session = F.when(F.col("session_id").isNotNull(), F.struct("user_id", "session_id"))
    daily = events.groupBy("event_date").agg(
        F.countDistinct("user_id").alias("active_users"),
        F.countDistinct(session).alias("sessions"),
        F.count("*").alias("events"),
    )
    monthly = (
        events.withColumn("activity_month", F.trunc("event_date", "month"))
        .groupBy("activity_month")
        .agg(F.countDistinct("user_id").alias("active_users"))
    )
    screens = (
        events.filter(F.col("event_type").isin("view", "screen_view") & F.col("screen").isNotNull())
        .groupBy("event_date", "screen")
        .agg(F.count("*").alias("views"), F.countDistinct("user_id").alias("viewers"))
        .withColumn("metric_key", F.concat_ws("|", "event_date", "screen"))
    )
    devices = (
        events.filter(F.col("device").isNotNull())
        .groupBy("event_date", "device")
        .agg(F.countDistinct("user_id").alias("active_users"))
        .withColumn("metric_key", F.concat_ws("|", "event_date", "device"))
    )
    event_types = (
        events.groupBy("event_date", "event_type")
        .agg(F.count("*").alias("events"))
        .withColumn("metric_key", F.concat_ws("|", "event_date", "event_type"))
    )
    return {
        "daily_activity": (daily, "event_date"),
        "monthly_activity": (monthly, "activity_month"),
        "cohort_retention": (cohort_retention(events, as_of), "metric_key"),
        "screen_views": (screens, "metric_key"),
        "device_activity": (devices, "metric_key"),
        "event_categories": (event_types, "metric_key"),
    }
