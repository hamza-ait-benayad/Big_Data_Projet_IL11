"""Train and evaluate a 30-day inactivity model on chronological Silver data."""

import logging
from datetime import date, timedelta

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

WINDOW = timedelta(days=30)
FEATURES = (
    "recency_days",
    "session_count",
    "interaction_count",
    "purchase_count",
    "avg_session_seconds",
)
RISK_SCHEMA = (
    "user_id string, as_of date, last_activity date, recency_days int, session_count long, "
    "interaction_count long, purchase_count long, avg_session_seconds double, "
    "churn_probability double, risk_level string"
)
EVALUATION_SCHEMA = (
    "as_of date, train_cutoff date, evaluation_cutoff date, train_users long, "
    "evaluation_users long, observed_churn_pct double, roc_auc double, pr_auc double, "
    "model_path string"
)


def user_features(events: DataFrame, cutoff: date) -> DataFrame:
    history = events.filter(
        (F.col("event_date") > F.lit(cutoff - WINDOW)) & (F.col("event_date") <= F.lit(cutoff))
    )
    sessions = (
        history.filter(F.col("session_id").isNotNull())
        .groupBy("user_id", "session_id")
        .agg(
            (F.max("event_timestamp").cast("long") - F.min("event_timestamp").cast("long")).alias(
                "session_seconds"
            )
        )
        .groupBy("user_id")
        .agg(F.avg("session_seconds").alias("avg_session_seconds"))
    )
    return (
        history.groupBy("user_id")
        .agg(
            F.max("event_date").alias("last_activity"),
            F.countDistinct("session_id").alias("session_count"),
            F.count("*").alias("interaction_count"),
            F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchase_count"),
        )
        .join(sessions, "user_id", "left")
        .fillna(0.0, subset=["avg_session_seconds"])
        .withColumn("as_of", F.lit(cutoff))
        .withColumn("recency_days", F.datediff("as_of", "last_activity"))
    )


def labeled_users(events: DataFrame, cutoff: date) -> DataFrame:
    """Label only users who were active during the preceding feature window."""
    came_back = (
        events.filter(
            (F.col("event_date") > F.lit(cutoff)) & (F.col("event_date") <= F.lit(cutoff + WINDOW))
        )
        .select("user_id")
        .distinct()
        .withColumn("label", F.lit(0.0))
    )
    return (
        user_features(events, cutoff)
        .join(came_back, "user_id", "left")
        .fillna(1.0, subset=["label"])
    )


def build_churn_outputs(
    events: DataFrame, first_date: date, as_of: date, model_path: str
) -> tuple[DataFrame, DataFrame]:
    spark = events.sparkSession
    empty = (
        spark.createDataFrame([], RISK_SCHEMA),
        spark.createDataFrame([], EVALUATION_SCHEMA),
    )
    evaluation_cutoff = as_of - WINDOW
    train_cutoff = evaluation_cutoff - WINDOW
    if first_date > train_cutoff - timedelta(days=29):
        logging.warning("Churn training requires at least 90 calendar days of Silver history.")
        return empty

    training = labeled_users(events, train_cutoff).cache()
    evaluation = labeled_users(events, evaluation_cutoff).cache()
    try:
        train_counts = {
            row.label: row["count"] for row in training.groupBy("label").count().collect()
        }
        test_counts = {
            row.label: row["count"] for row in evaluation.groupBy("label").count().collect()
        }
        if len(train_counts) != 2 or len(test_counts) != 2:
            logging.warning(
                "Churn training and evaluation each require both returning and inactive users."
            )
            return empty

        model = Pipeline(
            stages=[
                VectorAssembler(inputCols=list(FEATURES), outputCol="features"),
                LogisticRegression(maxIter=50, regParam=0.1),
            ]
        ).fit(training)
        evaluated = model.transform(evaluation).cache()
        try:
            roc_auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(evaluated)
            pr_auc = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(evaluated)
        finally:
            evaluated.unpersist()
        model.write().save(model_path)
    finally:
        training.unpersist()
        evaluation.unpersist()

    evaluation_count = sum(test_counts.values())
    report = spark.createDataFrame(
        [
            (
                as_of,
                train_cutoff,
                evaluation_cutoff,
                sum(train_counts.values()),
                evaluation_count,
                100.0 * test_counts[1.0] / evaluation_count,
                roc_auc,
                pr_auc,
                model_path,
            )
        ],
        EVALUATION_SCHEMA,
    )
    churn_probability = F.udf(lambda probability: float(probability[1]), "double")
    risk = (
        model.transform(user_features(events, as_of))
        .withColumn("churn_probability", churn_probability("probability"))
        .withColumn(
            "risk_level",
            F.when(F.col("churn_probability") >= 2 / 3, "high")
            .when(F.col("churn_probability") >= 1 / 3, "medium")
            .otherwise("low"),
        )
        .select("user_id", "as_of", "last_activity", *FEATURES, "churn_probability", "risk_level")
    )
    return risk, report
