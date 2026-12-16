"""Regression checks for product and churn calculations on local Spark."""

import unittest
from datetime import date, datetime

from churn import labeled_users
from product_metrics import analytics_events, build_product_metrics
from pyspark.sql import SparkSession


class ProductAnalyticsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("test-product-analytics")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_distinct_activity_and_mature_retention(self):
        first_day = date(2026, 1, 1)
        events = analytics_events(
            self.spark.createDataFrame(
                [
                    (
                        first_day,
                        datetime(2026, 1, 1, 9),
                        "view",
                        "u1",
                        "s1",
                        True,
                        '{"screen":"home","device":"iOS"}',
                    ),
                    (first_day, datetime(2026, 1, 1, 10), "purchase", "u1", "s1", True, "{}"),
                    (first_day, datetime(2026, 1, 1, 11), "click", "u2", None, True, "{}"),
                    (first_day, datetime(2026, 1, 1, 12), "click", "bad", "bad", False, "{}"),
                    (date(2026, 1, 2), datetime(2026, 1, 2, 9), "click", "u1", "s2", True, "{}"),
                ],
                "event_date date, event_timestamp timestamp, event_type string, "
                "property_user_id string, property_session_id string, is_valid boolean, raw_event string",
            )
        )
        tables = build_product_metrics(events, date(2026, 1, 2))
        daily = tables["daily_activity"][0].orderBy("event_date").first()
        self.assertEqual((daily.active_users, daily.sessions, daily.events), (2, 1, 3))
        self.assertEqual(tables["monthly_activity"][0].first().active_users, 2)
        self.assertEqual(tables["screen_views"][0].first().screen, "home")
        self.assertEqual(tables["device_activity"][0].first().device, "iOS")
        retention = tables["cohort_retention"][0].collect()
        self.assertEqual(len(retention), 1)
        self.assertEqual((retention[0].days_after_first_use, retention[0].retention_pct), (1, 50.0))

    def test_churn_label_window_does_not_leak_into_features(self):
        days = (
            ("returns", "2026-01-30", 9, "view", "one"),
            ("returns", "2026-01-30", 10, "purchase", "one"),
            ("returns", "2026-03-02", 9, "purchase", "future"),
            ("churns", "2026-01-31", 9, "view", None),
            ("churns", "2026-03-03", 9, "view", "outside-label-window"),
            ("new", "2026-02-01", 9, "view", "not-active-at-cutoff"),
        )
        events = self.spark.createDataFrame(
            [
                (
                    date.fromisoformat(day),
                    datetime.fromisoformat(f"{day}T{hour:02}:00"),
                    kind,
                    user,
                    session,
                )
                for user, day, hour, kind, session in days
            ],
            "event_date date, event_timestamp timestamp, event_type string, "
            "user_id string, session_id string",
        )
        rows = {row.user_id: row for row in labeled_users(events, date(2026, 1, 31)).collect()}
        self.assertEqual(set(rows), {"returns", "churns"})
        returned = rows["returns"]
        self.assertEqual(
            (
                returned.label,
                returned.interaction_count,
                returned.purchase_count,
                returned.avg_session_seconds,
            ),
            (0.0, 2, 1, 3600.0),
        )
        self.assertEqual((rows["churns"].label, rows["churns"].session_count), (1.0, 0))


if __name__ == "__main__":
    unittest.main()
