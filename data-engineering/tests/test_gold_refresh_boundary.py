"""Tests for keeping full Gold refreshes outside Silver's streaming batches."""

import os
import unittest
from unittest.mock import Mock, patch

from bronze_to_silver import process_bronze_batch
from silver_to_gold import main


class GoldRefreshBoundaryTest(unittest.TestCase):
    def test_silver_batch_does_not_refresh_gold(self):
        batch = object()
        with patch("bronze_to_silver._write_silver_batch") as write_silver:
            process_bronze_batch(batch, 7, "s3a://datalake/silver/events")

        write_silver.assert_called_once_with(batch, "s3a://datalake/silver/events")

    def test_gold_main_refreshes_once_and_stops_spark(self):
        spark = Mock()
        with (
            patch.dict(
                os.environ,
                {
                    "SILVER_PATH": "s3a://datalake/test-silver",
                    "GOLD_PATH": "s3a://datalake/test-gold",
                },
            ),
            patch("silver_to_gold.create_spark_session", return_value=spark) as create_spark,
            patch("silver_to_gold.refresh_gold_snapshot") as refresh_gold,
        ):
            main()

        create_spark.assert_called_once_with("silver-to-gold")
        refresh_gold.assert_called_once_with(
            spark,
            "s3a://datalake/test-silver",
            "s3a://datalake/test-gold",
        )
        spark.stop.assert_called_once_with()

    def test_gold_main_stops_spark_when_refresh_fails(self):
        spark = Mock()
        with (
            patch.dict(os.environ, {}, clear=True),
            patch("silver_to_gold.create_spark_session", return_value=spark),
            patch("silver_to_gold.refresh_gold_snapshot", side_effect=RuntimeError("failed")),
        ):
            with self.assertRaisesRegex(RuntimeError, "failed"):
                main()

        spark.stop.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
