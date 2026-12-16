"""Tests for choosing the correct reader and sample columns per data layer."""

import os
import unittest
from unittest.mock import Mock, patch

from preview_layer import PREVIEW_COLUMNS, load_layer, preview_layer


class PreviewLayerTest(unittest.TestCase):
    def setUp(self):
        self.spark = Mock()
        self.frame = Mock()
        self.sample = Mock()
        self.spark.read.parquet.return_value = self.frame
        self.spark.read.format.return_value.load.return_value = self.frame
        self.frame.select.return_value = self.sample
        self.sample.orderBy.return_value = self.sample
        self.sample.limit.return_value = self.sample

    def test_bronze_uses_parquet_reader_and_configured_path(self):
        with patch.dict(os.environ, {"BRONZE_PATH": "s3a://test/bronze"}):
            frame = load_layer(self.spark, "bronze")

        self.spark.read.parquet.assert_called_once_with("s3a://test/bronze")
        self.assertIs(frame, self.frame)

    def test_silver_and_gold_use_hudi_snapshots(self):
        paths = {
            "silver": ("SILVER_PATH", "s3a://test/silver"),
            "gold": ("GOLD_PATH", "s3a://test/gold"),
        }
        for layer, (environment_variable, path) in paths.items():
            with self.subTest(layer=layer), patch.dict(os.environ, {environment_variable: path}):
                frame = load_layer(self.spark, layer)

            self.spark.read.format.assert_called_with("hudi")
            self.spark.read.format.return_value.load.assert_called_with(path)
            self.assertIs(frame, self.frame)

    def test_preview_selects_layer_columns_and_limits_output(self):
        with patch("preview_layer.F.col", return_value=Mock()):
            preview_layer(self.spark, "bronze", 3)

        self.frame.select.assert_called_once_with(*PREVIEW_COLUMNS["bronze"])
        self.sample.limit.assert_called_once_with(3)
        self.sample.show.assert_called_once_with(truncate=False)

    def test_unknown_layer_fails_explicitly(self):
        with self.assertRaisesRegex(ValueError, "Unknown layer"):
            load_layer(self.spark, "unknown")


if __name__ == "__main__":
    unittest.main()
