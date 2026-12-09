"""Tests verifying package structure and import resolution."""

import os
import unittest

import kafka
import src.kafka.producer as local_producer
from src.kafka.producer import EventProducer


class TestImports(unittest.TestCase):
    def test_local_producer_is_used(self):
        self.assertIn(os.path.join("src", "kafka", "producer.py"), local_producer.__file__)
        self.assertEqual(local_producer.EventProducer, EventProducer)

    def test_local_kafka_package_does_not_shadow_external_kafka_python(self):
        # The top-level `kafka` import must still resolve to kafka-python(-ng),
        # so that `from kafka import KafkaProducer` works inside producer.py.
        self.assertNotIn(os.path.join("src", "kafka"), os.path.abspath(kafka.__file__))
        self.assertTrue(hasattr(kafka, "KafkaProducer"))

    def test_init_files_exist(self):
        base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        for pkg in [
            "src",
            os.path.join("src", "kafka"),
            os.path.join("src", "models"),
            os.path.join("src", "generators"),
        ]:
            init_file = os.path.join(base, pkg, "__init__.py")
            self.assertTrue(os.path.isfile(init_file), f"missing {init_file}")


if __name__ == "__main__":
    unittest.main()
