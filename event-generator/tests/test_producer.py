"""Tests for the Kafka EventProducer using mocks (no broker required)."""

import json
import os
import unittest
from unittest import mock

import src.kafka.producer as producer_module
from src.kafka.producer import EventProducer


class TestEventProducer(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.object(producer_module, "KafkaProducer")
        self.mock_kafka_producer_cls = patcher.start()
        self.addCleanup(patcher.stop)
        self.mock_instance = self.mock_kafka_producer_cls.return_value

    def test_json_serializer_produces_utf8_json_bytes(self):
        payload = {"event_id": "evt_001", "user_id": "user_001", "event_type": "purchase"}
        serialized = producer_module.json_serializer(payload)

        self.assertIsInstance(serialized, bytes)
        self.assertEqual(json.loads(serialized.decode("utf-8")), payload)

    def test_key_serializer_encodes_string(self):
        self.assertEqual(producer_module.key_serializer("user_001"), b"user_001")
        self.assertIsNone(producer_module.key_serializer(None))

    def test_default_bootstrap_from_env(self):
        with mock.patch.dict(os.environ, {"KAFKA_BOOTSTRAP_SERVERS": "kafka:9092"}):
            EventProducer()
        _, kwargs = self.mock_kafka_producer_cls.call_args
        self.assertEqual(kwargs["bootstrap_servers"], "kafka:9092")

    def test_default_bootstrap_when_env_missing(self):
        env = dict(os.environ)
        env.pop("KAFKA_BOOTSTRAP_SERVERS", None)
        with mock.patch.dict(os.environ, env, clear=True):
            EventProducer()
        _, kwargs = self.mock_kafka_producer_cls.call_args
        self.assertEqual(kwargs["bootstrap_servers"], "kafka:19092")

    def test_explicit_bootstrap_overrides_env(self):
        EventProducer(bootstrap_servers="localhost:9092")
        _, kwargs = self.mock_kafka_producer_cls.call_args
        self.assertEqual(kwargs["bootstrap_servers"], "localhost:9092")

    def test_send_event_publishes_with_key_and_waits(self):
        producer = EventProducer()
        event = {
            "event_id": "evt_001",
            "user_id": "user_001",
            "event_type": "purchase",
            "timestamp": "2026-01-01T00:00:00+00:00",
            "device": "Android",
            "properties": {
                "user_id": "other_user",
                "session_id": "session_001",
                "amount": 5,
                "currency": "MAD",
            },
        }

        producer.send_event(event)

        self.mock_instance.send.assert_called_once_with(
            "evenements_app",
            key="user_001",
            value={
                **event,
                "session_id": "session_001",
                "properties": {"amount": 5, "currency": "MAD"},
            },
        )
        self.assertEqual(event["properties"]["user_id"], "other_user")
        self.mock_instance.send.return_value.get.assert_called_once()

    def test_send_event_accepts_model_objects(self):
        from src.models.event import Event

        producer = EventProducer()
        event = Event(
            user_id="user_001",
            event_type="click",
            device="Android",
            properties={"user_id": "user_001", "session_id": "session_001"},
            session_id="session_002",
        )
        self.assertEqual(event.to_dict()["properties"], {})

        producer.send_event(event)

        _, kwargs = self.mock_instance.send.call_args
        self.assertEqual(kwargs["value"]["user_id"], "user_001")
        self.assertEqual(kwargs["value"]["event_type"], "click")
        self.assertEqual(kwargs["value"]["session_id"], "session_002")
        self.assertEqual(kwargs["key"], "user_001")

    def test_send_event_validates_required_fields(self):
        producer = EventProducer()
        incomplete = {"event_id": "evt_001"}

        with self.assertRaises(ValueError):
            producer.send_event(incomplete)
        self.mock_instance.send.assert_not_called()

    def test_close_flushes_and_closes(self):
        producer = EventProducer()
        producer.close()
        self.mock_instance.flush.assert_called_once()
        self.mock_instance.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
