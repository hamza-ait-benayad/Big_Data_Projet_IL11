"""Tests for the Event model and JSON serialization."""

import json
import unittest
from datetime import datetime

from schemas.event_contract import validated_event_json
from src.models.event import Event


class TestEventModel(unittest.TestCase):
    def test_required_fields_present(self):
        event = Event(user_id="user_001", event_type="purchase", device="Android")
        for field in Event.REQUIRED_FIELDS:
            self.assertTrue(getattr(event, field, None), f"{field} should be set")

    def test_all_supported_event_types_are_valid(self):
        for event_type in Event.VALID_EVENT_TYPES:
            event = Event(
                user_id="user_001",
                event_type=event_type,
                device="Android",
                screen="home" if event_type == "screen_view" else None,
                properties={"amount": 0, "currency": "USD"} if event_type == "purchase" else None,
            )
            self.assertEqual(event.event_type, event_type)
            self.assertTrue(event.is_valid())

    def test_invalid_event_type_raises(self):
        with self.assertRaises(ValueError):
            Event(user_id="user_001", event_type="not_a_real_type", device="Android")

    def test_invalid_device_raises(self):
        with self.assertRaises(ValueError):
            Event(user_id="user_001", event_type="purchase", device="Windows")

    def test_empty_user_id_raises(self):
        with self.assertRaises(ValueError):
            Event(user_id="", event_type="purchase", device="Android")

    def test_none_user_id_raises(self):
        with self.assertRaises(ValueError):
            Event(event_type="purchase", device="Android")

    def test_timestamp_is_utc_isoformat(self):
        event = Event(user_id="user_001", event_type="app_open")
        parsed = datetime.fromisoformat(event.timestamp)
        self.assertIsNotNone(parsed.tzinfo)

    def test_to_json_roundtrip(self):
        event = Event(
            user_id="user_002", session_id="session_002", event_type="click", device="iOS"
        )
        raw = event.to_json()
        data = json.loads(raw)
        self.assertEqual(data["event_id"], event.event_id)
        self.assertEqual(data["user_id"], "user_002")
        self.assertEqual(data["event_type"], "click")
        self.assertEqual(data["session_id"], "session_002")
        self.assertEqual(data["device"], "iOS")

        restored = Event.from_json(raw)
        self.assertEqual(restored.to_dict(), event.to_dict())

    def test_to_dict_excludes_none_screen(self):
        event = Event(user_id="user_003", event_type="app_open", screen=None)
        self.assertNotIn("screen", event.to_dict())
        self.assertNotIn("session_id", event.to_dict())

    def test_to_dict_includes_screen_when_set(self):
        event = Event(user_id="user_003", event_type="screen_view", screen="home")
        self.assertEqual(event.to_dict()["screen"], "home")

    def test_shared_contract_rejects_invalid_payloads(self):
        base = Event(user_id="user_001").to_dict()
        invalid_fields = (
            {"timestamp": "2026-01-01"},
            {"session_id": ""},
            {"event_type": "search"},
            {"event_type": "screen_view"},
            {"event_type": "screen_view", "screen": None},
            {"event_type": "screen_view", "screen": ""},
            {"event_type": "purchase"},
            {"event_type": "purchase", "properties": {"amount": 0}},
            {"event_type": "purchase", "properties": {"amount": -1, "currency": "USD"}},
            {"event_type": "purchase", "properties": {"amount": 1, "currency": "usd"}},
            {"event_type": "purchase", "properties": {"amount": 1, "currency": "USD\n"}},
            {"properties": {"unknown": 1}},
            {"properties": {"duration": 1.5}},
            {"unknown": 1},
        )
        for fields in invalid_fields:
            with self.subTest(fields=fields):
                payload = {**base, **fields}
                with self.assertRaises(ValueError):
                    Event.from_dict(payload)
                self.assertIsNone(validated_event_json(json.dumps(payload)))

    def test_silver_validator_promotes_legacy_ids(self):
        base = Event(user_id="main", event_type="screen_view", screen="home").to_dict()
        legacy = {**base, "properties": {"user_id": "nested", "session_id": "s", "duration": 15.0}}
        normalized = json.loads(validated_event_json(json.dumps(legacy)))
        self.assertEqual(normalized["user_id"], "main")
        self.assertEqual(normalized["session_id"], "s")
        self.assertEqual(normalized["properties"], {"duration": 15})
        self.assertIsInstance(normalized["properties"]["duration"], int)
        del legacy["user_id"]
        self.assertEqual(Event.from_dict(legacy).user_id, "nested")
        self.assertIsNone(validated_event_json("{broken"))


if __name__ == "__main__":
    unittest.main()
