"""Tests for the Event model and JSON serialization."""

import json
import unittest
from datetime import datetime

from src.models.event import Event


class TestEventModel(unittest.TestCase):
    def test_required_fields_present(self):
        event = Event(user_id="user_001", event_type="purchase", device="Android")
        for field in Event.REQUIRED_FIELDS:
            self.assertTrue(getattr(event, field, None), f"{field} should be set")

    def test_all_supported_event_types_are_valid(self):
        for event_type in Event.VALID_EVENT_TYPES:
            event = Event(user_id="user_001", event_type=event_type, device="Android")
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
        event = Event(user_id="user_001", event_type="search")
        parsed = datetime.fromisoformat(event.timestamp)
        self.assertIsNotNone(parsed.tzinfo)

    def test_to_json_roundtrip(self):
        event = Event(user_id="user_002", event_type="add_to_cart", device="iOS")
        raw = event.to_json()
        data = json.loads(raw)
        self.assertEqual(data["event_id"], event.event_id)
        self.assertEqual(data["user_id"], "user_002")
        self.assertEqual(data["event_type"], "add_to_cart")
        self.assertEqual(data["device"], "iOS")

        restored = Event.from_json(raw)
        self.assertEqual(restored.to_dict(), event.to_dict())

    def test_to_dict_excludes_none_screen(self):
        event = Event(user_id="user_003", event_type="screen_view", screen=None)
        self.assertNotIn("screen", event.to_dict())

    def test_to_dict_includes_screen_when_set(self):
        event = Event(user_id="user_003", event_type="screen_view", screen="home")
        self.assertEqual(event.to_dict()["screen"], "home")


if __name__ == "__main__":
    unittest.main()
