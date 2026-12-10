"""Tests for the EventGenerator."""

import unittest
from datetime import datetime, timedelta, timezone

from src.generators.event_generator import EventGenerator
from src.generators.user_generator import UserPool
from src.models.event import Event
from src.models.user import User


def make_users():
    return [
        User(user_id="user_001", device="Android"),
        User(user_id="user_002", device="iOS"),
    ]


class TestEventGeneratorInit(unittest.TestCase):
    def test_requires_users(self):
        with self.assertRaises(ValueError):
            EventGenerator([])

    def test_rejects_users_without_user_id(self):
        with self.assertRaises(ValueError):
            EventGenerator([object()])

    def test_rejects_user_with_invalid_device(self):
        with self.assertRaises(ValueError):
            EventGenerator([User(user_id="user_001", device="Windows")])

    def test_rejects_user_with_empty_id(self):
        user = User(user_id="user_001", device="Android")
        user.user_id = "   "
        with self.assertRaises(ValueError):
            EventGenerator([user])

    def test_accepts_list_and_user_pool(self):
        users = make_users()
        self.assertEqual(len(EventGenerator(users).users), 2)
        self.assertEqual(len(EventGenerator(UserPool(users)).users), 2)


class TestGenerateEvent(unittest.TestCase):
    def setUp(self):
        self.users = make_users()
        self.generator = EventGenerator(self.users, seed=42)

    def test_returns_event_model_with_matching_user(self):
        user = self.users[0]
        event = self.generator.generate_event(user=user)

        self.assertIsInstance(event, Event)
        self.assertEqual(event.user_id, "user_001")
        self.assertEqual(event.device, "Android")
        self.assertTrue(event.event_type in self.generator.EVENT_TYPES)
        self.assertTrue(event.is_valid())

    def test_rejects_user_outside_pool(self):
        outsider = User(user_id="user_999", device="iOS")
        with self.assertRaises(ValueError):
            self.generator.generate_event(user=outsider)

    def test_rejects_invalid_event_type(self):
        with self.assertRaises(ValueError):
            self.generator.generate_event(event_type="not_a_type")

    def test_custom_naive_time_is_utc(self):
        naive = datetime(2026, 1, 1, 12, 0, 0)
        event = self.generator.generate_event(custom_time=naive)
        parsed = datetime.fromisoformat(event.timestamp)
        self.assertEqual(parsed.utcoffset(), timedelta(0))
        self.assertEqual(parsed, naive.replace(tzinfo=timezone.utc))

    def test_custom_aware_time_is_converted_to_utc(self):
        tz = timezone(timedelta(hours=2))
        aware = datetime(2026, 1, 1, 12, 0, 0, tzinfo=tz)
        event = self.generator.generate_event(custom_time=aware)
        parsed = datetime.fromisoformat(event.timestamp)
        self.assertEqual(parsed, aware.astimezone(timezone.utc))

    def test_screen_rules(self):
        purchase = self.generator.generate_event(event_type="purchase")
        self.assertEqual(purchase.screen, "checkout")

        for event_type in ["screen_view", "click", "scroll"]:
            event = self.generator.generate_event(event_type=event_type)
            self.assertIn(event.screen, self.generator.SCREENS)

        for event_type in ["app_open", "login", "signup"]:
            event = self.generator.generate_event(event_type=event_type)
            self.assertIsNone(event.screen)

    def test_analytics_properties_survive_serialization(self):
        user = self.users[0]
        view = self.generator.generate_event(user=user, event_type="screen_view")
        purchase = self.generator.generate_event(user=user, event_type="purchase")

        restored = Event.from_json(purchase.to_json())
        self.assertEqual(restored.properties, purchase.properties)
        self.assertEqual(restored.user_id, user.user_id)
        self.assertNotIn("user_id", purchase.properties)
        self.assertNotIn("session_id", purchase.properties)
        self.assertEqual(restored.session_id, view.session_id)
        self.assertGreater(view.properties["duration"], 0)
        self.assertGreaterEqual(restored.properties["amount"], 0)
        self.assertEqual(restored.properties["currency"], "USD")

    def test_seed_is_deterministic(self):
        gen_a = EventGenerator(self.users, seed=7)
        gen_b = EventGenerator(self.users, seed=7)

        events_a = [gen_a.generate_event() for _ in range(10)]
        events_b = [gen_b.generate_event() for _ in range(10)]

        self.assertEqual(
            [(e.user_id, e.event_type, e.screen) for e in events_a],
            [(e.user_id, e.event_type, e.screen) for e in events_b],
        )

    def test_share_can_be_requested(self):
        share = self.generator.generate_event(event_type="share")
        self.assertEqual(share.event_type, "share")
        self.assertTrue(share.is_valid())


class TestBatchesAndSessions(unittest.TestCase):
    def setUp(self):
        self.users = make_users()
        self.generator = EventGenerator(self.users, seed=1)

    def test_batch_size_and_types(self):
        events = self.generator.generate_events_batch(7)
        self.assertEqual(len(events), 7)
        self.assertTrue(all(isinstance(e, Event) for e in events))

    def test_negative_batch_size_raises(self):
        with self.assertRaises(ValueError):
            self.generator.generate_events_batch(-1)

    def test_session_is_chronological_for_one_user(self):
        user = self.users[1]
        events = self.generator.generate_user_session(session_length=5, user=user)

        self.assertEqual(len(events), 5)
        self.assertEqual(events[0].event_type, "app_open")
        self.assertTrue(all(e.user_id == user.user_id for e in events))
        self.assertEqual(len({e.session_id for e in events}), 1)
        self.assertIsNotNone(events[0].session_id)

        timestamps = [datetime.fromisoformat(e.timestamp) for e in events]
        for earlier, later in zip(timestamps, timestamps[1:]):
            self.assertLess(earlier, later)

    def test_invalid_session_length_raises(self):
        with self.assertRaises(ValueError):
            self.generator.generate_user_session(session_length=0)


if __name__ == "__main__":
    unittest.main()
