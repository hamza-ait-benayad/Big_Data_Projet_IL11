"""Check that replaying the synthetic churn history produces the same valid events."""

import unittest
from datetime import date

from src.history import historical_events


class HistoricalEventsTest(unittest.TestCase):
    def test_dated_history_is_replayable_and_matches_the_event_contract(self):
        settings = {"end_date": date(2026, 11, 30), "days": 96, "users": 12, "seed": 42}
        first = list(historical_events(**settings))
        self.assertEqual(
            [event.to_dict() for event in first],
            [event.to_dict() for event in historical_events(**settings)],
        )
        self.assertTrue(all(event.is_valid() for event in first))
        self.assertEqual(len({event.event_id for event in first}), len(first))
        event_dates = {date.fromisoformat(event.timestamp[:10]) for event in first}
        self.assertGreaterEqual((max(event_dates) - min(event_dates)).days, 89)
