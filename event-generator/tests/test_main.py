"""Tests for main.py – verifies it uses UserGenerator + EventGenerator."""

import unittest
from unittest import mock

import src.main as main_module


class TestMain(unittest.TestCase):
    @mock.patch.dict(
        "os.environ",
        {
            "NUM_USERS": "10",
            "EVENTS_PER_SECOND": "1000",
            "TOTAL_EVENTS": "15",
            "SEED": "42",
        },
    )
    def test_generates_and_sends_all_events_then_closes(self):
        with mock.patch.object(main_module, "EventProducer") as mock_producer_cls, \
                mock.patch.object(main_module.time, "sleep"):
            mock_producer = mock_producer_cls.return_value
            main_module.main()

        self.assertEqual(mock_producer.send_event.call_count, 15)
        mock_producer.close.assert_called_once()

        # Every sent argument should be an Event object
        from src.models.event import Event
        for call in mock_producer.send_event.call_args_list:
            event = call.args[0]
            self.assertIsInstance(event, Event)
            self.assertTrue(event.is_valid())

    @mock.patch.dict(
        "os.environ",
        {
            "NUM_USERS": "5",
            "EVENTS_PER_SECOND": "1000",
            "TOTAL_EVENTS": "3",
        },
    )
    def test_producer_closed_even_on_error(self):
        with mock.patch.object(main_module, "EventProducer") as mock_producer_cls, \
                mock.patch.object(main_module.time, "sleep"):
            mock_producer = mock_producer_cls.return_value
            mock_producer.send_event.side_effect = RuntimeError("boom")

            # Must patch generators so users are created before the error
            with self.assertRaises(RuntimeError):
                main_module.main()

        mock_producer.close.assert_called_once()

    @mock.patch.dict(
        "os.environ",
        {
            "NUM_USERS": "10",
            "EVENTS_PER_SECOND": "1000",
            "TOTAL_EVENTS": "20",
            "SEED": "7",
        },
    )
    def test_seed_produces_deterministic_events(self):
        """Running main twice with the same seed should produce same event types."""
        results = []
        for _ in range(2):
            with mock.patch.object(main_module, "EventProducer") as mock_producer_cls, \
                    mock.patch.object(main_module.time, "sleep"):
                mock_producer = mock_producer_cls.return_value
                main_module.main()

            events = [
                call.args[0].event_type
                for call in mock_producer.send_event.call_args_list
            ]
            results.append(events)

        self.assertEqual(results[0], results[1])


if __name__ == "__main__":
    unittest.main()
