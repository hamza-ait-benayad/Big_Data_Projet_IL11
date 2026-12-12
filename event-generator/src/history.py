"""Publish dated synthetic activity through the same Kafka producer as live events."""

import logging
import os
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta, timezone
from random import Random

from src.generators.event_generator import EventGenerator
from src.kafka.producer import EventProducer
from src.models.event import Event
from src.models.user import User


def historical_events(*, end_date: date, days: int, users: int, seed: int) -> Iterator[Event]:
    if days < 90 or users < 12:
        raise ValueError("Synthetic churn history requires at least 90 days and 12 users.")

    rng = Random(seed)
    start_date = end_date - timedelta(days=days - 1)
    namespace = f"history-{start_date}-{end_date}-{users}-{seed}"
    profiles = [
        User(user_id=f"{namespace}-{index}", device=rng.choice(["Android", "iOS"]))
        for index in range(users)
    ]
    generator = EventGenerator(profiles, seed=seed)
    for index, user in enumerate(profiles):
        joined = (days - 30) * (index % 3) // 2
        lifetime, activity = ((12, 0.20), (24, 0.35), (48, 0.50), (days, 0.75))[index // 3 % 4]
        for day in range(joined, min(joined + lifetime, days)):
            if day != joined and rng.random() >= activity:
                continue
            event_date = start_date + timedelta(days=day)
            started_at = datetime.combine(event_date, time(hour=9), tzinfo=timezone.utc)
            session_id = f"{user.user_id}-{event_date}"
            event_types = ["app_open", "screen_view"]
            if rng.random() < activity / 2:
                event_types.append("purchase")
            for position, event_type in enumerate(event_types):
                event = generator.generate_event(
                    user=user,
                    custom_time=started_at + timedelta(seconds=position * 30),
                    event_type=event_type,
                    session_id=session_id,
                )
                event.event_id = f"{session_id}-{position}"
                yield event


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("src.kafka.producer").setLevel(logging.WARNING)
    end_date = date.fromisoformat(
        os.getenv("HISTORY_END_DATE")
        or (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    )
    events = historical_events(
        end_date=end_date,
        days=int(os.getenv("HISTORY_DAYS", "96")),
        users=int(os.getenv("NUM_USERS", "100")),
        seed=int(os.getenv("SEED") or "42"),
    )
    producer = EventProducer()
    total = 0
    try:
        for total, event in enumerate(events, start=1):
            producer.send_event(event)
    finally:
        producer.close()
    logging.info("Published %d historical events through %s.", total, end_date)


if __name__ == "__main__":
    main()
