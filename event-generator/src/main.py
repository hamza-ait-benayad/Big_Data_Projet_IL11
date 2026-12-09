"""Event Generator – main entry point.

Generates realistic mobile analytics events using UserGenerator + EventGenerator
and streams them to Kafka continuously.

Configuration via environment variables:
    KAFKA_BOOTSTRAP_SERVERS  – Kafka brokers       (default: kafka:9092)
    NUM_USERS                – User pool size       (default: 100)
    EVENTS_PER_SECOND        – Target throughput    (default: 5)
    TOTAL_EVENTS             – 0 = infinite stream  (default: 0)
    SEED                     – Reproducibility seed (default: None)
"""

import os
import sys
import signal
import logging
import time

from src.generators.user_generator import UserGenerator
from src.generators.event_generator import EventGenerator
from src.kafka.producer import EventProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
)
logger = logging.getLogger("event-generator")

# ── Graceful shutdown on SIGTERM / SIGINT ────────────────────────────────
_shutdown_requested = False


def _handle_signal(signum, _frame):
    global _shutdown_requested
    logger.info(f"Received signal {signum}, shutting down gracefully...")
    _shutdown_requested = True


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


def _env_int(key: str, default: int) -> int:
    """Read an integer from an environment variable with a fallback."""
    raw = os.getenv(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning(f"Invalid integer for {key}={raw!r}, using default={default}")
        return default


def main():
    # ── Configuration ────────────────────────────────────────────────────
    num_users = _env_int("NUM_USERS", 100)
    events_per_second = _env_int("EVENTS_PER_SECOND", 5)
    total_events = _env_int("TOTAL_EVENTS", 0)  # 0 = infinite
    seed_raw = os.getenv("SEED")
    seed = int(seed_raw) if seed_raw else None

    logger.info(
        f"Config → users={num_users}, rate={events_per_second} evt/s, "
        f"total={'∞' if total_events == 0 else total_events}, seed={seed}"
    )

    # ── Generate user pool ───────────────────────────────────────────────
    user_gen = UserGenerator(num_users=num_users, seed=seed)
    users = user_gen.generate_users()
    logger.info(f"Generated {len(users)} users.")

    # ── Initialise event generator & Kafka producer ──────────────────────
    event_gen = EventGenerator(users, seed=seed)
    producer = EventProducer()

    delay = 1.0 / events_per_second if events_per_second > 0 else 0
    sent = 0

    logger.info("Starting event stream...")

    try:
        while not _shutdown_requested:
            event = event_gen.generate_event()
            producer.send_event(event)
            sent += 1

            if sent % 100 == 0:
                logger.info(f"Sent {sent} events so far.")

            if total_events > 0 and sent >= total_events:
                logger.info(f"Reached target of {total_events} events.")
                break

            if delay > 0:
                time.sleep(delay)

        logger.info(f"Finished. Total events sent: {sent}")

    except Exception as e:
        logger.error(f"Error during event streaming: {e}")
        raise
    finally:
        logger.info("Closing producer...")
        producer.close()


if __name__ == "__main__":
    main()
