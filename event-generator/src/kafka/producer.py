import json
import os
import time
import logging
from typing import Dict, Any, Optional
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable


def json_serializer(value):
    return json.dumps(value).encode("utf-8")


def key_serializer(key):
    if key is None:
        return None
    return key.encode("utf-8")


logger = logging.getLogger(__name__)


class EventProducer:
    """Kafka producer for sending analytics events to the 'evenements_app' topic.

    Features over the original:
    - Waits for Kafka readiness with exponential backoff (handles Docker race).
    - Partitions by user_id so a single user's events stay ordered.
    - Validates payload against required schema fields before sending.
    """

    REQUIRED_FIELDS = {"event_id", "user_id", "event_type", "timestamp", "device"}

    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic: str = "evenements_app",
        retries: int = 5,
        retry_backoff_ms: int = 1000,
        max_connect_retries: int = 10,
        connect_retry_delay: float = 3.0,
    ):
        self.topic = topic
        if bootstrap_servers is None:
            bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

        self.producer = self._connect_with_retry(
            bootstrap_servers=bootstrap_servers,
            retries=retries,
            retry_backoff_ms=retry_backoff_ms,
            max_connect_retries=max_connect_retries,
            connect_retry_delay=connect_retry_delay,
        )

    def _connect_with_retry(
        self,
        bootstrap_servers: str,
        retries: int,
        retry_backoff_ms: int,
        max_connect_retries: int,
        connect_retry_delay: float,
    ) -> KafkaProducer:

        last_error = None
        for attempt in range(1, max_connect_retries + 1):
            try:
                logger.info(
                    f"Connecting to Kafka at {bootstrap_servers} "
                    f"(attempt {attempt}/{max_connect_retries})..."
                )
                producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    value_serializer=json_serializer,
                    key_serializer=key_serializer,
                    retries=retries,
                    retry_backoff_ms=retry_backoff_ms,
                    acks="all",
                )
                logger.info("Successfully connected to Kafka.")
                return producer
            except NoBrokersAvailable as e:
                last_error = e
                delay = connect_retry_delay * (2 ** (attempt - 1))
                delay = min(delay, 60)
                logger.warning(
                    f"Kafka not ready yet ({e}). "
                    f"Retrying in {delay:.1f}s..."
                )
                time.sleep(delay)

        raise NoBrokersAvailable(
            f"Could not connect to Kafka after {max_connect_retries} attempts: {last_error}"
        )

    def _validate_payload(self, payload: Dict[str, Any]) -> None:
        missing = self.REQUIRED_FIELDS - set(payload.keys())
        if missing:
            raise ValueError(f"Event payload missing required fields: {missing}")

    def send_event(self, event, timeout: float = 10.0) -> None:
        if hasattr(event, "to_dict"):
            payload = event.to_dict()
        else:
            payload = event

        self._validate_payload(payload)

        partition_key = payload.get("user_id")

        try:
            future = self.producer.send(
                self.topic,
                key=partition_key,
                value=payload,
            )
            record_metadata = future.get(timeout=timeout)
            logger.info(
                f"Event sent → topic={record_metadata.topic} "
                f"partition={record_metadata.partition} "
                f"offset={record_metadata.offset} "
                f"user={partition_key}"
            )
        except KafkaError as e:
            logger.error(f"Kafka error delivering event: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error delivering event: {e}")
            raise

    def close(self, timeout: float = 5.0) -> None:
        if hasattr(self, "producer") and self.producer:
            logger.info("Closing Kafka producer connection...")
            try:
                self.producer.flush(timeout=timeout)
            except Exception as e:
                logger.warning(f"Error flushing producer: {e}")
            try:
                self.producer.close(timeout=timeout)
            except Exception as e:
                logger.warning(f"Error closing producer: {e}")
