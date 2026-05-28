"""Kafka producer wrapper with dry-run fallback."""

import json
import logging
import os
from typing import Any

logger = logging.getLogger("kafka_producer")


class DummyProducer:
    """Fallback producer used when Kafka is unavailable (prints to stdout)."""

    def send(self, topic: str, message: Any) -> None:
        print(f"[DRY-RUN] topic={topic}: {json.dumps(message, ensure_ascii=False)}")

    def flush(self) -> None:
        pass


def get_producer():
    """Return a RealProducer connected to Kafka, or DummyProducer if unavailable."""
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC", "social_topic")

    if not servers:
        logger.warning("KAFKA_BOOTSTRAP_SERVERS not set — using dry-run producer")
        return DummyProducer()

    logger.info("Connecting to Kafka servers=%s topic=%s", servers, topic)

    try:
        from kafka import KafkaProducer

        _p = KafkaProducer(
            bootstrap_servers=servers.split(","),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        )

        class RealProducer:
            def send(self, topic: str, message: Any) -> None:
                _p.send(topic, message)

            def flush(self) -> None:
                _p.flush()

        return RealProducer()

    except Exception:
        logger.exception("Kafka connection failed — falling back to dry-run producer")
        return DummyProducer()
