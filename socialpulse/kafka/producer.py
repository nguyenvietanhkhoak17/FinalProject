import logging
logger = logging.getLogger("kafka_producer")
"""Simple Kafka producer wrapper with dry-run fallback."""
import os
import json
import sys
from typing import Any


class DummyProducer:
    def send(self, topic: str, message: Any):
        print(f"[DRY-RUN] would send to topic={topic}: {json.dumps(message, ensure_ascii=False)}")

    def flush(self):
        pass  # no-op for dry-run


def get_producer():
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC", "social_topic")
    if not servers:
        logger.warning("KAFKA_BOOTSTRAP_SERVERS not set — using dummy producer (dry-run)")
        return DummyProducer()
    logger.info(f"Kafka server: {servers}")
    logger.info(f"Kafka topic: {topic}")
    try:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=servers.split(","),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        )
        class RealProducer:
            def __init__(self, p):
                self._p = p

            def send(self, topic: str, message: Any):
                self._p.send(topic, message)

            def flush(self):
                self._p.flush()
        return RealProducer(producer)
    except Exception as e:
        logger.exception("Kafka connection failed")
        logger.warning("Falling back to DummyProducer")
        return DummyProducer()
