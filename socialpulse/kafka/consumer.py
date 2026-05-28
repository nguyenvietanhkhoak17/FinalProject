"""Debug Kafka consumer — prints raw messages from a topic to stdout."""

import json
import logging
import os

logger = logging.getLogger("kafka_consumer")


def main() -> None:
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC", "social_topic")

    if not servers:
        logger.warning("KAFKA_BOOTSTRAP_SERVERS not set — cannot connect")
        return

    logger.info("Consuming from servers=%s topic=%s", servers, topic)

    try:
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=servers.split(","),
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=True,
            group_id="socialpulse_processor",
        )

        for msg in consumer:
            print(json.dumps(msg.value, ensure_ascii=False))

    except Exception:
        logger.exception("Kafka consumer failed")


if __name__ == "__main__":
    main()
