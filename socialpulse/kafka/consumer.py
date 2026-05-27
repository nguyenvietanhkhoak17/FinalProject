import logging
logger = logging.getLogger("kafka_consumer")
"""Debug Kafka consumer to inspect messages on a topic."""
import os
import json


def main():
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC", "social_topic")
    if not servers:
        logger.warning("KAFKA_BOOTSTRAP_SERVERS not set — consumer cannot connect")
        return
    logger.info(f"Kafka server: {servers}")
    logger.info(f"Kafka topic: {topic}")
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
        logger.info(f"Consuming from topic {topic}...")
        for msg in consumer:
            print(json.dumps(msg.value, ensure_ascii=False))
    except Exception as e:
        logger.exception("Kafka connection failed")


if __name__ == "__main__":
    main()
