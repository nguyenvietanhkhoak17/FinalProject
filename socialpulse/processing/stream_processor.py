"""Placeholder stream processor that can process sample data without Spark.

This helper performs lightweight sentiment and keyword extraction for
development/demo mode. Integrate with PySpark Structured Streaming later.
"""
import os
import json
import argparse
from collections import Counter
from datetime import datetime
from ..database.mongo import insert_processed


def simple_sentiment(text: str) -> str:
    if not text:
        return "neutral"
    t = text.lower()
    positive = ["good","great","love","amazing","excellent","best","awesome"]
    negative = ["bad","worst","hate","terrible","awful","sucks","problem"]
    ps = sum(t.count(w) for w in positive)
    ns = sum(t.count(w) for w in negative)
    if ps > ns:
        return "positive"
    if ns > ps:
        return "negative"
    return "neutral"


def extract_keywords(text: str, topn: int = 3):
    if not text:
        return []
    words = [w.strip(".,!?:;()[]\"'\n\r").lower() for w in text.split()]
    words = [w for w in words if len(w) > 3]
    c = Counter(words)
    return [w for w,_ in c.most_common(topn)]


def process_message(msg: dict):
    text = msg.get("content", "")
    sentiment = simple_sentiment(text)
    keywords = extract_keywords(text, topn=5)
    processed = dict(msg)
    processed["sentiment"] = sentiment
    processed["keywords"] = keywords
    # ensure timestamp
    if not processed.get("timestamp"):
        processed["timestamp"] = datetime.utcnow().isoformat()
    insert_processed(processed)
    print("Processed and inserted doc for topic", msg.get("topic"))


def run_sample_loader(path=None):
    base = os.path.dirname(os.path.dirname(__file__))
    if path is None:
        path = os.path.join(base, "data", "sample_messages.json")
        path = os.path.normpath(path)
    if not os.path.exists(path):
        print("Sample file not found:", path)
        return
    with open(path, encoding="utf-8") as f:
        arr = json.load(f)
    for msg in arr:
        process_message(msg)


def run_kafka_consumer(kafka_servers=None, kafka_topic=None):
    import sys
    import logging
    logger = logging.getLogger("kafka_stream_processor")
    servers = kafka_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = kafka_topic or os.getenv("KAFKA_TOPIC", "socialpulse")
    if not servers:
        logger.warning("KAFKA_BOOTSTRAP_SERVERS not set — cannot run Kafka consumer")
        sys.exit(1)
    logger.info(f"Kafka server: {servers}")
    logger.info(f"Kafka topic: {topic}")
    try:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=servers.split(","),
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )
        logger.info(f"Consuming from Kafka topic {topic}...")
        for msg in consumer:
            try:
                process_message(msg.value)
            except Exception as e:
                logger.exception("Failed to process message")
    except Exception as e:
        logger.exception("Kafka unavailable")
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["sample", "production"], default=os.getenv("MODE", "sample"))
    parser.add_argument("--kafka-servers", default=None)
    parser.add_argument("--kafka-topic", default=None)
    args = parser.parse_args()
    if args.mode == "sample":
        run_sample_loader()
    else:
        run_kafka_consumer(kafka_servers=args.kafka_servers, kafka_topic=args.kafka_topic)
