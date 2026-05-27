"""Kafka -> scrape -> clean -> AI enrich -> MongoDB pipeline.

This module replaces the old placeholder stream processor.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from datetime import datetime
from typing import Any, Dict, Optional

from ..ai.enrichment import enrich_article
from ..database.mongo import get_db
from ..scrapers.article_scraper import extract_article

logger = logging.getLogger("stream_processor")


def _configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


# =============================
# Configuration (env overrides)
# =============================

MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "socialpulse")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "articles")

KAFKA_BOOTSTRAP_SERVERS_DEFAULT = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPIC_DEFAULT = os.getenv("KAFKA_TOPIC", "social_topic")

AI_TASK_TIMEOUT_S = float(os.getenv("AI_TASK_TIMEOUT_S", "120"))


def _safe_run_ai(fn, *, task_name: str, default: Any = None) -> Any:
    """Failsafe wrapper for each LLM task."""
    try:
        logger.info("%s...", task_name)
        return fn()
    except Exception:
        logger.exception("%s failed", task_name)
        return default


def _clean_article_text(article_text: str) -> str:
    # TASK 4: normalize whitespace and remove weird formatting
    article_text = re.sub(r"\s+", " ", article_text or "").strip()
    return article_text


def _ensure_unique_index(collection) -> None:
    """Ensure unique index on url.

    Can be disabled temporarily via env var to avoid dropping lots of messages
    during debugging.
    """
    if os.getenv("MONGO_UNIQUE_URL_INDEX", "true").lower() in {"0", "false", "no"}:
        logger.info("Unique url index disabled via MONGO_UNIQUE_URL_INDEX=false")
        return

    try:
        collection.create_index("url", unique=True)
    except Exception:
        logger.exception("Failed to create unique index on url")




def _get_required_fields(msg: Dict[str, Any]) -> tuple[str, str, str, str]:
    """Extract common fields."""
    title = msg.get("title") or ""
    url = msg.get("url") or ""
    source = msg.get("source") or ""
    timestamp = msg.get("timestamp") or datetime.utcnow().isoformat()
    return title, url, source, timestamp




def process_message(msg: Dict[str, Any]) -> None:
    """Process one Kafka message."""

    t_total0 = time.time()

    logger.info("Kafka message received")
    logger.info("MESSAGE TOPIC FIELD=%s", msg.get("topic"))
    logger.info("CONSUMER ENV TOPIC=%s", KAFKA_TOPIC_DEFAULT)

    # TASK 2: VERY detailed observability logs
    try:
        keys = list((msg or {}).keys())
        raw_preview = json.dumps(msg, ensure_ascii=False)[:2000] if isinstance(msg, dict) else str(msg)[:2000]
        logger.info("RAW MESSAGE KEYS=%s", keys)
        logger.info("RAW MESSAGE PREVIEW=%s", raw_preview)
    except Exception:
        logger.exception("Failed logging raw Kafka payload")

    # TASK 3: URL fallback logic (origin_link/link/guid)
    candidates = {
        "url": msg.get("url") if isinstance(msg, dict) else None,
        "origin_link": msg.get("origin_link") if isinstance(msg, dict) else None,
        "link": msg.get("link") if isinstance(msg, dict) else None,
        "guid": msg.get("guid") if isinstance(msg, dict) else None,
    }

    url = msg.get("url") if isinstance(msg, dict) else ""
    source = msg.get("source") or ""
    title = msg.get("title") or ""
    timestamp = msg.get("timestamp") or datetime.utcnow().isoformat()

    if not url:
        for k in ["origin_link", "link", "guid"]:
            v = candidates.get(k) or ""
            if v and isinstance(v, str):
                url = v
                logger.info("URL fallback used %s", k)
                break

    if not url:
        logger.warning(
            "Missing URL, generating synthetic URL | candidates=%s",
            {k: (v[:80] if isinstance(v, str) else v) for k, v in candidates.items()},
        )

        # Synthetic URL used only for deduplication / indexing.
        # Content-only messages (no URL) must still be processed.
        synthetic_hash = abs(hash(msg.get("content", "")))

        url = (
            "synthetic://"
            f"{msg.get('topic', 'unknown')}/"
            f"{synthetic_hash}"
        )




    logger.info("Received article: %s", url)
    logger.info("Article extraction started")

    db = get_db()  # uses MONGO_URI env var
    collection = db.get_collection(MONGO_COLLECTION)

    _ensure_unique_index(collection)

    # TASK 5: Temporarily disable deduplication (debug only)
    # existing = collection.find_one({"url": url})
    # if existing:
    #     logger.info("Skipping duplicate article url=%s", url)
    #     return

    # TASK 4: Extract full article
    t_scrape0 = time.time()
    article_text: Optional[str] = None

    if isinstance(url, str) and url.startswith("synthetic://"):
        logger.info("Synthetic URL detected, using Kafka content directly")
        # Use Kafka message content directly as article_text.
        article_text = msg.get("content", "") if isinstance(msg, dict) else ""
    else:
        try:
            article_text = extract_article(url)
        except Exception:
            logger.exception("Article extraction failed url=%s", url)
            article_text = None

    if not article_text:
        logger.warning("Article extraction failed url=%s", url)
        return

    logger.info("ARTICLE PREVIEW: %s", article_text[:1000])
    logger.info("ARTICLE LENGTH: %s", len(article_text))

    article_text = _clean_article_text(article_text)
    logger.info("Extracted article length=%s", len(article_text))
    t_scrape = time.time() - t_scrape0
    logger.info("Article extraction complete")


    # TASK 4 (debug): save raw extracted article for manual inspection
    try:
        with open("debug_article.txt", "w", encoding="utf-8") as f:
            f.write(article_text)
    except Exception:
        logger.exception("Failed to write debug_article.txt")

    # TASK 5/6: AI enrichment with per-task failsafe
    logger.info("AI enrichment started")
    t_ai0 = time.time()

    try:
        enriched = _safe_run_ai(
            lambda: enrich_article(article_text),
            task_name="Running AI enrichment",
            default={},
        ) or {}
    finally:
        logger.info("AI enrichment complete")

    summary = enriched.get("summary")
    sentiment = enriched.get("sentiment")
    topic = enriched.get("topic")
    entities = enriched.get("entities", [])
    keywords = enriched.get("keywords", [])
    risk_level = enriched.get("risk_level")

    t_ai = time.time() - t_ai0

    # TASK 4: Verify Mongo insertion path + log final document object keys BEFORE insert
    # (final doc object keys are computed after enrichment)

    # TASK 7/14: Build enriched document (even if enrichment fails)
    # REQUIRED: NEVER fall back to AI topic.
    search_keyword = (
        msg.get("search_keyword")
        or msg.get("keyword")
        or "unknown"
    )

    logger.info(
        "SEARCH KEYWORD FLOW | msg.search_keyword=%s final.search_keyword=%s topic=%s",
        msg.get("search_keyword"),
        search_keyword,
        topic,
    )

    doc = {
        "title": title,
        "url": url,
        "source": source,
        "timestamp": timestamp,
        "full_text": article_text,
        "summary": summary,
        "sentiment": sentiment,
        "topic": topic,
        "entities": entities,
        "keywords": keywords,
        "risk_level": risk_level,
        "language": "vi",
        "created_at": datetime.utcnow(),
        # Keyword metadata for dashboard filtering
        "search_keyword": search_keyword,
    }

    # TASK 6: add Mongo insert logging immediately before/after insert_one()

    logger.info("INSERTING ARTICLE: %s", title)
    logger.info(
        "Mongo insertion started | db=%s collection=%s",
        MONGO_DB_NAME,
        MONGO_COLLECTION,
    )
    try:
        collection.insert_one(doc)
        logger.info("MONGO INSERT SUCCESS")
        # TASK 1 (extra): confirm document count after insert
        try:
            count = collection.count_documents({})
            logger.info("Mongo document count (after insert)=%s", count)
        except Exception:
            logger.exception("Failed to count documents after insert")
        logger.info("Mongo insertion complete")

    except Exception as e:
        # TASK 11: clean duplicate handling (no noisy traceback)
        logger.info("Mongo insert exception type=%s url=%s", type(e).__name__, url)
        if type(e).__name__ in {"DuplicateKeyError", "DuplicateKeyException"}:
            logger.info("Duplicate article skipped url=%s", url)
            return
        logger.exception("Mongo insert failed url=%s", url)


    # TASK 10/12: Processing timing metrics
    t_total = time.time() - t_total0
    logger.info(
        "Processing metrics | scraping=%.2fs ai=%.2fs total=%.2fs url=%s",
        t_scrape,
        t_ai,
        t_total,
        url,
    )


def run_sample_loader(path: Optional[str] = None) -> None:
    base = os.path.dirname(os.path.dirname(__file__))
    if path is None:
        path = os.path.join(base, "data", "sample_messages.json")
        path = os.path.normpath(path)

    if not os.path.exists(path):
        logger.error("Sample file not found: %s", path)
        return

    with open(path, encoding="utf-8") as f:
        arr = json.load(f)

    for msg in arr:
        process_message(msg)


def run_kafka_consumer(
    kafka_servers: Optional[str] = None,
    kafka_topic: Optional[str] = None,
    *,
    retries: int = 10,
    retry_backoff_s: float = 2.0,
) -> None:
    import sys

    servers = kafka_servers or KAFKA_BOOTSTRAP_SERVERS_DEFAULT
    topic = kafka_topic or KAFKA_TOPIC_DEFAULT

    if not servers:
        logger.error("KAFKA_BOOTSTRAP_SERVERS not set — cannot run Kafka consumer")
        sys.exit(1)

    logger.info("Kafka bootstrap servers: %s", servers)
    logger.info("Kafka topic: %s", topic)

    last_err: Optional[Exception] = None

    for attempt in range(1, retries + 1):
        try:
            from kafka import KafkaConsumer  # type: ignore


            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=servers.split(","),
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=True,
                group_id="socialpulse_processor",


            )

            logger.info(
                "Kafka connection established on attempt %s/%s. Consuming from topic %s...",
                attempt,
                retries,
                topic,
            )

            # TASK 3: Verify processor subscription topic
            logger.info("SUBSCRIBED TOPICS: %s", consumer.subscription())

            for msg in consumer:
                try:
                    # raw keys & preview logging should happen inside process_message()
                    process_message(msg.value)
                except Exception:
                    logger.exception("Failed to process Kafka message")



            return
        except Exception as e:
            last_err = e
            logger.warning(
                "Kafka unavailable (attempt %s/%s): %s: %s. Retrying in %ss...",
                attempt,
                retries,
                type(e).__name__,
                e,
                retry_backoff_s,
            )
            time.sleep(retry_backoff_s)

    logger.error(
        "Kafka unavailable after %s attempts: %s: %s",
        retries,
        type(last_err).__name__ if last_err else "?",
        last_err,
    )
    sys.exit(1)


if __name__ == "__main__":
    _configure_logging()

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=["sample", "production"],
        default=os.getenv("MODE", "sample"),
    )
    parser.add_argument("--kafka-servers", default=None)
    parser.add_argument("--kafka-topic", default=None)
    parser.add_argument(
        "--kafka-retries",
        type=int,
        default=int(os.getenv("KAFKA_RETRIES", "10")),
    )
    parser.add_argument(
        "--kafka-retry-backoff-s",
        type=float,
        default=float(os.getenv("KAFKA_RETRY_BACKOFF_S", "2")),
    )

    args = parser.parse_args()

    if args.mode == "sample":
        run_sample_loader()
    else:
        run_kafka_consumer(
            kafka_servers=args.kafka_servers,
            kafka_topic=args.kafka_topic,
            retries=args.kafka_retries,
            retry_backoff_s=args.kafka_retry_backoff_s,
        )

