"""Kafka → scrape → AI enrich → MongoDB pipeline."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from datetime import datetime
from typing import Any, Dict, Optional

from ..ai.enrichment import enrich_article
from ..ai.language import detect_language
from ..ai.translation import translate_to_vi
from ..database.mongo import get_db
from ..realtime.session import (
    get_active_session_id,
    get_session_status,
    normalize_keyword,
    update_session_status,
)
from ..scrapers.article_scraper import extract_article

logger = logging.getLogger("stream_processor")

MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "articles")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "social_topic")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _clean_text(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def _parse_iso(value: Optional[str]) -> datetime:
    if not value:
        return datetime.min
    s = str(value).strip().rstrip("Z")
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f+00:00", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.fromisoformat(s)
        except ValueError:
            pass
    return datetime.min


def _ensure_unique_index(collection) -> None:
    if os.getenv("MONGO_UNIQUE_URL_INDEX", "true").lower() in {"0", "false", "no"}:
        return
    try:
        collection.create_index("url", unique=True)
    except Exception:
        logger.exception("Failed to create unique url index")


def _abort_if_stale(session_id: Optional[str], stage: str) -> bool:
    """Return True if the session is cancelled or superseded by a newer one."""
    if not session_id:
        return False
    try:
        st = get_session_status(session_id) or {}
        if (st.get("status") or "").upper() == "CANCELLED":
            logger.info("Aborting %s — session cancelled id=%s", stage, session_id)
            return True
        active_id = get_active_session_id()
        if active_id and session_id != active_id:
            logger.info("Aborting %s — session stale id=%s active=%s", stage, session_id, active_id)
            update_session_status(session_id, status="CANCELLED")
            return True
    except Exception:
        logger.exception("Cancellation check failed session_id=%s", session_id)
    return False


def _safe_ai(fn, *, name: str, default: Any = None) -> Any:
    try:
        return fn()
    except Exception:
        logger.exception("%s failed", name)
        return default


def _finalize_session(session_id: str, *, processed: int, duplicates: int) -> None:
    """Check counters and mark session COMPLETED / NO_RESULTS if all messages accounted for."""
    cur = get_session_status(session_id) or {}
    collector_info = cur.get("collector") or {}
    total_produced = int(collector_info.get("total_produced") or cur.get("messages_produced") or 0)
    collector_done = collector_info.get("completed") or cur.get("collector_completed") or False

    logger.info("Session counters id=%s produced=%s processed=%s duplicates=%s",
                session_id, total_produced, processed, duplicates)

    if collector_done and (processed + duplicates) >= total_produced:
        status = "NO_RESULTS" if total_produced == 0 else "COMPLETED"
        update_session_status(session_id, status=status, completed_at=datetime.utcnow().isoformat())
        logger.info("Session %s id=%s", status, session_id)


# ---------------------------------------------------------------------------
# Core message handler
# ---------------------------------------------------------------------------

def process_message(msg: Dict[str, Any]) -> None:
    """Process one Kafka message end-to-end."""

    # --- SESSION_COMPLETE control message ---
    if isinstance(msg, dict) and msg.get("type") == "SESSION_COMPLETE":
        session_id = msg.get("session_id")
        if _abort_if_stale(session_id, "session_complete"):
            return

        produced_count = int(msg.get("messages_produced") or 0)
        logger.info("SESSION_COMPLETE received session=%s produced=%s", session_id, produced_count)

        if session_id:
            try:
                cur = get_session_status(session_id) or {}
                update_session_status(
                    session_id,
                    collector_completed=True,
                    articles_found=produced_count,
                    messages_produced=produced_count,
                    completed_signal_received=True,
                    collector={**(cur.get("collector") or {}), "completed": True, "total_produced": produced_count},
                )
                processed = int(cur.get("messages_processed") or 0)
                duplicates = int(cur.get("mongo_duplicates") or 0)
                if (processed + duplicates) >= produced_count:
                    status = "NO_RESULTS" if produced_count == 0 else "COMPLETED"
                    update_session_status(session_id, status=status, completed_at=datetime.utcnow().isoformat())
                    logger.info("Session %s id=%s", status, session_id)
            except Exception:
                logger.exception("Failed handling SESSION_COMPLETE session=%s", session_id)
        return

    # --- Normal article message ---
    session_id = msg.get("session_id") if isinstance(msg, dict) else None

    # Update consumed counter
    if session_id:
        try:
            cur = get_session_status(session_id) or {}
            update_session_status(session_id, messages_consumed=(cur.get("messages_consumed") or 0) + 1)
        except Exception:
            logger.exception("Failed updating messages_consumed")

    if _abort_if_stale(session_id, "article_processing"):
        return

    # --- URL resolution ---
    url = ""
    if isinstance(msg, dict):
        for key in ("url", "origin_link", "link", "guid"):
            v = msg.get(key) or ""
            if isinstance(v, str) and v:
                url = v
                break

    if not url:
        url = f"synthetic://{msg.get('topic', 'unknown')}/{abs(hash(msg.get('content', '')))}"
        logger.warning("No URL found — using synthetic url=%s", url)

    source = (msg.get("source") or "") if isinstance(msg, dict) else ""
    title = (msg.get("title") or "") if isinstance(msg, dict) else ""
    timestamp = (msg.get("timestamp") or datetime.utcnow().isoformat()) if isinstance(msg, dict) else datetime.utcnow().isoformat()

    logger.info("Processing url=%s", url)

    # --- MongoDB setup ---
    collection = get_db().get_collection(MONGO_COLLECTION)
    _ensure_unique_index(collection)

    # --- Article extraction ---
    article_text: Optional[str] = None
    try:
        if source.lower() == "youtube":
            content = (msg.get("content") or "") if isinstance(msg, dict) else ""
            desc = (msg.get("description") or "") if isinstance(msg, dict) else ""
            article_text = f"{content}\n{desc}".strip()
        elif url.startswith("synthetic://"):
            article_text = (msg.get("content") or "") if isinstance(msg, dict) else ""
        else:
            article_text = extract_article(url)
    except Exception:
        logger.exception("Article extraction failed url=%s", url)

    if not article_text:
        logger.warning("Empty article text url=%s — counting as processed", url)
        if session_id:
            try:
                cur = get_session_status(session_id) or {}
                processed = (cur.get("messages_processed") or 0) + 1
                update_session_status(session_id, messages_processed=processed)
                _finalize_session(session_id, processed=processed, duplicates=cur.get("mongo_duplicates") or 0)
            except Exception:
                logger.exception("Failed updating counter on empty article")
        return

    article_text = _clean_text(article_text)

    if _abort_if_stale(session_id, "post_extraction"):
        return

    # --- Language detection & translation ---
    detected_lang = _safe_ai(lambda: detect_language(article_text[:2000]),
                              name="Language detection", default="unknown")

    title_original = title
    title_vi = title
    translated = False

    if detected_lang and detected_lang != "vi":
        translated = True
        if _abort_if_stale(session_id, "pre_translation"):
            return
        title_vi = _safe_ai(lambda: translate_to_vi(title_original),
                             name="Title translation", default=title_original)

    # --- AI enrichment ---
    if session_id:
        update_session_status(session_id, status="AI_PROCESSING")

    if _abort_if_stale(session_id, "pre_enrichment"):
        return

    enriched = _safe_ai(lambda: enrich_article(article_text, session_id=session_id),
                        name="AI enrichment", default={}) or {}

    summary_original = enriched.get("summary")
    summary_vi = summary_original

    if translated and detected_lang != "vi" and summary_original:
        if _abort_if_stale(session_id, "pre_summary_translation"):
            return
        summary_vi = _safe_ai(lambda: translate_to_vi(summary_original),
                               name="Summary translation", default=summary_original)

    search_keyword = (msg.get("search_keyword") or msg.get("keyword") or "unknown") if isinstance(msg, dict) else "unknown"

    # --- Build document ---
    doc = {
        "session_id": session_id,
        "session_started_at": msg.get("session_started_at") if isinstance(msg, dict) else None,
        "title_original": title_original,
        "title": title_vi,
        "url": url,
        "source": source,
        "source_name": msg.get("source_name") if isinstance(msg, dict) else None,
        "country_or_language": (msg.get("country_or_language") or detected_lang) if isinstance(msg, dict) else detected_lang,
        "translated": bool(msg.get("translated", translated)) if isinstance(msg, dict) else translated,
        "timestamp": timestamp,
        "full_text": article_text,
        "summary_original": summary_original,
        "summary": summary_vi,
        "sentiment": enriched.get("sentiment"),
        "topic": enriched.get("topic"),
        "entities": enriched.get("entities", []),
        "keywords": enriched.get("keywords", []),
        "risk_level": enriched.get("risk_level"),
        "language": detected_lang,
        "created_at": datetime.utcnow(),
        "search_keyword": search_keyword,
        "search_keyword_normalized": normalize_keyword(search_keyword),
    }

    if _abort_if_stale(session_id, "pre_insert"):
        return

    # --- MongoDB insert ---
    try:
        collection.insert_one(doc)
        logger.info("Inserted article url=%s", url)

        if session_id:
            cur = get_session_status(session_id) or {}
            processed = (cur.get("messages_processed") or 0) + 1
            duplicates = cur.get("mongo_duplicates") or 0
            update_session_status(session_id,
                                  messages_processed=processed,
                                  mongo_inserted=(cur.get("mongo_inserted") or 0) + 1)
            _finalize_session(session_id, processed=processed, duplicates=duplicates)

    except Exception as e:
        if type(e).__name__ in {"DuplicateKeyError", "DuplicateKeyException"}:
            logger.info("Duplicate skipped url=%s", url)
            if session_id:
                try:
                    cur = get_session_status(session_id) or {}
                    dups = (cur.get("mongo_duplicates") or 0) + 1
                    processed = cur.get("messages_processed") or 0
                    update_session_status(session_id, mongo_duplicates=dups)
                    _finalize_session(session_id, processed=processed, duplicates=dups)
                except Exception:
                    logger.exception("Failed duplicate accounting")
        else:
            logger.exception("MongoDB insert failed url=%s", url)


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def run_sample_loader(path: Optional[str] = None) -> None:
    base = os.path.dirname(os.path.dirname(__file__))
    if path is None:
        path = os.path.normpath(os.path.join(base, "data", "sample_messages.json"))
    if not os.path.exists(path):
        logger.error("Sample file not found: %s", path)
        return
    with open(path, encoding="utf-8") as f:
        messages = json.load(f)
    for msg in messages:
        process_message(msg)


def run_kafka_consumer(kafka_servers: Optional[str] = None,
                       kafka_topic: Optional[str] = None,
                       *,
                       retries: int = 10,
                       retry_backoff_s: float = 2.0) -> None:
    servers = kafka_servers or KAFKA_BOOTSTRAP_SERVERS
    topic = kafka_topic or KAFKA_TOPIC

    if not servers:
        logger.error("KAFKA_BOOTSTRAP_SERVERS not set")
        sys.exit(1)

    logger.info("Starting Kafka consumer servers=%s topic=%s", servers, topic)

    last_err: Optional[Exception] = None
    for attempt in range(1, retries + 1):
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
            logger.info("Kafka connected (attempt %s/%s) topic=%s", attempt, retries, topic)

            for msg in consumer:
                try:
                    process_message(msg.value)
                except Exception:
                    logger.exception("Failed to process message")
            return

        except Exception as e:
            last_err = e
            logger.warning("Kafka unavailable attempt %s/%s: %s — retrying in %ss",
                           attempt, retries, e, retry_backoff_s)
            time.sleep(retry_backoff_s)

    logger.error("Kafka unavailable after %s attempts: %s", retries, last_err)
    sys.exit(1)


if __name__ == "__main__":
    _configure_logging()

    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["sample", "production"],
                        default=os.getenv("MODE", "sample"))
    parser.add_argument("--kafka-servers", default=None)
    parser.add_argument("--kafka-topic", default=None)
    parser.add_argument("--kafka-retries", type=int,
                        default=int(os.getenv("KAFKA_RETRIES", "10")))
    parser.add_argument("--kafka-retry-backoff-s", type=float,
                        default=float(os.getenv("KAFKA_RETRY_BACKOFF_S", "2")))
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
