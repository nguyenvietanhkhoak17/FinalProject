"""Kafka -> scrape -> clean -> AI enrich -> MongoDB pipeline.

This module replaces the old placeholder stream processor.

Adds:
- language detection
- Vietnamese translation for non-VI sources
- stores original+VI summaries/titles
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
from ..ai.language import detect_language
from ..ai.translation import translate_to_vi
from ..database.mongo import get_db
from ..realtime.session import update_session_status, get_session_status, get_active_session_id

from ..scrapers.article_scraper import extract_article


logger = logging.getLogger("stream_processor")

ACTIVE_SEARCH_SESSION_ID: Optional[str] = None
ACTIVE_SESSION_STARTED_AT: Optional[datetime] = None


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
    """Failsafe wrapper for each task."""
    try:
        logger.info("%s...", task_name)
        return fn()
    except Exception:
        logger.exception("%s failed", task_name)
        return default


def _clean_article_text(article_text: str) -> str:
    # normalize whitespace and remove weird formatting
    return re.sub(r"\s+", " ", article_text or "").strip()


def _ensure_unique_index(collection) -> None:
    if os.getenv("MONGO_UNIQUE_URL_INDEX", "true").lower() in {"0", "false", "no"}:
        logger.info("Unique url index disabled via MONGO_UNIQUE_URL_INDEX=false")
        return

    try:
        collection.create_index("url", unique=True)
    except Exception:
        logger.exception("Failed to create unique index on url")


def _parse_iso_timestamp(value: Optional[str]) -> datetime:
    if not value:
        return datetime.min

    normalized = str(value).strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"

    try:
        return datetime.fromisoformat(normalized)
    except Exception:
        try:
            return datetime.strptime(normalized, "%Y-%m-%dT%H:%M:%S.%f")
        except Exception:
            return datetime.min


def _update_active_session_from_message(msg: Any) -> None:
    global ACTIVE_SEARCH_SESSION_ID, ACTIVE_SESSION_STARTED_AT

    if not isinstance(msg, dict):
        return

    session_id = msg.get("session_id")
    session_started_at = msg.get("session_started_at")
    if not session_id:
        return

    started_at = _parse_iso_timestamp(session_started_at) if session_started_at else datetime.utcnow()

    if (
        ACTIVE_SEARCH_SESSION_ID is None
        or ACTIVE_SESSION_STARTED_AT is None
        or started_at > ACTIVE_SESSION_STARTED_AT
    ):
        ACTIVE_SEARCH_SESSION_ID = session_id
        ACTIVE_SESSION_STARTED_AT = started_at
        logger.info(
            "ACTIVE SESSION UPDATED | session_id=%s session_started_at=%s",
            ACTIVE_SEARCH_SESSION_ID,
            ACTIVE_SESSION_STARTED_AT.isoformat(),
        )


def _abort_if_stale(*, session_id: Optional[str], stage: str) -> bool:
    """Return True if the session is cancelled or if it is stale (not the currently active session)."""
    if not session_id:
        # Backward compatibility: treat missing session_id as non-cancellable.
        return False

    try:
        st = get_session_status(session_id) or {}
        status = (st.get("status") or "").upper()
        if status == "CANCELLED":
            logger.info("SESSION CANCELLED | aborting=%s session_id=%s", stage, session_id)
            return True

        # Check if another session became active (this one is now stale)
        active_id = get_active_session_id()
        if active_id and session_id != active_id:
            logger.info("SESSION STALE | session_id=%s is not active_id=%s | aborting=%s", session_id, active_id, stage)
            # Update status in MongoDB to CANCELLED so subsequent checks skip querying active_id
            update_session_status(session_id, status="CANCELLED")
            return True
    except Exception:
        logger.exception("Failed to read session status for cancellation check | session_id=%s", session_id)

    return False



def process_message(msg: Dict[str, Any]) -> None:
    """Process one Kafka message."""

    t_total0 = time.time()

    logger.info("Kafka message received")

    # =========================================================
    # SESSION COMPLETE CONTROL MESSAGE
    # =========================================================

    if isinstance(msg, dict) and msg.get("type") == "SESSION_COMPLETE":

        session_id = msg.get("session_id")
        if _abort_if_stale(session_id=session_id, stage="session_complete_control"):
            return

        logger.info(
            "SESSION COMPLETE MESSAGE RECEIVED | "
            "session=%s produced=%s",
            session_id,
            msg.get("messages_produced"),
        )

        if session_id:

            try:
                current = get_session_status(session_id) or {}

                produced_count = int(msg.get("messages_produced") or 0)

                update_session_status(
                    session_id,
                    collector_completed=True,
                    articles_found=produced_count,
                    messages_produced=produced_count,
                    completed_signal_received=True,
                    collector={
                        **(current.get("collector") or {}),
                        "completed": True,
                        "total_produced": produced_count,
                    },
                )

                logger.info(
                    "SESSION COUNTERS | "
                    "session=%s produced=%s processed=%s duplicates=%s",
                    session_id,
                    produced_count,
                    current.get("messages_processed", 0),
                    current.get("mongo_duplicates", 0),
                )

                processed = int(current.get("messages_processed") or 0)
                duplicates = int(current.get("mongo_duplicates") or 0)
                processed_plus_dups = processed + duplicates

                if processed_plus_dups >= produced_count:
                    final_status = "NO_RESULTS" if produced_count == 0 else "COMPLETED"
                    logger.info(
                        "SESSION FINALIZING | session=%s produced=%s processed=%s duplicates=%s",
                        session_id,
                        produced_count,
                        processed,
                        duplicates,
                    )
                    update_session_status(
                        session_id,
                        status=final_status,
                        completed_at=datetime.utcnow().isoformat(),
                    )
                    logger.info(
                        "SESSION COMPLETED | "
                        "session=%s status=%s",
                        session_id,
                        final_status,
                    )

            except Exception:
                logger.exception(
                    "Failed handling SESSION_COMPLETE "
                    "control message | session=%s",
                    session_id,
                )

        return

    # =========================================================
    # NORMAL ARTICLE MESSAGE
    # =========================================================

    session_id = None

    if isinstance(msg, dict):
        session_id = msg.get("session_id")

    _update_active_session_from_message(msg)

    # =========================================================
    # SESSION CONSUMED COUNTER
    # =========================================================

    try:

        if session_id:

            cur = get_session_status(session_id) or {}

            consumed = (
                cur.get("messages_consumed") or 0
            ) + 1

            update_session_status(
                session_id,
                messages_consumed=consumed,
            )

            logger.info(
                "SESSION STATUS UPDATE | "
                "messages_consumed=%s session=%s",
                consumed,
                session_id,
            )

    except Exception:
        logger.exception(
            "Failed to update messages_consumed"
        )

    # =========================================================
    # CANCELLATION CHECK
    # =========================================================

    if _abort_if_stale(
        session_id=session_id,
        stage="article_processing",
    ):
        return

    logger.info(
        "MESSAGE TOPIC FIELD=%s",
        msg.get("topic"),
    )

    logger.info(
        "CONSUMER ENV TOPIC=%s",
        KAFKA_TOPIC_DEFAULT,
    )

    # =========================================================
    # OBSERVABILITY
    # =========================================================

    try:

        keys = list((msg or {}).keys())

        raw_preview = (
            json.dumps(msg, ensure_ascii=False)[:2000]
            if isinstance(msg, dict)
            else str(msg)[:2000]
        )

        logger.info("RAW MESSAGE KEYS=%s", keys)
        logger.info("RAW MESSAGE PREVIEW=%s", raw_preview)

    except Exception:
        logger.exception(
            "Failed logging raw Kafka payload"
        )

    # =========================================================
    # URL RESOLUTION
    # =========================================================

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
            "Missing URL, generating synthetic URL"
        )

        synthetic_hash = abs(
            hash(msg.get("content", ""))
        )

        url = (
            f"synthetic://"
            f"{msg.get('topic', 'unknown')}/"
            f"{synthetic_hash}"
        )

    logger.info("Received article: %s", url)

    # =========================================================
    # MONGO INIT
    # =========================================================

    db = get_db()

    collection = db.get_collection(
        MONGO_COLLECTION
    )

    _ensure_unique_index(collection)

    # =========================================================
    # ARTICLE EXTRACTION
    # =========================================================

    article_text: Optional[str] = None

    try:
        is_youtube = (source or "").lower() == "youtube"

        if is_youtube:
            comment_text = msg.get("content", "") if isinstance(msg, dict) else ""
            description_text = msg.get("description", "") if isinstance(msg, dict) else ""
            article_text = f"{comment_text}\n{description_text}".strip()
        elif (
            isinstance(url, str)
            and url.startswith("synthetic://")
        ):

            article_text = (
                msg.get("content", "")
                if isinstance(msg, dict)
                else ""
            )

        else:

            article_text = extract_article(url)

    except Exception:

        logger.exception(
            "Article extraction failed url=%s",
            url,
        )

        article_text = None

    if not article_text:

        logger.warning(
            "Article extraction failed url=%s",
            url,
        )

        # Still count this message so session finalization counters stay accurate.
        try:
            if session_id:
                cur = get_session_status(session_id) or {}
                processed = (cur.get("messages_processed") or 0) + 1
                duplicates = cur.get("mongo_duplicates") or 0
                update_session_status(session_id, messages_processed=processed)

                collector_info = cur.get("collector") or {}
                total_produced = (
                    collector_info.get("total_produced")
                    or cur.get("messages_produced")
                    or 0
                )
                collector_completed = (
                    collector_info.get("completed")
                    or cur.get("collector_completed")
                    or False
                )
                if collector_completed and (processed + duplicates) >= int(total_produced):
                    final_status = "NO_RESULTS" if int(total_produced) == 0 else "COMPLETED"
                    update_session_status(
                        session_id,
                        status=final_status,
                        completed_at=datetime.utcnow().isoformat(),
                    )
                    logger.info("SESSION COMPLETED (extraction fail) | session=%s status=%s", session_id, final_status)
        except Exception:
            logger.exception("Failed to update session counter on extraction failure")

        return

    article_text = _clean_article_text(
        article_text
    )

    if _abort_if_stale(
        session_id=session_id,
        stage="post_extraction",
    ):
        return

    # =========================================================
    # LANGUAGE DETECTION
    # =========================================================

    if _abort_if_stale(session_id=session_id, stage="pre_language_detection"):
        return

    detected_lang = _safe_run_ai(
        lambda: detect_language(
            article_text[:2000]
        ),
        task_name="Language detection",
        default="unknown",
    )

    translated = False
    title_original = title
    summary_original = None
    title_vi = title

    if detected_lang and detected_lang != "vi":

        translated = True

        if _abort_if_stale(session_id=session_id, stage="pre_title_translation"):
            return

        title_vi = _safe_run_ai(
            lambda: translate_to_vi(
                title_original
            ),
            task_name="Translate title",
            default=title_original,
        )

    # =========================================================
    # AI ENRICHMENT
    # =========================================================

    enriched = {}

    try:

        if session_id:

            update_session_status(
                session_id,
                status="AI_PROCESSING",
            )

        if _abort_if_stale(session_id=session_id, stage="pre_ai_enrichment"):
            return

        enriched = (
            _safe_run_ai(
                lambda: enrich_article(
                    article_text,
                    session_id=session_id,
                ),
                task_name="AI enrichment",
                default={},
            )
            or {}
        )

    except Exception:

        logger.exception(
            "AI enrichment failed"
        )

    summary = enriched.get("summary")
    summary_original = summary

    if translated and detected_lang != "vi":

        if _abort_if_stale(session_id=session_id, stage="pre_summary_translation"):
            return

        summary_vi = _safe_run_ai(
            lambda: translate_to_vi(
                summary_original or ""
            ),
            task_name="Translate summary",
            default=summary_original,
        )

    else:

        summary_vi = summary_original

    sentiment = enriched.get("sentiment")
    topic = enriched.get("topic")
    entities = enriched.get("entities", [])
    keywords = enriched.get("keywords", [])
    risk_level = enriched.get("risk_level")

    search_keyword = (
        msg.get("search_keyword")
        or msg.get("keyword")
        or "unknown"
    )

    from ..realtime.session import normalize_keyword

    search_keyword_normalized = normalize_keyword(
        search_keyword
    )

    # =========================================================
    # FINAL DOCUMENT
    # =========================================================

    doc = {
        "session_id": session_id,
        "session_started_at": msg.get(
            "session_started_at"
        ),
        "title_original": title_original,
        "title": title_vi,
        "url": url,
        "source": source,
        "source_name": msg.get("source_name"),
        "country_or_language": (
            msg.get("country_or_language")
            or detected_lang
        ),
        "translated": bool(
            msg.get("translated", translated)
        ),
        "timestamp": timestamp,
        "full_text": article_text,
        "summary_original": summary_original,
        "summary": summary_vi,
        "sentiment": sentiment,
        "topic": topic,
        "entities": entities,
        "keywords": keywords,
        "risk_level": risk_level,
        "language": detected_lang,
        "created_at": datetime.utcnow(),
        "search_keyword": search_keyword,
        "search_keyword_normalized": (
            search_keyword_normalized
        ),
    }

    # =========================================================
    # MONGO INSERT
    # =========================================================

    if _abort_if_stale(
        session_id=session_id,
        stage="pre_mongo_insert",
    ):
        return

    try:

        collection.insert_one(doc)

        logger.info(
            "MONGO INSERT SUCCESS"
        )

        if session_id:

            cur = (
                get_session_status(session_id)
                or {}
            )

            inserted = (
                cur.get("mongo_inserted")
                or 0
            ) + 1

            update_session_status(
                session_id,
                mongo_inserted=inserted,
            )

    except Exception as e:

        logger.info(
            "Mongo insert exception type=%s url=%s",
            type(e).__name__,
            url,
        )

        # =====================================================
        # DUPLICATE HANDLING
        # =====================================================

        if type(e).__name__ in {
            "DuplicateKeyError",
            "DuplicateKeyException",
        }:

            logger.info(
                "Duplicate article skipped url=%s",
                url,
            )

            try:

                if session_id:

                    cur = (
                        get_session_status(
                            session_id
                        )
                        or {}
                    )

                    dups = (
                        cur.get("mongo_duplicates")
                        or 0
                    ) + 1

                    update_session_status(
                        session_id,
                        mongo_duplicates=dups,
                    )

                    collector_info = (
                        cur.get("collector")
                        or {}
                    )

                    total_produced = (
                        collector_info.get(
                            "total_produced"
                        )
                        or cur.get(
                            "messages_produced"
                        )
                        or 0
                    )

                    processed = (
                        cur.get(
                            "messages_processed"
                        )
                        or 0
                    )

                    processed_plus_dups = (
                        processed + dups
                    )

                    collector_completed = (
                        collector_info.get(
                            "completed"
                        )
                        or cur.get(
                            "collector_completed"
                        )
                        or False
                    )

                    logger.info(
                        "SESSION COUNTERS | "
                        "session=%s produced=%s "
                        "processed=%s duplicates=%s",
                        session_id,
                        total_produced,
                        processed,
                        dups,
                    )

                    if (
                        collector_completed
                        and processed_plus_dups
                        >= int(total_produced)
                    ):

                        final_status = (
                            "NO_RESULTS"
                            if int(total_produced)
                            == 0
                            else "COMPLETED"
                        )

                        logger.info(
                            "SESSION FINALIZING | "
                            "session=%s status=%s",
                            session_id,
                            final_status,
                        )
                        update_session_status(
                            session_id,
                            status=final_status,
                            completed_at=datetime.utcnow().isoformat(),
                        )

                        logger.info(
                            "SESSION COMPLETED | "
                            "session=%s status=%s",
                            session_id,
                            final_status,
                        )

            except Exception:

                logger.exception(
                    "Failed duplicate accounting"
                )

            return

        logger.exception(
            "Mongo insert failed url=%s",
            url,
        )

        return

    # =========================================================
    # FINALIZATION LOGIC
    # =========================================================

    try:

        if session_id:

            cur = (
                get_session_status(session_id)
                or {}
            )

            processed = (
                cur.get("messages_processed")
                or 0
            ) + 1

            duplicates = (
                cur.get("mongo_duplicates")
                or 0
            )

            update_session_status(
                session_id,
                messages_processed=processed,
            )

            collector_info = (
                cur.get("collector")
                or {}
            )

            total_produced = (
                collector_info.get(
                    "total_produced"
                )
                or cur.get(
                    "messages_produced"
                )
                or 0
            )

            collector_completed = (
                collector_info.get(
                    "completed"
                )
                or cur.get(
                    "collector_completed"
                )
                or False
            )

            processed_plus_dups = (
                processed + duplicates
            )

            logger.info(
                "SESSION COUNTERS | "
                "session=%s produced=%s "
                "processed=%s duplicates=%s",
                session_id,
                total_produced,
                processed,
                duplicates,
            )

            if (
                collector_completed
                and processed_plus_dups
                >= int(total_produced)
            ):

                final_status = (
                    "NO_RESULTS"
                    if int(total_produced) == 0
                    else "COMPLETED"
                )

                update_session_status(
                    session_id,
                    status=final_status,
                    completed_at=datetime.utcnow().isoformat(),
                )

                logger.info(
                    "SESSION FINALIZING | "
                    "session=%s status=%s",
                    session_id,
                    final_status,
                )

                logger.info(
                    "SESSION COMPLETED | "
                    "session=%s produced=%s "
                    "processed=%s duplicates=%s",
                    session_id,
                    total_produced,
                    processed,
                    duplicates,
                )

    except Exception as e:

        logger.exception(
            "Failed session finalization: %s",
            e,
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
            logger.info("SUBSCRIBED TOPICS: %s", consumer.subscription())

            for msg in consumer:
                try:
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
    parser.add_argument("--mode", choices=["sample", "production"], default=os.getenv("MODE", "sample"))
    parser.add_argument("--kafka-servers", default=None)
    parser.add_argument("--kafka-topic", default=None)
    parser.add_argument("--kafka-retries", type=int, default=int(os.getenv("KAFKA_RETRIES", "10")))
    parser.add_argument("--kafka-retry-backoff-s", type=float, default=float(os.getenv("KAFKA_RETRY_BACKOFF_S", "2")))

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

