"""RSS collector for Vietnamese + global sources.

MVP notes:
- RSS is ONLY for article discovery.
- Kafka messages must contain URL + metadata only.
- On-demand: run once per keyword then exit.
"""

import os
import json
import time
import argparse
import re
import logging
from datetime import datetime
from typing import Any, Dict, Optional

import feedparser
import requests

from ..kafka.producer import get_producer
from ..realtime.session import update_session_status, get_session_status


# =========================================================
# Logging
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("rss_collector")


# =========================================================
# Configuration
# =========================================================

RSS_FEEDS = [
    {"name": "vnexpress", "url": "https://vnexpress.net/rss/tin-moi-nhat.rss", "language": "vi"},
    {"name": "vnexpress", "url": "https://vnexpress.net/rss/kinh-doanh.rss", "language": "vi"},
    {"name": "tuoitre", "url": "https://tuoitre.vn/rss/tin-moi-nhat.rss", "language": "vi"},
    {"name": "dantri", "url": "https://dantri.com.vn/rss/tin-moi-nhat.xml", "language": "vi"},
    {"name": "thanhnien", "url": "https://thanhnien.vn/rss/tin-moi-nhat.rss", "language": "vi"},
    {"name": "cafef", "url": "https://cafef.vn/rss/cafe-tin-moi-nhat.chn", "language": "vi"},
    {"name": "vietnamnet", "url": "https://vietnamnet.vn/rss/tin-moi-nhat.rss", "language": "vi"},
]

GLOBAL_RSS_TEMPLATES = [
    {"name": "google_news", "url": "https://news.google.com/rss/search?q={keyword}", "language": "en"},
    {"name": "google_news_en_us", "url": "https://news.google.com/rss/search?q={keyword}&hl=en-US&gl=US&ceid=US:en", "language": "en"},
    {"name": "google_news_vi_vn", "url": "https://news.google.com/rss/search?q={keyword}&hl=vi&gl=VN&ceid=VN:vi", "language": "vi"},
    {"name": "google_news_en_gb", "url": "https://news.google.com/rss/search?q={keyword}&hl=en-GB&gl=GB&ceid=GB:en", "language": "en"},
    {"name": "google_news_au", "url": "https://news.google.com/rss/search?q={keyword}&hl=en-AU&gl=AU&ceid=AU:en", "language": "en"},
    {"name": "google_news_ca", "url": "https://news.google.com/rss/search?q={keyword}&hl=en-CA&gl=CA&ceid=CA:en", "language": "en"},
    {"name": "bing_news", "url": "https://www.bing.com/news/search?q={keyword}&format=rss", "language": "en"},
    {"name": "yahoo_news", "url": "https://news.search.yahoo.com/rss?p={keyword}", "language": "en"},
]

GLOBAL_CANDIDATE_FEEDS_MAX = int(os.getenv("GLOBAL_CANDIDATE_FEEDS_MAX", "8"))
LOCAL_MATCH_THRESHOLD = int(os.getenv("LOCAL_MATCH_THRESHOLD", "12"))

FEED_REQUEST_TIMEOUT_SECS = int(os.getenv("RSS_FEED_TIMEOUT_SECS", "15"))

KAFKA_TOPIC_DEFAULT = os.getenv("KAFKA_TOPIC", "social_topic")

SEEN_ENTRIES = set()

def publish_session_complete(
    producer,
    topic: str,
    session_id: str,
    keyword: str,
    produced_count: int,
):
    payload = {
        "type": "SESSION_COMPLETE",
        "session_id": session_id,
        "search_keyword": keyword,
        "messages_produced": produced_count,
        "timestamp": datetime.utcnow().isoformat(),
    }

    producer.send(topic, value=payload)
    producer.flush()

    logger.info(
        "SESSION COMPLETE MESSAGE SENT | session_id=%s produced=%s",
        session_id,
        produced_count,
    )


# =========================================================
# Helpers
# =========================================================


def _normalize_text(text: str) -> str:
    """Normalize Vietnamese/Multilingual text while keeping word boundaries."""
    if text is None:
        return ""

    # Unicode normalization (NFC)
    try:
        import unicodedata

        text = unicodedata.normalize("NFC", text)
    except Exception:
        pass

    text = text.lower()

    # Replace punctuation-like chars with spaces (preserves boundaries)
    # Keep letters/digits/whitespace and Vietnamese diacritics range.
    text = re.sub(r"[^0-9a-z\u00C0-\u024F\u1E00-\u1EFF\s-]", " ", text, flags=re.UNICODE)

    # Collapse whitespace
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _tokenize_vi_en(text: str) -> list[str]:
    """Tokenize into word-like units for Vietnamese/global text.

    Avoids naive substring matching.
    """
    norm = _normalize_text(text)
    if not norm:
        return []

    # Split on whitespace; keep hyphenated tokens as two tokens.
    # (We already allowed '-' in normalize, so treat it as separator.)
    norm = norm.replace("-", " ")
    tokens = [t for t in norm.split(" ") if t]
    return tokens


def _score_tokens_in_text(
    *,
    keyword_tokens: list[str],
    text_tokens: list[str],
) -> tuple[float, dict]:
    """Token-set overlap scoring with simple repetition boost."""
    if not keyword_tokens:
        return 0.0, {"token_matches": [], "token_set_ratio": 0.0, "repetition_factor": 1.0}

    text_set = set(text_tokens)
    matched = [t for t in keyword_tokens if t in text_set]

    if not matched:
        return 0.0, {
            "token_matches": [],
            "token_set_ratio": 0.0,
            "repetition_factor": 1.0,
        }

    # Base: fraction of keyword tokens found in text
    token_set_ratio = len(set(matched)) / max(1, len(set(keyword_tokens)))

    # Repetition factor: how often matched tokens occur
    rep = 0
    matched_set = set(matched)
    for t in matched_set:
        rep += text_tokens.count(t)

    repetition_factor = 1.0 + min(1.5, rep / (len(matched_set) * 3.0))

    score = token_set_ratio * repetition_factor

    return float(score), {
        "token_matches": matched,
        "token_set_ratio": float(token_set_ratio),
        "repetition_factor": float(repetition_factor),
    }


def match_keyword_with_relevance(text: str, keyword: str) -> tuple[bool, dict]:
    """Relevance-aware keyword matching with word-boundary tokenization.

    Returns:
      (accepted, debug)
    """

    if not keyword or not keyword.strip():
        return True, {
            "keyword": keyword,
            "reason": "empty_keyword_accept",
            "relevance_score": 0.0,
        }

    if not text:
        return False, {
            "keyword": keyword,
            "reason": "empty_text_reject",
            "relevance_score": 0.0,
        }

    # Normalize + tokenize both sides
    keyword_tokens = _tokenize_vi_en(keyword)
    text_tokens = _tokenize_vi_en(text)

    if not keyword_tokens:
        return False, {
            "keyword": keyword,
            "reason": "no_keyword_tokens",
            "relevance_score": 0.0,
        }

    score, details = _score_tokens_in_text(keyword_tokens=keyword_tokens, text_tokens=text_tokens)

    # Acceptance threshold: strict enough to avoid substring accidents.
    # For short keywords (1 token), require near-full match.
    if len(set(keyword_tokens)) == 1:
        threshold = 0.65
    else:
        threshold = 0.5

    accepted = score >= threshold

    debug = {
        "keyword": keyword,
        "keyword_tokens": keyword_tokens,
        "token_matches": details.get("token_matches"),
        "token_set_ratio": details.get("token_set_ratio"),
        "repetition_factor": details.get("repetition_factor"),
        "relevance_score": score,
        "accepted": accepted,
        "threshold": threshold,
    }

    return accepted, debug


def match_keyword(text: str, keyword: str) -> bool:
    """Backward-compatible boolean matcher.

    IMPORTANT: No naive substring matching.
    """
    accepted, _debug = match_keyword_with_relevance(text=text, keyword=keyword)
    return accepted




def _build_discovery_text(entry: Dict[str, Any]) -> str:
    """Build discovery-stage search text from RSS fields."""


    parts = [
        entry.get("title", "") or "",
        entry.get("summary", "") or "",
        entry.get("description", "") or "",
        entry.get("content", "") or "",
        # feedparser sometimes exposes categories
        " ".join(entry.get("tags", []) or []),
    ]

    # Flatten potential lists/dicts inside entry.get("content") etc.
    flat_parts = []
    for p in parts:
        if isinstance(p, str):
            flat_parts.append(p)
        elif p is None:
            continue
        else:
            try:
                flat_parts.append(str(p))
            except Exception:
                pass

    return " ".join([p for p in flat_parts if p]).strip()


def _normalize_timestamp(entry: Dict[str, Any]) -> str:
    published_parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if published_parsed:
        try:
            import time as _time

            return datetime.utcfromtimestamp(_time.mktime(published_parsed)).isoformat()
        except Exception:
            pass
    return datetime.utcnow().isoformat()


def normalize_discovery(
    entry: Dict[str, Any],
    *,
    feed_title: str,
    matched_keyword: str,
    source_name: str,
    source_language: str,
    translated: bool = False,
    session_id: Optional[str] = None,
    session_started_at: Optional[str] = None,
) -> Dict[str, Any]:
    """Normalize RSS item into discovery-only schema."""

    title = entry.get("title", "") or ""
    url = entry.get("link") or entry.get("id") or ""

    return {
        "source": source_name,
        "source_name": source_name,
        "country_or_language": source_language,
        "translated": translated,
        "author": feed_title or source_name or "rss",
        "title": title,
        "url": url,
        "timestamp": _normalize_timestamp(entry),
        # Topic must be the actual keyword (used by dashboard filtering)
        "topic": (matched_keyword or "").strip(),
        # Propagate the ORIGINAL user search keyword for dashboard filtering
        "search_keyword": (matched_keyword or "").strip(),
        "language": source_language,
        "origin_link": url,
        "session_id": session_id,
        "session_started_at": session_started_at,
    }


def fetch_feed(url: str) -> Optional[str]:
    """Fetch RSS feed safely."""

    logger.info("Fetching RSS feed: %s", url)

    try:
        response = requests.get(
            url,
            timeout=FEED_REQUEST_TIMEOUT_SECS,
            headers={"User-Agent": "Mozilla/5.0 (compatible; SocialPulse/1.0)"},
        )
    except Exception:
        logger.exception("Failed to fetch RSS feed: %s", url)
        return None

    content_type = response.headers.get("Content-Type", "")

    if response.status_code >= 400:
        logger.warning("RSS HTTP error status=%s url=%s", response.status_code, url)
        return None

    if "xml" not in content_type.lower() and "rss" not in content_type.lower():
        logger.warning("Skipping non-RSS response: %s", url)
        return None

    return response.text


def parse_feed(raw_text: str, url: str):
    """Parse RSS safely."""

    try:
        return feedparser.parse(raw_text)
    except Exception:
        logger.exception("Failed to parse RSS feed: %s", url)
        return None


def _entry_id(entry: Dict[str, Any]) -> str:
    return (
        entry.get("id")
        or entry.get("link")
        or (entry.get("title", "") + str(entry.get("published", "")))
        or ""
    )


def process_feed(
    feed_obj: Dict[str, str],
    keyword: str,
    producer,
    kafka_topic: str,
    session_id: Optional[str] = None,
    session_started_at: Optional[str] = None,
) -> int:
    """Process one RSS feed with session cancellation support.

    Returns number of Kafka messages produced.
    """

    url = feed_obj["url"]
    source_name = feed_obj.get("name") or "rss"
    source_language = feed_obj.get("language") or "vi"

    t_fetch0 = time.time()
    raw_text = fetch_feed(url)
    t_fetch = time.time() - t_fetch0
    logger.info("Feed fetch duration=%.2fs url=%s", t_fetch, url)

    # Update session status: mark this feed as scanned
    try:
        if session_id:
            cur = get_session_status(session_id) or {}
            feeds_scanned = (cur.get("feeds_scanned") or 0) + 1
            update_session_status(session_id, status="FETCHING", feeds_scanned=feeds_scanned, fetch_started_at=cur.get("fetch_started_at") or datetime.utcnow().isoformat())
            logger.info("SESSION STATUS UPDATE | feed_scanned=%s session=%s", feeds_scanned, session_id)
    except Exception:
        logger.exception("Failed updating session status for feed scan")

    if not raw_text:
        return 0

    feed = parse_feed(raw_text, url)
    if not feed:
        return 0

    feed_title = ""
    if hasattr(feed, "feed"):
        feed_title = feed.feed.get("title", "") or ""

    produced = 0

    for entry in getattr(feed, "entries", []) or []:

        eid = _entry_id(entry)
        if not eid or eid in SEEN_ENTRIES:
            continue

        discovery_text = _build_discovery_text(entry)
        if not match_keyword(discovery_text, keyword):
            continue

        unified = normalize_discovery(
            entry,
            feed_title=feed_title,
            matched_keyword=keyword,
            source_name=source_name,
            source_language=source_language,
            translated=False,
            session_id=session_id,
            session_started_at=session_started_at,
        )

        if not unified.get("url"):
            continue

        try:
            producer.send(kafka_topic, unified)
            produced += 1
            # update kafka produced counter
            try:
                if session_id:
                    cur = get_session_status(session_id) or {}
                    produced_total = (cur.get("kafka_messages_produced") or 0) + 1
                    update_session_status(session_id, kafka_messages_produced=produced_total, messages_produced=produced_total)
                    logger.info("KAFKA PRODUCED | session=%s total=%s", session_id, produced_total)
            except Exception:
                logger.exception("Failed to update session kafka produced counter")
        except Exception:
            logger.exception("Failed to send discovery to Kafka | topic=%s", kafka_topic)
            try:
                if session_id:
                    cur = get_session_status(session_id) or {}
                    failed = (cur.get("kafka_messages_failed") or 0) + 1
                    update_session_status(session_id, kafka_messages_failed=failed)
            except Exception:
                logger.exception("Failed to update session kafka failed counter")

        SEEN_ENTRIES.add(eid)

    logger.info("Feed processing complete | feed_url=%s produced=%s duration=%.2fs", url, produced, time.time() - t_fetch0)
    return produced


# =========================================================
# Sample Mode
# =========================================================


def run_sample(
    keyword: str,
    producer,
    kafka_topic: str,
    session_id: Optional[str] = None,
    session_started_at: Optional[str] = None,
) -> None:
    base = os.path.join(os.path.dirname(__file__), "..", "..")
    sample_path = os.path.normpath(os.path.join(base, "data", "sample_messages.json"))

    if not os.path.exists(sample_path):
        logger.warning("Sample data not found: %s", sample_path)
        return

    with open(sample_path, encoding="utf-8") as f:
        arr = json.load(f)

    produced_count = 0
    for msg in arr:
        entry = {
            "title": msg.get("content", "") or msg.get("title", ""),
            "url": msg.get("url", ""),
            "origin_link": msg.get("origin_link", ""),
            "source": msg.get("source", "rss"),
        }

        unified = {
            "source": entry.get("source", "rss"),
            "source_name": entry.get("source", "rss"),
            "country_or_language": "vi",
            "translated": False,
            "author": msg.get("source", "rss"),
            "title": entry.get("title", ""),
            "url": entry.get("url") or entry.get("origin_link") or msg.get("origin_link") or "",
            "timestamp": msg.get("timestamp") or datetime.utcnow().isoformat(),
            "topic": keyword,
            "search_keyword": keyword,
            "language": "vi",
            "origin_link": entry.get("origin_link") or entry.get("url") or "",
            "session_id": session_id,
            "session_started_at": session_started_at,
        }

        if not unified.get("url"):
            continue

        producer.send(kafka_topic, unified)
        produced_count += 1

    logger.info("Loaded sample messages into Kafka topic=%s", kafka_topic)
    publish_session_complete(
    producer=producer,
    topic=kafka_topic,
    session_id=session_id,
    keyword=keyword,
    produced_count=produced_count,
    )


# =========================================================
# Main
# =========================================================


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keyword", required=True, help="Keyword filter")
    parser.add_argument("--session-id", required=False, default=None, help="Realtime session id")
    parser.add_argument(
        "--session-started-at",
        required=False,
        default=None,
        help="Realtime session start timestamp",
    )

    parser.add_argument("--mode", choices=["live", "sample"], default="live")
    parser.add_argument("--kafka-topic", default=KAFKA_TOPIC_DEFAULT)
    args = parser.parse_args()

    logger.info("Kafka topic: %s", args.kafka_topic)
    producer = get_producer()

    session_id = args.session_id
    # Session id is required for cooperative cancellation. If absent, keep backwards compatibility.


    if args.mode == "sample":
        logger.info("Running SAMPLE mode keyword=%s", args.keyword)
        run_sample(
            args.keyword,
            producer,
            args.kafka_topic,
            session_id=session_id,
            session_started_at=args.session_started_at,
        )
        return


    logger.info("Starting LIVE RSS collector keyword=%s", args.keyword)

    try:
        local_match_count = 0
        global_match_count = 0

        # =====================================================
        # LOCAL RSS FEEDS
        # =====================================================

        for feed in RSS_FEEDS:
            try:
                produced = process_feed(
                    feed,
                    args.keyword,
                    producer,
                    args.kafka_topic,
                    session_id=session_id,
                    session_started_at=args.session_started_at,
                )

                local_match_count += produced

            except Exception:
                logger.exception(
                    "Error processing local feed: %s",
                    feed.get("url"),
                )

        logger.info(
            "LOCAL MATCH COUNT | keyword=%s count=%s threshold=%s",
            args.keyword,
            local_match_count,
            LOCAL_MATCH_THRESHOLD,
        )

        # =====================================================
        # GLOBAL FALLBACK
        # =====================================================

        if local_match_count < LOCAL_MATCH_THRESHOLD:

            logger.info(
                "GLOBAL FALLBACK ACTIVATED | keyword=%s local_match_count=%s",
                args.keyword,
                local_match_count,
            )

            global_feeds = []

            for tmpl in GLOBAL_RSS_TEMPLATES[:GLOBAL_CANDIDATE_FEEDS_MAX]:

                global_feeds.append(
                    {
                        "name": tmpl.get("name") or "google_news",
                        "language": tmpl.get("language") or "en",
                        "url": tmpl["url"].format(keyword=args.keyword),
                    }
                )

            for gf in global_feeds:

                try:
                    produced = process_feed(
                        gf,
                        args.keyword,
                        producer,
                        args.kafka_topic,
                        session_id=session_id,
                        session_started_at=args.session_started_at,
                    )

                    global_match_count += produced

                except Exception:
                    logger.exception(
                        "Error processing global fallback feed: %s",
                        gf.get("url"),
                    )

        # =====================================================
        # FINAL TOTAL
        # =====================================================

        total_produced = local_match_count + global_match_count

        logger.info(
            "FINAL ARTICLES PRODUCED | keyword=%s local=%s global=%s total=%s",
            args.keyword,
            local_match_count,
            global_match_count,
            total_produced,
        )

        # =====================================================
        # SESSION STATUS UPDATE
        # =====================================================

        if session_id:

            update_session_status(
                session_id,
                status="PROCESSING",
                articles_found=total_produced,
                messages_produced=total_produced,
                fetch_completed_at=datetime.utcnow().isoformat(),
            )

        # =====================================================
        # SEND FINAL CONTROL MESSAGE
        # =====================================================

        publish_session_complete(
            producer=producer,
            topic=args.kafka_topic,
            session_id=session_id,
            keyword=args.keyword,
            produced_count=total_produced,
        )

        logger.info(
            "RSS COLLECTOR FINISHED | keyword=%s total_produced=%s",
            args.keyword,
            total_produced,
        )

    except KeyboardInterrupt:
        logger.info("RSS collector interrupted")

    except Exception:
        logger.exception("Fatal RSS collector error")


if __name__ == "__main__":
    main()

