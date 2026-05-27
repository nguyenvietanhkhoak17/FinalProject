"""RSS collector for Vietnamese news sources.

MVP notes:
- RSS is ONLY for article discovery.
- Kafka messages must contain URL + metadata only.
"""

import os
import time
import json
import argparse
import logging
from datetime import datetime

import feedparser
import requests

from ..kafka.producer import get_producer


# =========================================================
# Logging
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger("rss_collector")


# =========================================================
# Configuration
# =========================================================

RSS_FEEDS = [
    # VnExpress
    "https://vnexpress.net/rss/tin-moi-nhat.rss",
    "https://vnexpress.net/rss/kinh-doanh.rss",

    # Tuoi Tre
    "https://tuoitre.vn/rss/tin-moi-nhat.rss",

    # Vietnam News
    "https://vietnamnews.vn/rss/economy.rss",
    "https://vietnamnews.vn/rss/society.rss",
]

FEED_REQUEST_TIMEOUT_SECS = int(
    os.getenv("RSS_FEED_TIMEOUT_SECS", "15")
)

# NOTE: This collector is ON-DEMAND only.
# It must run ONCE per keyword and then exit (no background polling / no while-True loops).




KAFKA_TOPIC_DEFAULT = os.getenv(
    "KAFKA_TOPIC",
    "social_topic"
)

SEEN_ENTRIES = set()


# =========================================================
# Helpers
# =========================================================

def match_keyword(text: str, keyword: str) -> bool:
    """Return True if keyword exists inside text.

    Empty keyword matches everything.
    """

    if not keyword or not keyword.strip():
        return True

    if not text:
        return False

    return keyword.lower().strip() in text.lower()


def normalize_discovery(entry, feed_title, matched_keyword, keyword):

    """Normalize RSS item into discovery-only schema."""

    title = entry.get("title", "") or ""

    # RSS is discovery-only: send URL, but never RSS summary as content.
    url = entry.get("link") or entry.get("id") or ""

    published_parsed = (
        entry.get("published_parsed")
        or entry.get("updated_parsed")
    )

    if published_parsed:
        try:
            import time as _time

            timestamp = datetime.utcfromtimestamp(
                _time.mktime(published_parsed)
            ).isoformat()
        except Exception:
            timestamp = datetime.utcnow().isoformat()
    else:
        timestamp = datetime.utcnow().isoformat()

    return {
        "source": "rss",
        "author": feed_title or "rss",
        "title": title,
        "url": url,
        "timestamp": timestamp,
        # Topic must be the actual keyword (used by dashboard filtering)
        "topic": (matched_keyword or "").strip(),
        # Propagate the ORIGINAL user search keyword for dashboard filtering
        "search_keyword": (matched_keyword or "").strip(),


        "language": "vi",

        "origin_link": url,
        # IMPORTANT: no "content" field; downstream scraper will fetch full article.
    }



# =========================================================
# RSS Processing
# =========================================================

def fetch_feed(url: str):
    """Fetch RSS feed safely."""

    logger.info("Fetching RSS feed: %s", url)

    try:
        response = requests.get(
            url,
            timeout=FEED_REQUEST_TIMEOUT_SECS,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; SocialPulse/1.0)",
            },
        )
    except Exception:
        logger.exception("Failed to fetch RSS feed: %s", url)
        return None

    logger.info("Status: %s", response.status_code)

    content_type = response.headers.get("Content-Type", "")
    logger.info("Content-Type: %s", content_type)

    # Reject obvious non-RSS responses
    if "xml" not in content_type.lower() and "rss" not in content_type.lower():
        logger.warning("Skipping non-RSS response: %s", url)
        return None

    return response.text


def parse_feed(raw_text: str, url: str):
    """Parse RSS safely."""

    try:
        feed = feedparser.parse(raw_text)
    except Exception:
        logger.exception("Failed to parse RSS feed: %s", url)
        return None

    logger.info(
        "Parsed feed successfully | entries=%s",
        len(getattr(feed, "entries", []) or []),
    )

    return feed


def process_feed(url, keyword, producer, kafka_topic):
    """Process one RSS feed."""

    raw_text = fetch_feed(url)
    if not raw_text:
        return

    feed = parse_feed(raw_text, url)
    if not feed:
        return

    feed_title = ""
    if hasattr(feed, "feed"):
        feed_title = feed.feed.get("title", "") or ""

    for entry in feed.entries:
        entry_id = (
            entry.get("id")
            or entry.get("link")
            or (
                entry.get("title", "") + entry.get("published", "")
            )
        )

        if not entry_id:
            continue

        if entry_id in SEEN_ENTRIES:
            continue

        # Keyword filter uses RSS title/description only (discovery stage).
        discovery_text = " ".join(
            [
                entry.get("title", ""),
                entry.get("summary", ""),
                entry.get("description", ""),
            ]
        )

        if not match_keyword(discovery_text, keyword):
            logger.debug("Skipped article: %s", (entry.get("title", "") or "")[:60])
            continue

        unified = normalize_discovery(entry, feed_title, keyword, keyword)


        if not unified.get("url"):
            continue

        try:
            logger.info(
                "PRODUCING TO TOPIC=%s TITLE=%s",
                kafka_topic,
                (entry.get("title", "") or "")[:120],
            )
            logger.info("ACTUAL PRODUCER SEND TOPIC=%s", kafka_topic)
            producer.send(kafka_topic, unified)
            logger.info(
                "Sent discovery to Kafka | title=%s",
                (entry.get("title", "") or "")[:80],
            )
        except Exception:
            logger.exception("Failed to send article discovery to Kafka")

        SEEN_ENTRIES.add(entry_id)


# =========================================================
# Sample Mode
# =========================================================

def run_sample(keyword, producer, kafka_topic):
    base = os.path.join(os.path.dirname(__file__), "..", "..")

    sample_path = os.path.normpath(os.path.join(base, "data", "sample_messages.json"))
    if not os.path.exists(sample_path):
        logger.warning("Sample data not found: %s", sample_path)
        return

    with open(sample_path, encoding="utf-8") as f:
        arr = json.load(f)

    for msg in arr:
        # sample_messages.json currently stores "content"; map it to a pseudo-URL-less message.
        # We keep behavior: only send fields we need.
        entry = {
            "title": msg.get("content", "") or msg.get("title", ""),
            "url": msg.get("url", ""),
            "origin_link": msg.get("origin_link", ""),
            "source": msg.get("source", "rss"),
        }

        unified = {
            "source": entry.get("source", "rss"),
            "author": msg.get("source", "rss"),
            "title": entry.get("title", ""),
            "url": entry.get("url") or entry.get("origin_link") or msg.get("origin_link") or "",
            "timestamp": msg.get("timestamp") or datetime.utcnow().isoformat(),
            "topic": keyword,
            "language": "vi",
            "origin_link": entry.get("origin_link") or entry.get("url") or "",
        }

        if not unified.get("url"):
            # Skip sample items that don't contain a URL; scraper requires a URL.
            continue

        logger.info(
            "PRODUCING TO TOPIC=%s TITLE=%s",
            kafka_topic,
            (entry.get("title", "") or "")[:120],
        )
        producer.send(kafka_topic, unified)

    logger.info("Loaded sample messages into Kafka topic=%s", kafka_topic)


# =========================================================
# Main
# =========================================================

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--keyword", required=True, help="Keyword filter")

    parser.add_argument(
        "--mode",
        choices=["live", "sample"],
        default="live",
    )

    parser.add_argument("--kafka-topic", default=KAFKA_TOPIC_DEFAULT)

    args = parser.parse_args()

    logger.info("Kafka topic: %s", args.kafka_topic)

    producer = get_producer()

    if args.mode == "sample":
        logger.info("Running SAMPLE mode keyword=%s", args.keyword)
        run_sample(args.keyword, producer, args.kafka_topic)
        return

    logger.info("Starting LIVE RSS collector keyword=%s", args.keyword)

    # ON-DEMAND collection: run exactly once for the provided keyword.
    try:
        for url in RSS_FEEDS:
            try:
                process_feed(url, args.keyword, producer, args.kafka_topic)
            except Exception:
                logger.exception("Error processing feed: %s", url)
    except KeyboardInterrupt:
        logger.info("RSS collector interrupted")



if __name__ == "__main__":
    main()

