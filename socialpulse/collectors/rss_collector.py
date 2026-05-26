"""RSS collector for Vietnamese news sources.

Usage:
  python rss_collector.py --keyword "VinFast" --mode sample

Modes:
  sample - read data/sample_messages.json for development
  live   - poll configured RSS feeds and push matching items to Kafka

The collector normalizes items to the unified schema and uses the project's
`get_producer()` Kafka wrapper so it works in dry-run if Kafka is not configured.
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

logging.basicConfig(level=logging.DEBUG, format="%(asctime)s %(levelname)s %(message)s")

# Default Vietnamese RSS feeds (XML endpoints; HTML endpoints return non-XML pages)
FEEDS = [
    # VnExpress
    "https://vnexpress.net/rss/tin-moi-nhat.rss",
    "https://vnexpress.net/rss/kinh-doanh.rss",

    # Tuoi Tre
    "https://tuoitre.vn/rss/tin-moi-nhat.rss",

    # Vietnam News
    "https://vietnamnews.vn/rss/economy.rss",
    "https://vietnamnews.vn/rss/society.rss",
]


# Ensure network calls have a timeout (feedparser itself has limited control).
FEED_REQUEST_TIMEOUT_SECS = int(os.getenv("RSS_FEED_TIMEOUT_SECS", "15"))


POLL_INTERVAL = int(os.getenv("RSS_POLL_INTERVAL", "60"))
KAFKA_TOPIC_DEFAULT = os.getenv("KAFKA_TOPIC", "social_topic")

logger = logging.getLogger("rss_collector")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

_SEEN = set()


def normalize(entry, feed_title, matched_keyword):
    title = entry.get("title", "") or ""
    summary = entry.get("summary", "") or entry.get("description", "") or ""
    content = (title + "\n" + summary).strip()
    published_parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if published_parsed:
        try:
            import time as _time
            timestamp = datetime.utcfromtimestamp(_time.mktime(published_parsed)).isoformat()
        except Exception:
            timestamp = datetime.utcnow().isoformat()
    else:
        timestamp = datetime.utcnow().isoformat()

    unified = {
        "source": "rss",
        "author": feed_title or entry.get("author", "") or "rss",
        "content": content,
        "timestamp": timestamp,
        "topic": matched_keyword,
        "language": "vi",
        "origin_link": entry.get("link")
    }
    return unified


def match_keyword(text, keyword):
    # If keyword is empty or only whitespace, match all
    if not keyword or not keyword.strip():
        return True
    if not text:
        return False
    return keyword.lower().strip() in text.lower()


def process_feed(url, keyword, producer, kafka_topic):
    logger.info("Fetching RSS feed url=%s", url)


    t0 = time.time()
    resp = None
    raw_text = None
    try:
        resp = requests.get(
            url,
            timeout=FEED_REQUEST_TIMEOUT_SECS,
            headers={"User-Agent": "Mozilla/5.0 (compatible; SocialPulse/1.0)"},
        )
        raw_text = resp.text
        content_type = resp.headers.get("Content-Type", "")
        logger.info(f"Status: {resp.status_code}")
        logger.info(f"Content-Type: {content_type}")
        logger.info(f"Preview: {(raw_text or '')[:200]}")
        if "xml" not in content_type.lower():
            logger.warning(f"Skipping invalid RSS feed: {url}")
            return
    except Exception as e:
        logger.exception("Failed to fetch RSS feed %s: %s", url, e)
        return

    t_fetch = time.time() - t0

    # Now parse the fetched text. Using bytes/text avoids feedparser doing its own fetch.
    try:
        feed = feedparser.parse(raw_text or "")
    except Exception as e:
        logger.exception("Failed to parse fetched RSS feed %s: %s", url, e)
        return

    try:
        bozo = getattr(feed, "bozo", None)
        bozo_exc = getattr(feed, "bozo_exception", None)
    except Exception:
        bozo = None
        bozo_exc = None

    feed_entries = getattr(feed, "entries", [])
    logger.info(
        "Parsed RSS url=%s in %.2fs (fetch_time=%.2fs) | entries=%d | bozo=%s%s",
        url,
        time.time() - t0,
        t_fetch,
        len(feed_entries),
        bozo,
        (f" | bozo_exception={bozo_exc!r}" if bozo_exc else ""),
    )


    feed_title = ""
    if hasattr(feed, "feed"):
        feed_title = feed.feed.get("title", "")

    for entry in feed_entries:
        entry_id = entry.get("id") or entry.get("link") or (entry.get("title", "") + entry.get("published", ""))
        if not entry_id or entry_id in _SEEN:
            continue
        text = " ".join([entry.get("title", ""), entry.get("summary", ""), entry.get("description", "")])
        if match_keyword(text, keyword):
            unified = normalize(entry, feed_title, keyword)
            try:
                producer.send(kafka_topic, unified)
                logger.info("Sent RSS item to Kafka: %s | topic=%s | title=%s", unified.get("origin_link"), keyword, (entry.get("title", "")[:60]))
            except Exception:
                logger.exception("Failed to send RSS item to Kafka")
        else:
            logger.debug("Skipped article (no keyword match): %s", (entry.get("title", "")[:60]))
        _SEEN.add(entry_id)



def run_sample(keyword, producer, kafka_topic):
    base = os.path.join(os.path.dirname(__file__), "..", "..")
    sample_path = os.path.normpath(os.path.join(base, "data", "sample_messages.json"))
    if not os.path.exists(sample_path):
        logger.warning("Sample data not found at %s", sample_path)
        return
    with open(sample_path, encoding="utf-8") as f:
        arr = json.load(f)
    for msg in arr:
        entry = {"title": msg.get("content", ""), "summary": ""}
        unified = normalize(entry, msg.get("source", "rss"), keyword)
        producer.send(kafka_topic, unified)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keyword", required=True, help="Keyword to filter RSS items")
    parser.add_argument("--mode", choices=["live", "sample"], default="live")
    parser.add_argument("--kafka-topic", default=KAFKA_TOPIC_DEFAULT)
    args = parser.parse_args()

    producer = get_producer()
    kafka_topic = args.kafka_topic

    if args.mode == "sample":
        logger.info("Running RSS collector in sample mode for keyword=%s", args.keyword)
        run_sample(args.keyword, producer, kafka_topic)
        return

    logger.info("Starting RSS collector (live) keyword=%s", args.keyword)
    try:
        while True:
            for url in FEEDS:
                try:
                    process_feed(url, args.keyword, producer, kafka_topic)
                except Exception:
                    logger.exception("Error processing feed %s", url)
            time.sleep(POLL_INTERVAL)
    except KeyboardInterrupt:
        logger.info("RSS collector stopped by user")


if __name__ == "__main__":
    main()
