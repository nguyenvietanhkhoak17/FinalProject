"""YouTube collector (sample-mode supported)

This collector includes a `--mode sample` option to load messages from
`data/sample_messages.json` for development without API keys.
"""

import os
import json
import argparse
from time import sleep

from ..kafka.producer import get_producer


def normalize(msg, topic):
    # If message already matches unified schema, ensure required fields
    unified = {
        "source": msg.get("source", "youtube"),
        "author": msg.get("author") or msg.get("authorDisplayName") or "",
        "content": msg.get("content") or msg.get("textDisplay") or msg.get("body") or "",
        "timestamp": msg.get("timestamp") or msg.get("publishedAt") or msg.get("created_utc") or None,
        "topic": topic,
        "language": msg.get("language", "unknown"),
    }
    return unified


def run_sample(keyword, topic, producer, kafka_topic):
    base = os.path.join(os.path.dirname(__file__), "..", "..")
    sample_path = os.path.join(base, "data", "sample_messages.json")
    sample_path = os.path.normpath(sample_path)
    if not os.path.exists(sample_path):
        print("No sample data found at", sample_path)
        return

    with open(sample_path, encoding="utf-8") as f:
        arr = json.load(f)

    for msg in arr:
        unified = normalize(msg, topic)
        producer.send(kafka_topic, unified)
        sleep(0.1)


def run_live(keyword, topic, producer, kafka_topic):
    key = os.getenv("YOUTUBE_API_KEY")
    if not key:
        print("YOUTUBE_API_KEY not set — cannot run live mode")
        return

    try:
        from googleapiclient.discovery import build
    except Exception as e:
        print("googleapiclient not available:", e)
        return

    try:
        yt = build("youtube", "v3", developerKey=key)
        resp = yt.search().list(
            q=keyword,
            part="id",
            type="video",
            maxResults=5,
        ).execute()

        video_ids = [it["id"]["videoId"] for it in resp.get("items", [])]
        for vid in video_ids:
            try:
                ct = yt.commentThreads().list(
                    part="snippet",
                    videoId=vid,
                    maxResults=100,
                    textFormat="plainText",
                ).execute()

                for item in ct.get("items", []):
                    sn = item["snippet"]["topLevelComment"]["snippet"]
                    msg = {
                        "source": "youtube",
                        "author": sn.get("authorDisplayName"),
                        "content": sn.get("textDisplay"),
                        "timestamp": sn.get("publishedAt"),
                    }
                    unified = normalize(msg, topic)
                    producer.send(kafka_topic, unified)
                    sleep(0.05)
            except Exception as e:
                print(f"Error fetching comments for video {vid}:", e)
    except Exception as e:
        print("YouTube API error:", e)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keyword", required=True)
    parser.add_argument("--topic", default=None)
    parser.add_argument("--mode", choices=["live", "sample"], default="sample")
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "social_topic"))

    args = parser.parse_args()

    producer = get_producer()
    topic = args.topic or args.keyword

    if args.mode == "sample":
        print("Running YouTube collector in sample mode for keyword:", args.keyword)
        run_sample(args.keyword, topic, producer, args.kafka_topic)
    else:
        print("Running YouTube collector in production mode for keyword:", args.keyword)
        run_live(args.keyword, topic, producer, args.kafka_topic)


if __name__ == "__main__":
    main()

