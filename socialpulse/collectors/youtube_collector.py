"""YouTube collector (sample-mode supported)

This collector includes a `--mode sample` option to load messages from
`data/sample_messages.json` for development without API keys.
"""

import os
import json
import argparse
from time import sleep
from datetime import datetime

from ..kafka.producer import get_producer


def publish_session_complete(producer, kafka_topic, session_id, keyword, produced_count):
    payload = {
        "type": "SESSION_COMPLETE",
        "session_id": session_id,
        "search_keyword": keyword,
        "messages_produced": int(produced_count or 0),
        "timestamp": datetime.utcnow().isoformat(),
    }
    producer.send(kafka_topic, payload)
    producer.flush()


def normalize(msg, topic, *, session_id=None, session_started_at=None, keyword=None):
    # If message already matches unified schema, ensure required fields
    unified = {
        "source": msg.get("source", "youtube"),
        "source_name": msg.get("source", "youtube"),
        "author": msg.get("author") or msg.get("authorDisplayName") or "",
        "title": msg.get("title") or msg.get("video_title") or "",
        "url": msg.get("url") or msg.get("video_url") or "",
        "origin_link": msg.get("url") or msg.get("video_url") or "",
        "content": msg.get("content") or msg.get("textDisplay") or msg.get("body") or "",
        "description": msg.get("description") or msg.get("video_description") or "",
        "timestamp": msg.get("timestamp") or msg.get("publishedAt") or msg.get("created_utc") or datetime.utcnow().isoformat(),
        "topic": topic,
        "search_keyword": keyword or topic,
        "language": msg.get("language", "unknown"),
        "session_id": session_id,
        "session_started_at": session_started_at,
    }
    return unified


def run_sample(keyword, topic, producer, kafka_topic, *, session_id=None, session_started_at=None):
    base = os.path.join(os.path.dirname(__file__), "..", "..")
    sample_path = os.path.join(base, "data", "sample_messages.json")
    sample_path = os.path.normpath(sample_path)
    if not os.path.exists(sample_path):
        print("No sample data found at", sample_path)
        return

    with open(sample_path, encoding="utf-8") as f:
        arr = json.load(f)

    produced_count = 0
    for msg in arr:
        unified = normalize(
            msg,
            topic,
            session_id=session_id,
            session_started_at=session_started_at,
            keyword=keyword,
        )
        producer.send(kafka_topic, unified)
        produced_count += 1
        sleep(0.1)
    publish_session_complete(producer, kafka_topic, session_id, keyword, produced_count)


def run_live(keyword, topic, producer, kafka_topic, *, session_id=None, session_started_at=None):
    key = os.getenv("YOUTUBE_API_KEY")
    if not key:
        print("YOUTUBE_API_KEY not set — cannot run live mode")
        return

    try:
        from googleapiclient.discovery import build
    except Exception as e:
        print("googleapiclient not available:", e)
        return

    produced_count = 0
    try:
        yt = build("youtube", "v3", developerKey=key)
        resp = yt.search().list(
            q=keyword,
            part="id,snippet",
            type="video",
            relevanceLanguage="vi",
            maxResults=15,
        ).execute()

        video_items = resp.get("items", [])
        for item in video_items:
            vid = item.get("id", {}).get("videoId")
            if not vid:
                continue
            video_title = item.get("snippet", {}).get("title") or ""
            video_description = item.get("snippet", {}).get("description") or ""
            channel_title = item.get("snippet", {}).get("channelTitle") or ""
            video_published = item.get("snippet", {}).get("publishedAt") or datetime.utcnow().isoformat()
            video_url = f"https://www.youtube.com/watch?v={vid}"
            # Always emit one video-level discovery payload using description.
            video_msg = {
                "source": "youtube",
                "author": channel_title,
                "title": video_title,
                "description": video_description,
                "video_description": video_description,
                "url": f"{video_url}#description",
                "video_url": video_url,
                "content": video_description or video_title,
                "timestamp": video_published,
            }
            unified_video = normalize(
                video_msg,
                topic,
                session_id=session_id,
                session_started_at=session_started_at,
                keyword=keyword,
            )
            producer.send(kafka_topic, unified_video)
            produced_count += 1
            sleep(0.02)
            try:
                ct = yt.commentThreads().list(
                    part="snippet",
                    videoId=vid,
                    maxResults=50,
                    textFormat="plainText",
                ).execute()

                for item in ct.get("items", []):
                    sn = item["snippet"]["topLevelComment"]["snippet"]
                    cmt_id = (item.get("snippet", {}).get("topLevelComment", {}).get("id") or "")
                    cmt_url = f"{video_url}#comment-{cmt_id}" if cmt_id else f"{video_url}#comment-{abs(hash(sn.get('textDisplay') or ''))}"
                    msg = {
                        "source": "youtube",
                        "author": sn.get("authorDisplayName"),
                        "title": video_title,
                        "description": video_description,
                        "video_description": video_description,
                        "url": cmt_url,
                        "video_url": video_url,
                        "content": sn.get("textDisplay"),
                        "timestamp": sn.get("publishedAt"),
                    }
                    unified = normalize(
                        msg,
                        topic,
                        session_id=session_id,
                        session_started_at=session_started_at,
                        keyword=keyword,
                    )
                    producer.send(kafka_topic, unified)
                    produced_count += 1
                    sleep(0.05)
            except Exception as e:
                print(f"Error fetching comments for video {vid}:", e)
    except Exception as e:
        print("YouTube API error:", e)
    finally:
        publish_session_complete(producer, kafka_topic, session_id, keyword, produced_count)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keyword", required=True)
    parser.add_argument("--topic", default=None)
    parser.add_argument("--mode", choices=["live", "sample"], default="sample")
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "social_topic"))
    parser.add_argument("--session-id", required=False, default=None)
    parser.add_argument("--session-started-at", required=False, default=None)

    args = parser.parse_args()

    producer = get_producer()
    topic = args.topic or args.keyword

    if args.mode == "sample":
        print("Running YouTube collector in sample mode for keyword:", args.keyword)
        run_sample(
            args.keyword,
            topic,
            producer,
            args.kafka_topic,
            session_id=args.session_id,
            session_started_at=args.session_started_at,
        )
    else:
        print("Running YouTube collector in production mode for keyword:", args.keyword)
        run_live(
            args.keyword,
            topic,
            producer,
            args.kafka_topic,
            session_id=args.session_id,
            session_started_at=args.session_started_at,
        )


if __name__ == "__main__":
    main()

