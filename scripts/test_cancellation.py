"""Quick local test to simulate session cancellation inside the stream processor.

Generates a sequence of synthetic Kafka messages with `session_id` A,
processes a couple, then switches the active session to B. Remaining
messages belonging to A should be detected as stale and aborted by
`stream_processor._abort_if_stale` before expensive steps.

Run: python scripts/test_cancellation.py
"""
import time
import uuid
import logging
import os
import sys

# Ensure project root is on sys.path
ROOT = os.path.dirname(os.path.dirname(__file__))
sys.path.insert(0, ROOT)

from socialpulse.processing import stream_processor as sp

logging.basicConfig(level=logging.INFO)


def make_msg(i, session_id, started_at_iso):
    return {
        "session_id": session_id,
        "session_started_at": started_at_iso,
        "url": f"synthetic://test/{i}",
        "title": f"Test article {i}",
        "content": "This is a synthetic article content " * 50,
        "topic": "test",
        "search_keyword": "test-keyword",
    }


def main():
    # Small stub for AI enrichment to avoid calling external Ollama in tests
    def fake_enrich(text, session_id=None):
        time.sleep(0.5)
        return {"summary": "ok", "sentiment": "neutral", "topic": "test", "entities": [], "keywords": [], "risk_level": "low"}

    sp.enrich_article = fake_enrich

    sid_a = str(uuid.uuid4())
    sid_b = str(uuid.uuid4())
    started_a = time.strftime("%Y-%m-%dT%H:%M:%S")
    started_b = time.strftime("%Y-%m-%dT%H:%M:%S")

    msgs = [make_msg(i, sid_a, started_a) for i in range(6)]

    # Announce active session A to the processor
    sp._update_active_session_from_message({"session_id": sid_a, "session_started_at": started_a})
    print(f"Active session set to A: {sid_a}")

    for i, m in enumerate(msgs):
        print(f"Processing message {i} session={m['session_id']}")
        sp.process_message(m)

        # After second message, switch active session to B
        if i == 1:
            time.sleep(0.2)
            sp._update_active_session_from_message({"session_id": sid_b, "session_started_at": started_b})
            print(f"Switched active session to B: {sid_b}")

        time.sleep(0.1)


if __name__ == "__main__":
    main()
