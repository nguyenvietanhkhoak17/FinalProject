"""Create a small sample_messages.json for development/demo."""
import json
import os

SAMPLE = [
    {
        "source": "youtube",
        "author": "Alice",
        "content": "I love the new AI features — amazing work!",
        "timestamp": "2026-05-25T12:00:00",
        "topic": "AI",
        "language": "en"
    },
    {
        "source": "reddit",
        "author": "bob42",
        "content": "Battery life is terrible on the new phone, worst purchase.",
        "timestamp": "2026-05-24T09:30:00",
        "topic": "iPhone",
        "language": "en"
    }
]


def write(path=None):
    if path is None:
        base = os.path.dirname(os.path.dirname(__file__))
        path = os.path.join(base, "data", "sample_messages.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(SAMPLE, f, ensure_ascii=False, indent=2)
    print("Wrote sample data to", path)


if __name__ == "__main__":
    write()
