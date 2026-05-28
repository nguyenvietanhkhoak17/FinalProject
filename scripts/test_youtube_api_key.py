import argparse
import json
import os
import sys
import urllib.parse
import urllib.request

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def load_dotenv(path: str) -> None:
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value


def test_youtube_key(api_key: str, query: str, max_results: int) -> int:
    params = {
        "part": "snippet",
        "type": "video",
        "q": query,
        "maxResults": str(max_results),
        "key": api_key,
    }
    url = "https://www.googleapis.com/youtube/v3/search?" + urllib.parse.urlencode(params)

    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "SocialPulse-KeyTester/1.0"},
        method="GET",
    )

    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            data = json.loads(body)
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        print("YOUTUBE_API_KEY test FAILED")
        print(f"HTTP {e.code}")
        if body:
            print(body[:2000])
        return 1
    except Exception as e:
        print("YOUTUBE_API_KEY test FAILED")
        print(f"Request error: {type(e).__name__}: {e}")
        return 1

    if "error" in data:
        print("YOUTUBE_API_KEY test FAILED")
        print(json.dumps(data["error"], ensure_ascii=False, indent=2))
        return 1

    items = data.get("items", []) or []
    print("YOUTUBE_API_KEY test PASSED")
    print(f"Query: {query}")
    print(f"Results returned: {len(items)}")
    for i, item in enumerate(items[:5], start=1):
        vid = (item.get("id") or {}).get("videoId", "")
        title = ((item.get("snippet") or {}).get("title") or "").strip()
        print(f"{i}. {title}")
        if vid:
            print(f"   https://www.youtube.com/watch?v={vid}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Test if YOUTUBE_API_KEY works.")
    parser.add_argument("--query", default="xăng E10", help="YouTube search query for validation")
    parser.add_argument("--max-results", type=int, default=3, help="Max results for the test request")
    parser.add_argument("--dotenv", default=".env", help="Path to .env file")
    args = parser.parse_args()

    load_dotenv(args.dotenv)
    api_key = os.getenv("YOUTUBE_API_KEY", "").strip()
    if not api_key:
        print("YOUTUBE_API_KEY test FAILED")
        print("Missing YOUTUBE_API_KEY in environment/.env")
        return 1

    return test_youtube_key(api_key, args.query, args.max_results)


if __name__ == "__main__":
    sys.exit(main())
