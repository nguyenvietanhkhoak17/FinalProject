"""Minimal Flask dashboard for SocialPulse"""

import os
import re
import subprocess
import threading
from typing import Optional

from flask import Flask, jsonify, render_template, request

from ..database.mongo import get_db



# Module-level process state (single live rss collector)
_current_collector_process: Optional[subprocess.Popen] = None
_current_keyword: Optional[str] = None
_process_lock = threading.Lock()


def _validate_keyword(keyword: str) -> str:
    kw = (keyword or "").strip()

    if not kw:
        raise ValueError("keyword is required")

    if len(kw) < 2:
        raise ValueError("keyword too short")

    if len(kw) > 64:
        raise ValueError("keyword too long")

    # Allow Vietnamese letters, digits, spaces, dash, underscore, and basic punctuation.
    if not re.match(r"^[\w\-\s\u00C0-\u024F\u1E00-\u1EFF]+$", kw, re.UNICODE):
        raise ValueError("keyword contains unsupported characters")

    return kw


def _terminate_collector(proc: Optional[subprocess.Popen]) -> None:
    if not proc:
        return

    try:
        proc.terminate()
    except Exception:
        pass

    try:
        proc.wait(timeout=10)
        return
    except Exception:
        pass

    # Force kill as fallback
    try:
        proc.kill()
    except Exception:
        pass


def _start_collector(keyword: str) -> subprocess.Popen:
    # Ensure we use the same Python env as Flask.
    python_exe = os.environ.get("PYTHON_EXECUTABLE") or __import__("sys").executable

    cmd = [
        python_exe,
        "-m",
        "socialpulse.collectors.rss_collector",
        "--mode",
        "live",
        "--keyword",
        keyword,
    ]

    env = os.environ.copy()

    # Make sure collector doesn't inherit a blocked stdin.
    return subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        env=env,
        text=True,
        bufsize=1,
    )


def _add_no_store_headers(resp):
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["Pragma"] = "no-cache"
    resp.headers["Expires"] = "0"
    return resp


def create_app():
    app = Flask(__name__, template_folder="templates", static_folder="static")

    @app.route("/api/stats")
    def stats():
        db = get_db()
        coll = db.get_collection(os.getenv("MONGO_COLLECTION", "articles"))

        with _process_lock:
            kw = _current_keyword

        if kw:
            total = coll.count_documents({"search_keyword": kw})
            pos = coll.count_documents({"search_keyword": kw, "sentiment": "positive"})
            neg = coll.count_documents({"search_keyword": kw, "sentiment": "negative"})
            neu = coll.count_documents({"search_keyword": kw, "sentiment": "neutral"})
        else:
            total = coll.count_documents({})
            pos = coll.count_documents({"sentiment": "positive"})
            neg = coll.count_documents({"sentiment": "negative"})
            neu = coll.count_documents({"sentiment": "neutral"})

        return _add_no_store_headers(jsonify({"total": total, "positive": pos, "negative": neg, "neutral": neu}))

    @app.route("/api/latest")
    def latest():
        db = get_db()
        coll_name = os.getenv("MONGO_COLLECTION", "articles")
        coll = db.get_collection(coll_name)

        with _process_lock:
            kw = _current_keyword

        # Required observability/logging for dashboard retrieval layer
        dashboard_mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
        dashboard_db_name = os.getenv("MONGO_DB_NAME", "socialpulse")
        dashboard_collection_name = coll_name

        try:
            dashboard_count = coll.count_documents({})
        except Exception:
            dashboard_count = None

        # Query by current keyword (do not wipe DB)
        query: dict = {}
        if kw:
            query = {"search_keyword": kw}

        # Required observability logging for dashboard retrieval layer
        app.logger.info("LATEST QUERY keyword=%s query=%s", kw, query)


        # Robust sort: by created_at desc; fallback to timestamp
        sort_candidates = ["created_at", "timestamp"]
        docs = []
        last_err = None
        for sort_field in sort_candidates:
            try:
                docs = list(coll.find(query).sort(sort_field, -1).limit(20))
                last_err = None
                break
            except Exception as e:
                last_err = e
                docs = []

        if last_err is not None and not docs:
            docs = list(coll.find(query).limit(20))

        # Ensure JSON serializable
        out = []
        for d in docs:
            _id = d.pop("_id", None)
            if _id is not None:
                d["id"] = str(_id)

            for k, v in list(d.items()):
                try:
                    if hasattr(v, "isoformat"):
                        d[k] = v.isoformat()
                except Exception:
                    pass

            out.append(d)

        returning = len(out)
        first3_titles = [x.get("title", "") for x in out[:3]]

        app.logger.info("DASHBOARD MONGO URI=%s", dashboard_mongo_uri)
        app.logger.info("DASHBOARD DB=%s", dashboard_db_name)
        app.logger.info("DASHBOARD COLLECTION=%s", dashboard_collection_name)
        app.logger.info("DASHBOARD COUNT=%s", dashboard_count)
        app.logger.info("DASHBOARD RETURNING DOCS=%s", returning)
        app.logger.info("DASHBOARD FIRST 3 TITLES=%s", first3_titles)

        return _add_no_store_headers(jsonify(out))

    @app.route("/api/status")
    def status():
        with _process_lock:
            running = _current_collector_process is not None and _current_collector_process.poll() is None
            return jsonify({"current_keyword": _current_keyword, "collector_running": running})

    @app.route("/api/debug_count")
    def debug_count():
        db = get_db()
        coll = db.get_collection(os.getenv("MONGO_COLLECTION", "articles"))
        count = coll.count_documents({})
        return _add_no_store_headers(jsonify({"count": count}))

    @app.route("/api/debug/mongo")
    def debug_mongo():
        mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
        db_name = os.getenv("MONGO_DB_NAME", "socialpulse")
        coll_name = os.getenv("MONGO_COLLECTION", "articles")

        db = get_db()
        coll = db.get_collection(coll_name)
        count = coll.count_documents({})
        docs = list(coll.find({}).limit(5))

        sample_titles = [d.get("title", "") for d in docs]

        return _add_no_store_headers(
            jsonify(
                {
                    "mongo_uri": mongo_uri,
                    "db": db_name,
                    "collection": coll_name,
                    "count": count,
                    "sample_titles": sample_titles,
                }
            )
        )

    @app.route("/api/search", methods=["POST"])
    def search_keyword():
        payload = request.get_json(silent=True) or {}
        keyword = payload.get("keyword")

        try:
            keyword = _validate_keyword(str(keyword) if keyword is not None else "")
        except Exception as e:
            return jsonify({"error": str(e)}), 400

        with _process_lock:
            global _current_collector_process
            global _current_keyword

            # Stop previous collector
            _terminate_collector(_current_collector_process)
            _current_collector_process = None

            # IMPORTANT: do NOT clear MongoDB on new keyword.
            # Keep all articles; /api/latest filters by search_keyword.

            # Start new collector
            proc = _start_collector(keyword)
            _current_collector_process = proc
            _current_keyword = keyword

        return jsonify({"ok": True, "current_keyword": keyword})

    @app.route("/")
    def index():
        return render_template("index.html")

    return app


if __name__ == "__main__":
    app = create_app()
    port = int(os.getenv("DASHBOARD_PORT", 5000))
    # Disable reloader to avoid duplicated state/polling.
    app.run(host="0.0.0.0", port=port, debug=True, use_reloader=False)

