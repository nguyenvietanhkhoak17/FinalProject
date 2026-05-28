"""Flask dashboard for SocialPulse."""

import os
import re
import subprocess
import threading
from datetime import datetime
from typing import Optional

from flask import Flask, jsonify, render_template, request

from ..database.mongo import get_db
from ..realtime.session import (
    cancel_current_session,
    get_active_session_id,
    get_active_session_status,
    get_current_keyword,
    get_search_expansions,
    new_search_session,
    normalize_keyword,
)

_collector_procs: list[subprocess.Popen] = []
_current_keyword: Optional[str] = None
_lock = threading.Lock()

LATEST_DOC_LIMIT = int(os.getenv("DASHBOARD_LATEST_LIMIT", "50"))
NO_RESULTS_GRACE_SECS = int(os.getenv("SEARCH_NO_RESULTS_GRACE_SECS", "45"))


def _parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    s = str(ts).strip().rstrip("Z")
    try:
        return datetime.fromisoformat(s)
    except Exception:
        return None


def _validate_keyword(keyword: str) -> str:
    kw = (keyword or "").strip()
    if not kw:
        raise ValueError("keyword is required")
    if len(kw) < 2:
        raise ValueError("keyword too short")
    if len(kw) > 64:
        raise ValueError("keyword too long")
    if not re.match(r"^[\w\-\s\u00C0-\u024F\u1E00-\u1EFF]+$", kw, re.UNICODE):
        raise ValueError("keyword contains unsupported characters")
    return kw


def _terminate(proc: Optional[subprocess.Popen]) -> None:
    if not proc:
        return
    try:
        proc.terminate()
        proc.wait(timeout=10)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def _spawn(cmd: list[str]) -> subprocess.Popen:
    return subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        env=os.environ.copy(),
    )


def _start_rss_collector(keyword: str, session_id: str, started_at: str) -> subprocess.Popen:
    python = os.environ.get("PYTHON_EXECUTABLE") or __import__("sys").executable
    return _spawn([python, "-m", "socialpulse.collectors.rss_collector",
                   "--mode", "live", "--keyword", keyword,
                   "--session-id", session_id, "--session-started-at", started_at])


def _start_youtube_collector(keyword: str, session_id: str, started_at: str) -> Optional[subprocess.Popen]:
    if not os.environ.get("YOUTUBE_API_KEY"):
        return None
    python = os.environ.get("PYTHON_EXECUTABLE") or __import__("sys").executable
    return _spawn([python, "-m", "socialpulse.collectors.youtube_collector",
                   "--mode", "live", "--keyword", keyword, "--topic", keyword,
                   "--session-id", session_id, "--session-started-at", started_at])


def _no_cache(resp):
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["Pragma"] = "no-cache"
    resp.headers["Expires"] = "0"
    return resp


def create_app():
    app = Flask(__name__, template_folder="templates", static_folder="static")

    @app.route("/")
    def index():
        return render_template("index.html")

    @app.route("/api/stats")
    def stats():
        coll = get_db().get_collection(os.getenv("MONGO_COLLECTION", "articles"))
        with _lock:
            kw = _current_keyword
        q = {"search_keyword": kw} if kw else {}
        total = coll.count_documents(q)
        pos = coll.count_documents({**q, "sentiment": "positive"})
        neg = coll.count_documents({**q, "sentiment": "negative"})
        neu = coll.count_documents({**q, "sentiment": "neutral"})
        return _no_cache(jsonify({"total": total, "positive": pos, "negative": neg, "neutral": neu}))

    @app.route("/api/latest")
    def latest():
        coll = get_db().get_collection(os.getenv("MONGO_COLLECTION", "articles"))
        with _lock:
            kw = _current_keyword

        docs = []
        if kw:
            normalized = normalize_keyword(kw)
            expansions = get_search_expansions(normalized)

            # 1) Exact normalized match
            try:
                docs = list(coll.find({"search_keyword_normalized": normalized})
                            .sort("created_at", -1).limit(LATEST_DOC_LIMIT))
            except Exception:
                docs = list(coll.find({"search_keyword_normalized": normalized})
                            .sort("timestamp", -1).limit(LATEST_DOC_LIMIT))

            # 2) Expansion match
            if not docs and expansions:
                try:
                    docs = list(coll.find({"search_keyword_normalized": {"$in": expansions}})
                                .sort("created_at", -1).limit(LATEST_DOC_LIMIT))
                except Exception:
                    docs = list(coll.find({"search_keyword_normalized": {"$in": expansions}})
                                .sort("timestamp", -1).limit(LATEST_DOC_LIMIT))

            # 3) Regex fallback
            if not docs:
                q = {"$or": [
                    {"search_keyword": {"$regex": re.escape(kw.strip()), "$options": "i"}},
                    {"search_keyword_normalized": {"$regex": re.escape(normalized), "$options": "i"}},
                ]}
                try:
                    docs = list(coll.find(q).sort("created_at", -1).limit(LATEST_DOC_LIMIT))
                except Exception:
                    docs = list(coll.find(q).sort("timestamp", -1).limit(LATEST_DOC_LIMIT))
        else:
            docs = list(coll.find({}).sort("created_at", -1).limit(LATEST_DOC_LIMIT))

        out = []
        for d in docs:
            _id = d.pop("_id", None)
            if _id is not None:
                d["id"] = str(_id)
            for k, v in list(d.items()):
                if hasattr(v, "isoformat"):
                    d[k] = v.isoformat()
            out.append(d)

        return _no_cache(jsonify(out))

    @app.route("/api/search_status")
    def search_status():
        try:
            st = get_active_session_status()
            with _lock:
                collector_running = any(p.poll() is None for p in _collector_procs)
                kw = _current_keyword

            if st is None:
                return _no_cache(jsonify({
                    "status": "IDLE", "session_id": None, "keyword": None,
                    "articles_found": 0, "messages_processed": 0, "mongo_count": 0,
                    "collector_running": False, "started_at": None,
                    "updated_at": datetime.utcnow().isoformat(),
                }))

            coll = get_db().get_collection(os.getenv("MONGO_COLLECTION", "articles"))
            mongo_count = coll.count_documents({"search_keyword": kw}) if kw else 0

            current_status = (st.get("status") or "IDLE").upper()
            terminal = {"COMPLETED", "NO_RESULTS", "ERROR", "CANCELLED"}

            started_at_dt = _parse_iso(st.get("started_at"))
            age_secs = 0
            if started_at_dt:
                try:
                    age_secs = max(0, int((datetime.utcnow() - started_at_dt.replace(tzinfo=None)).total_seconds()))
                except Exception:
                    pass
            within_grace = age_secs < NO_RESULTS_GRACE_SECS

            if current_status == "NO_RESULTS" and mongo_count == 0 and (collector_running or within_grace):
                current_status = "PROCESSING"

            if current_status not in terminal:
                if collector_running:
                    if mongo_count > 0 and current_status == "SEARCHING":
                        current_status = "PROCESSING"
                else:
                    current_status = "COMPLETED" if mongo_count > 0 else ("PROCESSING" if within_grace else "NO_RESULTS")

            return _no_cache(jsonify({
                "status": current_status,
                "session_id": st.get("session_id"),
                "keyword": st.get("keyword"),
                "articles_found": max(int(st.get("articles_found") or 0), mongo_count),
                "messages_processed": max(int(st.get("messages_processed") or 0), mongo_count),
                "mongo_count": mongo_count,
                "collector_running": collector_running,
                "within_no_results_grace": within_grace,
                "started_at": st.get("started_at"),
                "updated_at": st.get("updated_at") or datetime.utcnow().isoformat(),
            }))

        except Exception:
            return _no_cache(jsonify({
                "status": "ERROR", "session_id": None, "keyword": None,
                "articles_found": 0, "messages_processed": 0, "mongo_count": 0,
                "collector_running": False, "started_at": None,
                "updated_at": datetime.utcnow().isoformat(),
            }))

    @app.route("/api/active_session")
    def active_session():
        with _lock:
            running = any(p.poll() is None for p in _collector_procs)
        return _no_cache(jsonify({
            "session_id": get_active_session_id(),
            "keyword": get_current_keyword(),
            "collector_running": running,
        }))

    @app.route("/api/debug/mongo")
    def debug_mongo():
        coll_name = os.getenv("MONGO_COLLECTION", "articles")
        coll = get_db().get_collection(coll_name)
        docs = list(coll.find({}).limit(5))
        return _no_cache(jsonify({
            "mongo_uri": os.getenv("MONGO_URI", "mongodb://localhost:27017"),
            "db": os.getenv("MONGO_DB_NAME", "socialpulse"),
            "collection": coll_name,
            "count": coll.count_documents({}),
            "sample_titles": [d.get("title", "") for d in docs],
        }))

    @app.route("/api/search", methods=["POST"])
    def search_keyword():
        global _collector_procs, _current_keyword

        payload = request.get_json(silent=True) or {}
        try:
            keyword = _validate_keyword(str(payload.get("keyword") or ""))
        except ValueError as e:
            return jsonify({"error": str(e)}), 400

        with _lock:
            cancel_current_session()
            for proc in _collector_procs:
                _terminate(proc)
            _collector_procs = []

            session_id = new_search_session(keyword=keyword)
            started_at = datetime.utcnow().isoformat()

            _collector_procs.append(_start_rss_collector(keyword, session_id, started_at))
            yt = _start_youtube_collector(keyword, session_id, started_at)
            if yt:
                _collector_procs.append(yt)
            _current_keyword = keyword

        return jsonify({"ok": True, "current_keyword": keyword})

    return app


if __name__ == "__main__":
    app = create_app()
    port = int(os.getenv("DASHBOARD_PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=True, use_reloader=False)
