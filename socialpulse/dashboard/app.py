"""Minimal Flask dashboard for SocialPulse"""

import os
import re
import subprocess
import threading
from datetime import datetime
from typing import Optional

from flask import Flask, jsonify, render_template, request

from ..database.mongo import get_db
from ..realtime.session import (
    new_search_session,
    get_active_session_id,
    get_current_keyword,
    get_active_session_status,
    cancel_current_session,
    normalize_keyword,
    get_search_expansions,
)





# Module-level process state (rss + optional youtube collectors)
_current_collector_processes: list[subprocess.Popen] = []
_current_keyword: Optional[str] = None
_process_lock = threading.Lock()
LATEST_DOC_LIMIT = int(os.getenv("DASHBOARD_LATEST_LIMIT", "50"))
NO_RESULTS_GRACE_SECS = int(os.getenv("SEARCH_NO_RESULTS_GRACE_SECS", "45"))


def _parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    s = str(ts).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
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


def _start_collector(keyword: str, session_id: str, session_started_at: str) -> subprocess.Popen:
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
        "--session-id",
        session_id,
        "--session-started-at",
        session_started_at,
    ]

    env = os.environ.copy()

    # Discard collector output to prevent pipe buffer from filling and blocking the process.
    return subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        env=env,
    )

def _start_youtube_collector(keyword: str, session_id: str, session_started_at: str) -> Optional[subprocess.Popen]:
    # Skip if YouTube API key not configured.
    if not os.environ.get("YOUTUBE_API_KEY"):
        return None

    python_exe = os.environ.get("PYTHON_EXECUTABLE") or __import__("sys").executable
    cmd = [
        python_exe,
        "-m",
        "socialpulse.collectors.youtube_collector",
        "--mode",
        "live",
        "--keyword",
        keyword,
        "--topic",
        keyword,
        "--session-id",
        session_id,
        "--session-started-at",
        session_started_at,
    ]

    env = os.environ.copy()
    return subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        env=env,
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

        dashboard_mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
        dashboard_db_name = os.getenv("MONGO_DB_NAME", "socialpulse")
        dashboard_collection_name = coll_name

        try:
            dashboard_count = coll.count_documents({})
        except Exception:
            dashboard_count = None

        fallback_regex_enabled = False

        matched_doc_count = 0

        docs = []
        query_used: dict = {}

        if kw:
            normalized = normalize_keyword(kw)
            expansions = get_search_expansions(normalized)

            app.logger.info("NORMALIZED SEARCH KEYWORD=%s", normalized)
            app.logger.info("SEARCH EXPANSION TERMS=%s", expansions)

            # 1) Exact match on normalized keyword
            query_used = {"search_keyword_normalized": normalized}
            app.logger.info("MONGO FILTER QUERY=%s", query_used)
            try:
                docs = list(coll.find(query_used).sort("created_at", -1).limit(LATEST_DOC_LIMIT))
            except Exception:
                docs = list(coll.find(query_used).sort("timestamp", -1).limit(LATEST_DOC_LIMIT))

            matched_doc_count = len(docs)

            # 2) Expansion exact matches (normalized IN expansions)
            if matched_doc_count == 0 and expansions:
                query_used = {"search_keyword_normalized": {"$in": expansions}}
                app.logger.info("MONGO FILTER QUERY=%s", query_used)
                try:
                    docs = list(coll.find(query_used).sort("created_at", -1).limit(LATEST_DOC_LIMIT))
                except Exception:
                    docs = list(coll.find(query_used).sort("timestamp", -1).limit(LATEST_DOC_LIMIT))
                matched_doc_count = len(docs)

            # 3) Fallback regex fuzzy match if still empty
            if matched_doc_count == 0:
                fallback_regex_enabled = True
                pattern_raw = re.escape(kw.strip())
                pattern_norm = re.escape(normalized)

                query_used = {
                    "$or": [
                        {"search_keyword": {"$regex": pattern_raw, "$options": "i"}},
                        {"search_keyword_normalized": {"$regex": pattern_norm, "$options": "i"}},
                    ]
                }
                app.logger.info("MONGO FILTER QUERY=%s", query_used)
                app.logger.info("FALLBACK REGEX ENABLED=1")

                try:
                    docs = list(coll.find(query_used).sort("created_at", -1).limit(LATEST_DOC_LIMIT))
                except Exception:
                    docs = list(coll.find(query_used).sort("timestamp", -1).limit(LATEST_DOC_LIMIT))
                matched_doc_count = len(docs)
        else:
            query_used = {}
            docs = list(coll.find(query_used).sort("created_at", -1).limit(LATEST_DOC_LIMIT))
            matched_doc_count = len(docs)

        app.logger.info("MATCHED DOCUMENT COUNT=%s", matched_doc_count)
        app.logger.info("FALLBACK REGEX ENABLED=%s", 1 if fallback_regex_enabled else 0)

        app.logger.info("DASHBOARD MONGO URI=%s", dashboard_mongo_uri)
        app.logger.info("DASHBOARD DB=%s", dashboard_db_name)
        app.logger.info("DASHBOARD COLLECTION=%s", dashboard_collection_name)
        app.logger.info("DASHBOARD COUNT=%s", dashboard_count)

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

        app.logger.info("DASHBOARD RETURNING DOCS=%s", len(out))
        app.logger.info("DASHBOARD FIRST 3 TITLES=%s", [x.get("title", "") for x in out[:3]])

        return _add_no_store_headers(jsonify(out))


    @app.route("/api/status")
    def status():
        with _process_lock:
            running = any(p.poll() is None for p in _current_collector_processes)
            return jsonify({"current_keyword": _current_keyword, "collector_running": running})

    @app.route("/api/active_session")
    def active_session():
        with _process_lock:
            running = any(p.poll() is None for p in _current_collector_processes)
        sid = get_active_session_id()
        kw = get_current_keyword()
        return _add_no_store_headers(jsonify({"session_id": sid, "keyword": kw, "collector_running": running}))

    @app.route("/api/search_status")
    def search_status():
        """Realtime polling endpoint for lifecycle UI.

        Must never return 404.
        Must always provide required schema fields.
        """
        try:
            st = get_active_session_status()
            with _process_lock:
                collector_running = any(p.poll() is None for p in _current_collector_processes)
                kw = _current_keyword

            if st is None:
                return _add_no_store_headers(
                    jsonify(
                        {
                            "status": "IDLE",
                            "session_id": None,
                            "keyword": None,
                            "articles_found": 0,
                            "messages_processed": 0,
                            "collector_running": False,
                            "started_at": None,
                            "updated_at": datetime.utcnow().isoformat(),
                        }
                    )
                )

            db = get_db()
            coll = db.get_collection(os.getenv("MONGO_COLLECTION", "articles"))
            mongo_count = 0
            if kw:
                try:
                    mongo_count = coll.count_documents({"search_keyword": kw})
                except Exception:
                    mongo_count = 0

            current_status = (st.get("status") or "IDLE").upper()
            terminal = {"COMPLETED", "NO_RESULTS", "ERROR", "CANCELLED"}
            started_at_dt = _parse_iso(st.get("started_at"))
            age_secs = 0
            if started_at_dt is not None:
                try:
                    age_secs = max(0, int((datetime.utcnow() - started_at_dt.replace(tzinfo=None)).total_seconds()))
                except Exception:
                    age_secs = 0
            within_no_results_grace = age_secs < NO_RESULTS_GRACE_SECS

            # Guard against premature NO_RESULTS while async processing may still be underway.
            if (
                current_status == "NO_RESULTS"
                and mongo_count == 0
                and (collector_running or within_no_results_grace)
            ):
                current_status = "PROCESSING"

            if current_status not in terminal:
                if collector_running:
                    if mongo_count > 0 and current_status == "SEARCHING":
                        current_status = "PROCESSING"
                else:
                    if mongo_count > 0:
                        current_status = "COMPLETED"
                    else:
                        current_status = "PROCESSING" if within_no_results_grace else "NO_RESULTS"

            # Fill required fields (frontend expects these keys)
            articles_found = max(int(st.get("articles_found") or 0), int(mongo_count or 0))
            messages_processed = max(int(st.get("messages_processed") or 0), int(mongo_count or 0))
            required = {
                "status": current_status,
                "session_id": st.get("session_id"),
                "keyword": st.get("keyword"),
                "articles_found": articles_found,
                "messages_processed": messages_processed,
                "mongo_count": int(mongo_count or 0),  # real-time Mongo count for UI polling
                "collector_running": collector_running,
                "within_no_results_grace": within_no_results_grace,
                "started_at": st.get("started_at"),
                "updated_at": st.get("updated_at") or datetime.utcnow().isoformat(),
            }
            return _add_no_store_headers(jsonify(required))
        except Exception:
            # Never 404; return safe fallback
            return _add_no_store_headers(
                jsonify(
                    {
                        "status": "ERROR",
                        "session_id": None,
                        "keyword": None,
                        "articles_found": 0,
                        "messages_processed": 0,
                        "collector_running": False,
                        "started_at": None,
                        "updated_at": datetime.utcnow().isoformat(),
                    }
                )
            )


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

        global _current_collector_processes
        global _current_keyword

        with _process_lock:
            # Cancel previous active session so processor drops stale messages ASAP.
            cancel_current_session()
            # Stop previous collectors
            for proc in _current_collector_processes:
                _terminate_collector(proc)
            _current_collector_processes = []

            # IMPORTANT: do NOT clear MongoDB on new keyword.
            # Keep all articles; /api/latest filters by search_keyword.

            session_id = new_search_session(keyword=keyword)
            session_started_at = datetime.utcnow().isoformat()

            # Start RSS collector (required)
            rss_proc = _start_collector(keyword, session_id=session_id, session_started_at=session_started_at)
            _current_collector_processes.append(rss_proc)
            # Start YouTube collector (optional, only when API key configured)
            yt_proc = _start_youtube_collector(keyword, session_id=session_id, session_started_at=session_started_at)
            if yt_proc is not None:
                _current_collector_processes.append(yt_proc)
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

