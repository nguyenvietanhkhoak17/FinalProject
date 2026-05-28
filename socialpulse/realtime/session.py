"""Session lifecycle management for SocialPulse search sessions."""

from __future__ import annotations

import logging
import re
import threading
import unicodedata
import uuid
from datetime import datetime
from typing import Dict, Optional

logger = logging.getLogger("realtime.session")

_STATE_LOCK = threading.Lock()
CURRENT_SEARCH_SESSION_ID: Optional[str] = None
CURRENT_SEARCH_KEYWORD: Optional[str] = None
SESSION_STATUS: Dict[str, Dict] = {}

_EXPANSION_MAP = {
    "xang": ["xang", "xăng", "gasoline", "fuel", "petrol"],
    "vinfast": ["vinfast", "vf", "xe điện", "xe dien"],
}


def get_sessions_collection():
    from ..database.mongo import get_db
    try:
        return get_db().get_collection("sessions")
    except Exception:
        logger.exception("MongoDB 'sessions' collection unavailable")
        return None


def normalize_keyword(text: Optional[str]) -> str:
    """Lowercase, strip accents, collapse spaces — for consistent keyword matching."""
    if text is None:
        return ""
    s = str(text).strip().lower()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r"[^0-9a-z\s]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def get_search_expansions(normalized_keyword: str) -> list:
    """Return synonym/expansion terms for a normalized keyword."""
    if not normalized_keyword:
        return []
    base = normalized_keyword.split(" ")[0]
    terms = [normalize_keyword(t) for t in _EXPANSION_MAP.get(base, [])]
    if normalize_keyword(normalized_keyword) not in terms:
        terms.insert(0, normalize_keyword(normalized_keyword))
    seen: set = set()
    return [t for t in terms if t and not (t in seen or seen.add(t))]  # type: ignore[func-returns-value]


def new_search_session(*, keyword: str) -> str:
    """Create a new session, persist to MongoDB, and set it as active."""
    global CURRENT_SEARCH_SESSION_ID, CURRENT_SEARCH_KEYWORD

    sid = str(uuid.uuid4())
    normalized = normalize_keyword(keyword)
    doc = {
        "status": "SEARCHING",
        "keyword": keyword,
        "keyword_normalized": normalized,
        "search_expansions": get_search_expansions(normalized),
        "session_id": sid,
        "started_at": datetime.utcnow().isoformat(),
        "updated_at": datetime.utcnow().isoformat(),
        "articles_found": 0,
        "messages_produced": 0,
        "messages_consumed": 0,
        "messages_processed": 0,
        "mongo_duplicates": 0,
        "mongo_inserted": 0,
        "collector_completed": False,
        "completed_signal_received": False,
        "collector": {"completed": False, "total_produced": 0},
        "error": None,
    }

    coll = get_sessions_collection()
    if coll is not None:
        try:
            coll.insert_one({"_id": sid, **doc})
            coll.update_one({"_id": "active_session"},
                            {"$set": {"session_id": sid, "keyword": keyword}},
                            upsert=True)
        except Exception:
            logger.exception("Failed to persist new session to MongoDB")

    with _STATE_LOCK:
        CURRENT_SEARCH_SESSION_ID = sid
        CURRENT_SEARCH_KEYWORD = keyword
        SESSION_STATUS[sid] = doc

    logger.info("New session id=%s keyword=%s", sid, keyword)
    return sid


def get_active_session_id() -> Optional[str]:
    coll = get_sessions_collection()
    if coll is not None:
        try:
            doc = coll.find_one({"_id": "active_session"})
            if doc:
                return doc.get("session_id")
        except Exception:
            logger.exception("Failed to read active session from MongoDB")
    with _STATE_LOCK:
        return CURRENT_SEARCH_SESSION_ID


def get_current_keyword() -> Optional[str]:
    coll = get_sessions_collection()
    if coll is not None:
        try:
            doc = coll.find_one({"_id": "active_session"})
            if doc:
                return doc.get("keyword")
        except Exception:
            logger.exception("Failed to read active keyword from MongoDB")
    with _STATE_LOCK:
        return CURRENT_SEARCH_KEYWORD


def get_session_status(session_id: Optional[str]) -> Optional[Dict]:
    if not session_id:
        return None
    coll = get_sessions_collection()
    if coll is not None:
        try:
            doc = coll.find_one({"_id": session_id})
            if doc:
                doc["session_id"] = session_id
                return doc
        except Exception:
            logger.exception("Failed to read session status from MongoDB")
    with _STATE_LOCK:
        return SESSION_STATUS.get(session_id)


def get_active_session_status() -> Optional[Dict]:
    return get_session_status(get_active_session_id())


def update_session_status(session_id: str, **updates) -> None:
    """Persist field updates to both MongoDB and the in-memory cache."""
    mongo_set: Dict = {}
    for k, v in updates.items():
        if isinstance(v, dict):
            for sub_k, sub_v in v.items():
                mongo_set[f"{k}.{sub_k}"] = sub_v
        else:
            mongo_set[k] = v
    mongo_set["updated_at"] = datetime.utcnow().isoformat()

    coll = get_sessions_collection()
    if coll is not None:
        try:
            coll.update_one({"_id": session_id}, {"$set": mongo_set})
        except Exception:
            logger.exception("Failed to update session in MongoDB")

    with _STATE_LOCK:
        if session_id in SESSION_STATUS:
            current = SESSION_STATUS[session_id]
            for k, v in updates.items():
                if isinstance(v, dict) and isinstance(current.get(k), dict):
                    current[k] = {**current.get(k, {}), **v}
                else:
                    current[k] = v
            current["updated_at"] = mongo_set["updated_at"]

    with _STATE_LOCK:
        snap = dict(SESSION_STATUS.get(session_id) or {})

    logger.debug(
        "Session updated id=%s status=%s produced=%s processed=%s duplicates=%s",
        session_id, snap.get("status"), snap.get("messages_produced"),
        snap.get("messages_processed"), snap.get("mongo_duplicates"),
    )


def cancel_current_session() -> None:
    """Mark the active session as CANCELLED so workers stop processing its messages."""
    global CURRENT_SEARCH_SESSION_ID, CURRENT_SEARCH_KEYWORD

    coll = get_sessions_collection()
    if coll is not None:
        try:
            active = coll.find_one({"_id": "active_session"})
            if active:
                active_id = active.get("session_id")
                logger.info("Cancelling session id=%s", active_id)
                if active_id:
                    coll.update_one({"_id": active_id},
                                    {"$set": {"status": "CANCELLED",
                                              "updated_at": datetime.utcnow().isoformat()}})
                coll.delete_one({"_id": "active_session"})
        except Exception:
            logger.exception("Failed to cancel session in MongoDB")

    with _STATE_LOCK:
        if CURRENT_SEARCH_SESSION_ID and CURRENT_SEARCH_SESSION_ID in SESSION_STATUS:
            SESSION_STATUS[CURRENT_SEARCH_SESSION_ID]["status"] = "CANCELLED"
            SESSION_STATUS[CURRENT_SEARCH_SESSION_ID]["updated_at"] = datetime.utcnow().isoformat()
        CURRENT_SEARCH_SESSION_ID = None
        CURRENT_SEARCH_KEYWORD = None
