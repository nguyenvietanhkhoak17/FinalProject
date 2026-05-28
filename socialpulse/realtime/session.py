from __future__ import annotations

import logging
import threading
import uuid
from datetime import datetime
from dataclasses import dataclass
from typing import Dict, Optional
import unicodedata
import re

logger = logging.getLogger("realtime.session")


SEARCH_LIFECYCLE_STATES = [
    "IDLE",
    "SEARCHING",
    "COLLECTING",
    "FETCHING",
    "PROCESSING",
    "ENRICHING",
    "COMPLETED",
    "NO_RESULTS",
    "CANCELLED",
    "ERROR",
]



# Session registry for lifecycle tracking. This lives in the dashboard process
# and is updated by the dashboard and by worker reports (collector/processor).
_STATE_LOCK = threading.Lock()
CURRENT_SEARCH_SESSION_ID: Optional[str] = None
CURRENT_SEARCH_KEYWORD: Optional[str] = None

# session_id -> status dict
SESSION_STATUS: Dict[str, Dict] = {}


def get_sessions_collection():
    from ..database.mongo import get_db
    try:
        return get_db().get_collection("sessions")
    except Exception:
        logger.exception("MongoDB collection 'sessions' unavailable")
        return None


def new_search_session(*, keyword: str) -> str:
    """Create/activate a new realtime search session."""
    global CURRENT_SEARCH_SESSION_ID, CURRENT_SEARCH_KEYWORD
    sid = str(uuid.uuid4())
    normalized = normalize_keyword(keyword)
    expansions = get_search_expansions(normalized)
    doc = {
        "status": "SEARCHING",
        "keyword": keyword,
        "keyword_normalized": normalized,
        "search_expansions": expansions,
        "session_id": sid,
        "started_at": datetime.utcnow().isoformat(),
        "updated_at": datetime.utcnow().isoformat(),
        "articles_found": 0,
        "messages_produced": 0,
        "messages_consumed": 0,
        "messages_processed": 0,
        "duplicates_skipped": 0,
        "mongo_duplicates": 0,
        "mongo_inserted": 0,
        "collector_completed": False,
        "completed_signal_received": False,
        "collector": {"started": False, "fetching": False, "completed": False, "total_matches": 0, "total_produced": 0},
        "error": None,
    }

    coll = get_sessions_collection()
    if coll is not None:
        try:
            # Save the session document
            coll.insert_one({"_id": sid, **doc})
            # Upsert active_session helper
            coll.update_one(
                {"_id": "active_session"},
                {"$set": {"session_id": sid, "keyword": keyword}},
                upsert=True
            )
        except Exception:
            logger.exception("Failed to write new session to MongoDB")

    with _STATE_LOCK:
        CURRENT_SEARCH_SESSION_ID = sid
        CURRENT_SEARCH_KEYWORD = keyword
        SESSION_STATUS[sid] = doc

    logger.info("NEW SEARCH SESSION | id=%s keyword=%s", sid, keyword)
    return sid


def get_active_session_id() -> Optional[str]:
    coll = get_sessions_collection()
    if coll is not None:
        try:
            active = coll.find_one({"_id": "active_session"})
            if active:
                return active.get("session_id")
        except Exception:
            logger.exception("Failed to get active session ID from MongoDB")
    with _STATE_LOCK:
        return CURRENT_SEARCH_SESSION_ID


def get_current_keyword() -> Optional[str]:
    """Get current active keyword."""
    coll = get_sessions_collection()
    if coll is not None:
        try:
            active = coll.find_one({"_id": "active_session"})
            if active:
                return active.get("keyword")
        except Exception:
            logger.exception("Failed to get active keyword from MongoDB")
    with _STATE_LOCK:
        return CURRENT_SEARCH_KEYWORD


def is_session_active(session_id: Optional[str]) -> bool:
    """Cooperative cancellation check for workers."""
    if not session_id:
        return False
    active = get_active_session_id()
    return bool(active and session_id == active)


def get_session_status(session_id: Optional[str]) -> Optional[Dict]:
    if not session_id:
        return None
    coll = get_sessions_collection()
    if coll is not None:
        try:
            doc = coll.find_one({"_id": session_id})
            if doc:
                doc["session_id"] = session_id  # ensure session_id key is returned
                return doc
        except Exception:
            logger.exception("Failed to get session status from MongoDB")
    with _STATE_LOCK:
        return SESSION_STATUS.get(session_id)


def normalize_keyword(text: Optional[str]) -> str:
    """Normalize search keywords for matching.

    Requirements:
    - lowercase
    - strip whitespace
    - remove Vietnamese accents
    - normalize unicode
    - collapse multiple spaces
    """
    if text is None:
        return ""

    s = str(text)
    s = s.strip().lower()

    # Unicode normalize (NFKD) then remove combining marks
    s = unicodedata.normalize("NFKD", s)
    s = "".join([c for c in s if not unicodedata.combining(c)])

    # Treat punctuation-like characters as separators (preserve boundaries)
    # Keep numbers/letters and spaces only.
    s = re.sub(r"[^0-9a-z\s]+", " ", s)

    # collapse multiple spaces
    s = re.sub(r"\s+", " ", s).strip()
    return s



_EXPANSION_MAP = {
    "xang": ["xang", "xăng", "gasoline", "fuel", "petrol"],
    "vinfast": ["vinfast", "vf", "xe điện", "xe dien"],
}


def get_search_expansions(normalized_keyword: str) -> list:
    """Return expansion terms for a normalized keyword. Always include the original normalized keyword."""
    if not normalized_keyword:
        return []
    base = normalized_keyword.split(" ")[0]
    terms = _EXPANSION_MAP.get(base, [])
    # ensure normalized variants present
    normalized_terms = []
    for t in terms:
        normalized_terms.append(normalize_keyword(t))
    if normalize_keyword(normalized_keyword) not in normalized_terms:
        normalized_terms.insert(0, normalize_keyword(normalized_keyword))
    # dedupe while preserving order
    seen = set()
    out = []
    for t in normalized_terms:
        if t and t not in seen:
            seen.add(t)
            out.append(t)
    return out


def get_active_session_status() -> Optional[Dict]:
    sid = get_active_session_id()
    return get_session_status(sid)


def update_session_status(session_id: str, **updates) -> None:
    mongo_set = {}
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
            logger.exception("Failed to update session status in MongoDB")

    with _STATE_LOCK:
        if session_id in SESSION_STATUS:
            current = SESSION_STATUS[session_id]
            for k, v in updates.items():
                if isinstance(v, dict) and isinstance(current.get(k), dict):
                    current[k] = {**current.get(k, {}), **v}
                else:
                    current[k] = v
            current["updated_at"] = mongo_set["updated_at"]

    # Build a local view for logging without an extra MongoDB round-trip.
    with _STATE_LOCK:
        current = dict(SESSION_STATUS.get(session_id) or {})

    logger.info(
        "SESSION STATUS UPDATED | session_id=%s status=%s produced=%s processed=%s duplicates=%s",
        session_id,
        current.get("status"),
        current.get("messages_produced"),
        current.get("messages_processed"),
        current.get("duplicates_skipped"),
    )
    logger.info(
        "SESSION COUNTERS | session_id=%s produced=%s consumed=%s processed=%s inserted=%s duplicates=%s collector_completed=%s signal_received=%s",
        session_id,
        current.get("messages_produced", 0),
        current.get("messages_consumed", 0),
        current.get("messages_processed", 0),
        current.get("mongo_inserted", 0),
        current.get("mongo_duplicates", 0),
        current.get("collector_completed", False),
        current.get("completed_signal_received", False),
    )

    status = (current.get("status") or "").upper()
    if status in {"COMPLETED", "NO_RESULTS"}:
        logger.info(
            "SESSION FINALIZING | session_id=%s status=%s",
            session_id,
            status,
        )
        logger.info(
            "SESSION COMPLETED | session_id=%s status=%s",
            session_id,
            status,
        )


def cancel_current_session() -> None:
    """Invalidate current session (workers will abort on next check)."""
    global CURRENT_SEARCH_SESSION_ID, CURRENT_SEARCH_KEYWORD
    active_id = None
    active_kw = None
    coll = get_sessions_collection()
    if coll is not None:
        try:
            active = coll.find_one({"_id": "active_session"})
            if active:
                active_id = active.get("session_id")
                active_kw = active.get("keyword")

            logger.info("CANCEL CURRENT SESSION | id=%s keyword=%s", active_id, active_kw)

            if active_id:
                coll.update_one({"_id": active_id}, {"$set": {"status": "CANCELLED", "updated_at": datetime.utcnow().isoformat()}})
                coll.delete_one({"_id": "active_session"})
        except Exception:
            logger.exception("Failed to cancel active session in MongoDB")

    with _STATE_LOCK:
        if CURRENT_SEARCH_SESSION_ID and CURRENT_SEARCH_SESSION_ID in SESSION_STATUS:
            SESSION_STATUS[CURRENT_SEARCH_SESSION_ID]["status"] = "CANCELLED"
            SESSION_STATUS[CURRENT_SEARCH_SESSION_ID]["updated_at"] = datetime.utcnow().isoformat()
        CURRENT_SEARCH_SESSION_ID = None
        CURRENT_SEARCH_KEYWORD = None


