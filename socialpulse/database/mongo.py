"""MongoDB helper for SocialPulse.

Maintains a module-level singleton MongoClient so every call to get_db()
reuses the same connection pool instead of opening a new one.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Optional

from pymongo import MongoClient

logger = logging.getLogger("mongo")

_client: Optional[MongoClient] = None
_cached_db_name: Optional[str] = None


def get_db():
    """Return the MongoDB database, creating the client on first call."""
    global _client, _cached_db_name

    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    db_name = os.getenv("MONGO_DB_NAME", "socialpulse")

    if _client is not None and _cached_db_name == db_name:
        return _client.get_database(db_name)

    try:
        logger.info("Connecting to MongoDB uri=%s db=%s", uri, db_name)
        client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
        logger.info("MongoDB connection successful")

        _client = client
        _cached_db_name = db_name
        return client.get_database(db_name)

    except Exception:
        logger.exception("MongoDB unavailable")
        sys.exit(1)
