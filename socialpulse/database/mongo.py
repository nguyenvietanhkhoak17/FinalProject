"""Simple MongoDB helper for SocialPulse.

Used by BOTH the stream processor and the dashboard.
Includes observability to detect multi-instance MongoDB issues.
"""

from __future__ import annotations

import os
import logging
from typing import Optional

from pymongo import MongoClient

# ---------------------------------------------------------------------------
# Module-level singleton — one MongoClient per process, shared across calls.
# ---------------------------------------------------------------------------
_client: Optional[MongoClient] = None
_cached_db_name: Optional[str] = None


def _log_mongo_observability(client: MongoClient, uri: str, db_name: str, collection_hint: Optional[str]) -> None:
    logger = logging.getLogger("mongo")

    try:
        info = client.server_info()  # raises if unavailable
        logger.info("MONGO SERVER_INFO=%s", info)
    except Exception:
        logger.exception("Failed to get Mongo server_info()")

    try:
        topology = client.topology_description
        logger.info("MONGO TOPOLOGY_DESCRIPTION=%s", topology)
    except Exception:
        logger.exception("Failed to log Mongo topology_description")

    logger.info(
        "MONGO CONFIG OBS | uri=%s db_name=%s collection_hint=%s",
        uri,
        db_name,
        collection_hint,
    )


def get_db():
    import sys
    global _client, _cached_db_name

    logger = logging.getLogger("mongo")

    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    db_name = os.getenv("MONGO_DB_NAME", "socialpulse")
    collection_hint = os.getenv("MONGO_COLLECTION")

    # Return cached client if already connected to the same db
    if _client is not None and _cached_db_name == db_name:
        return _client.get_database(db_name)

    try:
        logger.info(
            "MongoClient init uri=%s db_name=%s collection_hint=%s",
            uri,
            db_name,
            collection_hint,
        )
        client = MongoClient(uri, serverSelectionTimeoutMS=5000)

        _log_mongo_observability(client, uri=uri, db_name=db_name, collection_hint=collection_hint)

        client.admin.command("ping")
        logger.info("MongoDB connection successful")

        _client = client
        _cached_db_name = db_name

        return client.get_database(db_name)
    except Exception:
        logger.exception("MongoDB unavailable")
        sys.exit(1)


