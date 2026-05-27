"""Simple MongoDB helper for SocialPulse.

Used by BOTH the stream processor and the dashboard.
Includes observability to detect multi-instance MongoDB issues.
"""

from __future__ import annotations

import os
import logging
from typing import Optional

from pymongo import MongoClient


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

    logger = logging.getLogger("mongo")

    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    db_name = os.getenv("MONGO_DB_NAME", "socialpulse")
    collection_hint = os.getenv("MONGO_COLLECTION")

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

        return client.get_database(db_name)
    except Exception:
        logger.exception("MongoDB unavailable")
        sys.exit(1)


def insert_processed(doc: dict):
    db = get_db()
    coll = db.get_collection("processed_comments")
    return coll.insert_one(doc)

