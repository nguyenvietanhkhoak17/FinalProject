"""Simple MongoDB helper for SocialPulse"""
import os
from pymongo import MongoClient


def get_db():
    import sys
    import logging
    logger = logging.getLogger("mongo")
    uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        # Try to force a connection on a request as the
        # connect=True parameter of MongoClient seems
        # to be useless here
        client.admin.command('ping')
        db = client.get_database("socialpulse")
        logger.info("MongoDB connection successful")
        return db
    except Exception as e:
        logger.exception("MongoDB unavailable")
        sys.exit(1)


def insert_processed(doc: dict):
    db = get_db()
    coll = db.get_collection("processed_comments")
    return coll.insert_one(doc)
