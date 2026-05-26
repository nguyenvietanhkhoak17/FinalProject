"""Minimal Flask dashboard for SocialPulse"""
import os
from flask import Flask, jsonify, render_template
from ..database.mongo import get_db


def create_app():
    app = Flask(__name__, template_folder="templates", static_folder="static")

    @app.route("/api/stats")
    def stats():
        db = get_db()
        coll = db.get_collection("processed_comments")
        total = coll.count_documents({})
        pos = coll.count_documents({"sentiment": "positive"})
        neg = coll.count_documents({"sentiment": "negative"})
        neu = coll.count_documents({"sentiment": "neutral"})
        return jsonify({"total": total, "positive": pos, "negative": neg, "neutral": neu})

    @app.route("/api/latest")
    def latest():
        db = get_db()
        docs = list(db.get_collection("processed_comments").find().sort("timestamp", -1).limit(20))
        for d in docs:
            d.pop("_id", None)
        return jsonify(docs)

    @app.route("/")
    def index():
        return render_template("index.html")

    return app


if __name__ == "__main__":
    app = create_app()
    port = int(os.getenv("DASHBOARD_PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=True)
