"""AI enrichment via Ollama — extracts summary, sentiment, topic, entities, keywords, risk_level."""

import json
import logging
import os
import re
import time
from typing import Any, Dict, List, Optional

import ollama

from ..realtime.session import get_session_status, update_session_status

logger = logging.getLogger("ai_enrichment")

MAX_ARTICLE_CHARS = int(os.getenv("MAX_ARTICLE_CHARS", "6000"))
AI_MODEL = "qwen3:1.7b"

PROMPT = """\
Analyze this news article and return ONLY valid JSON with this exact structure:

{{
  "summary": "...",
  "sentiment": "positive|neutral|negative",
  "topic": "...",
  "entities": [],
  "keywords": [],
  "risk_level": "low|medium|high"
}}

Article:
{article_text}"""


def _strip_markdown_fence(text: str) -> str:
    """Remove ```json ... ``` wrappers that Ollama sometimes adds."""
    if not text:
        return text
    stripped = re.sub(r"^```[a-zA-Z]*\s*", "", text.strip())
    stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


def _ollama_chat(model: str, prompt: str, *, timeout_s: float = 120.0) -> str:
    """Call Ollama with a timeout, falling back if options are unsupported."""
    start = time.time()
    try:
        response = ollama.chat(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            options={"timeout": int(timeout_s * 1000)},
        )
        return response["message"]["content"]
    except TypeError:
        response = ollama.chat(
            model=model,
            messages=[{"role": "user", "content": prompt}],
        )
        return response["message"]["content"]
    except Exception:
        logger.exception("Ollama call failed after %.2fs model=%s", time.time() - start, model)
        raise


def enrich_article(article_text: str, session_id: Optional[str] = None) -> Dict[str, Any]:
    """Run AI enrichment on article text. Returns structured fields or empty defaults on failure."""
    empty = {"summary": None, "sentiment": None, "topic": None,
             "entities": [], "keywords": [], "risk_level": None}

    article_text = (article_text or "")[:MAX_ARTICLE_CHARS]
    if not article_text:
        return empty

    # Abort early if session was cancelled before we even start.
    if session_id:
        st = get_session_status(session_id) or {}
        if (st.get("status") or "").upper() == "CANCELLED":
            logger.info("Session cancelled — skipping AI enrichment session_id=%s", session_id)
            return empty

    t0 = time.time()
    try:
        if session_id:
            cur = get_session_status(session_id) or {}
            update_session_status(session_id, ollama_calls_started=(cur.get("ollama_calls_started") or 0) + 1)

        out = _ollama_chat(AI_MODEL, PROMPT.format(article_text=article_text),
                           timeout_s=float(os.getenv("AI_TIMEOUT_S", "120")))
        elapsed = time.time() - t0
        logger.info("Ollama enrichment done in %.2fs", elapsed)

        if session_id:
            cur = get_session_status(session_id) or {}
            n = (cur.get("ollama_calls_completed") or 0) + 1
            prev_avg = float(cur.get("ai_latency_avg") or 0.0)
            update_session_status(session_id,
                                  ollama_calls_completed=n,
                                  ai_latency_avg=(prev_avg * (n - 1) + elapsed) / n)

    except Exception:
        logger.exception("Ollama enrichment failed")
        if session_id:
            cur = get_session_status(session_id) or {}
            update_session_status(session_id, ai_failures=(cur.get("ai_failures") or 0) + 1)
        return empty

    # Abort if session was cancelled while Ollama was running.
    if session_id:
        st = get_session_status(session_id) or {}
        if (st.get("status") or "").upper() == "CANCELLED":
            return empty

    try:
        data = json.loads(_strip_markdown_fence(out))
        return {
            "summary": data.get("summary"),
            "sentiment": data.get("sentiment"),
            "topic": data.get("topic"),
            "entities": data.get("entities") if isinstance(data.get("entities"), list) else [],
            "keywords": data.get("keywords") if isinstance(data.get("keywords"), list) else [],
            "risk_level": data.get("risk_level"),
        }
    except Exception:
        logger.exception("Failed to parse enrichment JSON output")
        return empty
