import json
import logging
import os
import re
import time
from typing import Any, List, Dict, Optional

import ollama

from .language import detect_language
from .translation import translate_to_vi
from ..realtime.session import update_session_status, get_session_status



logger = logging.getLogger("ai_enrichment")


MAX_ARTICLE_CHARS = int(os.getenv("MAX_ARTICLE_CHARS", "6000"))

# Required unified enrichment prompt (TASK 1/8)
PROMPT = """
Analyze this Vietnamese news article.

Return ONLY valid JSON with this structure:

{{
  "summary": "...",
  "sentiment": "positive|neutral|negative",
  "topic": "...",
  "entities": [],
  "keywords": [],
  "risk_level": "low|medium|high"
}}

Article:
{article_text}
"""


def ollama_chat(model: str, prompt: str, *, timeout_s: float = 120.0) -> str:
    """Run a single-turn chat with Ollama.

    Includes defensive timeout handling so the pipeline cannot block forever.
    """
    if not model:
        raise ValueError("model is required")

    start = time.time()
    try:
        logger.info("OLLAMA REQUEST START model=%s session_id=%s", model, None)
        response = ollama.chat(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            # Many ollama-python versions support `options.timeout`.
            # If unsupported, it will raise and be handled by callers.
            options={"timeout": int(timeout_s * 1000)},
        )

        return response["message"]["content"]
    except TypeError:
        # Fallback for versions that don't accept `options=`.
        response = ollama.chat(
            model=model,
            messages=[{"role": "user", "content": prompt}],
        )
        return response["message"]["content"]
    except Exception as e:
        logger.exception(
            "Ollama chat failed after %.2fs model=%s err=%s",
            time.time() - start,
            model,
            type(e).__name__,
        )
        raise



def _strip_markdown_fence(text: str) -> str:
    """Remove ```json ... ``` or ``` ... ``` wrappers that Ollama sometimes adds."""
    if not text:
        return text
    # Match optional language tag after the opening fence
    stripped = re.sub(r"^```[a-zA-Z]*\s*", "", text.strip())
    stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


def _safe_json_array(s: str) -> List[Any]:
    """Extract/parse JSON array from a model output string."""
    if not s:
        return []
    s = s.strip()
    try:
        return json.loads(s)
    except Exception:
        # Try to locate the first '[' ... last ']'
        start = s.find("[")
        end = s.rfind("]")
        if start != -1 and end != -1 and end > start:
            try:
                return json.loads(s[start : end + 1])
            except Exception:
                return []
        return []


def _limit_article(article_text: str) -> str:
    # TASK 3: Add max article length limit
    article_text = article_text or ""
    return article_text[:MAX_ARTICLE_CHARS]


def enrich_article(article_text: str, session_id: Optional[str] = None) -> Dict[str, Any]:
    """Unified enrichment pipeline (TASK 1) with timeouts and fallbacks.

    TASK 8: temporarily disable non-essential tasks.
    Adds cooperative cancellation checks around Ollama calls.
    """
    article_text = _limit_article(article_text)
    if not article_text:
        return {
            "summary": None,
            "sentiment": None,
            "topic": None,
            "entities": [],
            "keywords": [],
            "risk_level": None,
        }

    prompt = PROMPT.format(article_text=article_text)
    logger.info(
        "PROMPT PREVIEW: %s",
        prompt[:1500],
    )

    # Cooperative cancellation: AI enrichment must ONLY abort if session.status == "CANCELLED".
    # Do NOT abort on session activity changes (stale vs active).
    if session_id:
        st = get_session_status(session_id) or {}
        if (st.get("status") or "").upper() == "CANCELLED":
            logger.info("SESSION CANCELLED | aborting AI enrichment session_id=%s", session_id)
            return {
                "summary": None,
                "sentiment": None,
                "topic": None,
                "entities": [],
                "keywords": [],
                "risk_level": None,
            }


    # OLLAMA REQUEST START
    logger.info("OLLAMA REQUEST START model=%s session_id=%s", "qwen3:1.7b", session_id)

    t_ollama = 0.0
    try:
        if session_id:
            cur = get_session_status(session_id) or {}
            started = (cur.get("ollama_calls_started") or 0) + 1
            update_session_status(session_id, ollama_calls_started=started)
            logger.info("SESSION STATUS UPDATE | ollama_calls_started=%s session=%s", started, session_id)

        t0 = time.time()
        out = ollama_chat(
            "qwen3:1.7b",
            prompt,
            timeout_s=float(os.getenv("AI_TIMEOUT_S", "120")),
        )

        t_ollama = time.time() - t0
        logger.info("Ollama call duration=%.2fs", t_ollama)

        if session_id:
            cur = get_session_status(session_id) or {}
            completed = (cur.get("ollama_calls_completed") or 0) + 1
            prev_avg = float(cur.get("ai_latency_avg") or 0.0)
            n = completed
            new_avg = (prev_avg * (n - 1) + t_ollama) / n if n > 0 else t_ollama
            update_session_status(session_id, ollama_calls_completed=completed, ai_latency_avg=new_avg)
            logger.info("SESSION STATUS UPDATE | ollama_calls_completed=%s ai_latency_avg=%.3f session=%s", completed, new_avg, session_id)
    except Exception:
        logger.exception("Ollama call failed")
        if session_id:
            try:
                cur = get_session_status(session_id) or {}
                failures = (cur.get("ai_failures") or 0) + 1
                update_session_status(session_id, ai_failures=failures)
            except Exception:
                logger.exception("Failed to update ai_failures for session")
        raise

    # Cooperative cancellation after Ollama returns (ONLY if cancelled)
    if session_id:
        st = get_session_status(session_id) or {}
        if (st.get("status") or "").upper() == "CANCELLED":
            logger.info("SESSION CANCELLED | aborting AI enrichment AFTER Ollama call session_id=%s", session_id)
            return {
                "summary": None,
                "sentiment": None,
                "topic": None,
                "entities": [],
                "keywords": [],
                "risk_level": None,
            }




    # TASK 8/6: enforce raw JSON parsing debugging
    logger.info(
        "OLLAMA RAW OUTPUT PREVIEW: %s",
        (out or "")[:1500],
    )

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
        logger.exception("Failed to parse unified enrichment JSON")
        return {
            "summary": None,
            "sentiment": None,
            "topic": None,
            "entities": [],
            "keywords": [],
            "risk_level": None,
        }


