import json
import logging
import os
import time
from typing import Any, List, Dict, Optional

import ollama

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


def summarize_vi(article_text: str) -> str:
    if not article_text:
        return ""
    prompt = (
        "Summarize this Vietnamese news article in 3 concise sentences.\n\n"
        f"Article:\n{article_text}"
    )
    return ollama_chat("llama3.2:3b", prompt)


def sentiment_qwen(article_text: str) -> str:
    if not article_text:
        return "neutral"
    prompt = (
        "Classify sentiment of this article.\n\n"
        "Return ONLY one: positive | negative | neutral\n\n"
        f"Article:\n{article_text}"
    )
    out = ollama_chat("qwen3:1.7b", prompt).strip().lower()
    if "positive" in out:
        return "positive"
    if "negative" in out:
        return "negative"
    return "neutral"


def topic_qwen(article_text: str) -> str:
    if not article_text:
        return ""
    prompt = (
        "Identify the primary topic of this article.\n\n"
        "Examples:\n"
        "automotive\nfinance\ntechnology\npolitics\neconomy\nenergy\n\n"
        f"Article:\n{article_text}"
    )
    out = ollama_chat("qwen3:1.7b", prompt).strip().lower()

    # Map loosely to one of the examples if possible
    examples = ["automotive", "finance", "technology", "politics", "economy", "energy"]
    for ex in examples:
        if ex in out:
            return ex

    return out.splitlines()[0].strip()[:50] if out else ""


def entities_qwen(article_text: str) -> List[Any]:
    if not article_text:
        return []
    prompt = (
        "Extract important entities from this article.\n\n"
        "Return ONLY a JSON array.\n\n"
        f"Article:\n{article_text}"
    )
    out = ollama_chat("qwen3:1.7b", prompt)
    return _safe_json_array(out)


def keywords_qwen(article_text: str) -> List[str]:
    """Keyword extraction as lightweight task."""
    if not article_text:
        return []
    prompt = (
        "Extract 8-15 important keywords/phrases from this Vietnamese news article.\n"
        "Return ONLY a JSON array of strings (no extra text).\n\n"
        f"Article:\n{article_text}"
    )
    out = ollama_chat("qwen3:1.7b", prompt)
    arr = _safe_json_array(out)
    # Normalize to strings
    keywords = []
    for x in arr:
        if isinstance(x, str):
            keywords.append(x.strip())
    return [k for k in keywords if k]


def risk_llama(article_text: str) -> str:
    if not article_text:
        return "medium"
    prompt = (
        "Analyze the risk level of this news.\n\n"
        "Return:\nlow\nmedium\nhigh\n\n"
        f"Article:\n{article_text}"
    )
    out = ollama_chat("llama3.2:3b", prompt).strip().lower()
    if "low" in out:
        return "low"
    if "high" in out:
        return "high"
    return "medium"


def _limit_article(article_text: str) -> str:
    # TASK 3: Add max article length limit
    article_text = article_text or ""
    return article_text[:MAX_ARTICLE_CHARS]


def enrich_article(article_text: str) -> Dict[str, Any]:
    """Unified enrichment pipeline (TASK 1) with timeouts and fallbacks.

    TASK 8: temporarily disable non-essential tasks.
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

    out = ollama_chat(
        "qwen3:1.7b",
        prompt,
        timeout_s=float(os.getenv("AI_TIMEOUT_S", "120")),
    )


    # TASK 8/6: enforce raw JSON parsing debugging
    logger.info(
        "OLLAMA RAW OUTPUT PREVIEW: %s",
        (out or "")[:1500],
    )

    try:
        data = json.loads(out)
        return {
            "summary": data.get("summary"),
            "sentiment": data.get("sentiment"),
            "topic": data.get("topic"),
            "entities": [],
            "keywords": [],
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


