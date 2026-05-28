import json
import logging
import os
import re
from typing import Any, Dict, Optional

import ollama

logger = logging.getLogger("translation")


def _strip_markdown_fence(text: str) -> str:
    """Remove ```json ... ``` or ``` ... ``` wrappers that Ollama sometimes adds."""
    if not text:
        return text
    stripped = re.sub(r"^```[a-zA-Z]*\s*", "", text.strip())
    stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


def _ollama_chat(model: str, prompt: str, *, timeout_s: float = 120.0) -> str:
    if not model:
        raise ValueError("model is required")

    response = None
    try:
        response = ollama.chat(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            options={"timeout": int(timeout_s * 1000)},
        )
    except TypeError:
        response = ollama.chat(
            model=model,
            messages=[{"role": "user", "content": prompt}],
        )

    return response["message"]["content"]


TRANSLATE_PROMPT = """
Translate the following text to Vietnamese.
Return ONLY valid JSON:
{{
    "translation": "..."
}}

Text:
{text}
"""


def translate_to_vi(text: str, *, model: Optional[str] = None) -> str:
    if not text:
        return ""

    model_name = model or os.getenv("TRANSLATION_MODEL", "llama3.2:3b")
    prompt = TRANSLATE_PROMPT.format(text=text)

    timeout_s = float(os.getenv("TRANSLATION_TIMEOUT_S", "120"))
    raw = _ollama_chat(model_name, prompt, timeout_s=timeout_s).strip()

    try:
        data = json.loads(_strip_markdown_fence(raw))
        return str(data.get("translation") or "")
    except Exception:
        # Fallback: best-effort return raw content (stripped)
        logger.exception("Failed to parse translation JSON")
        return raw

