"""Vietnamese translation via Ollama."""

import json
import logging
import os
import re
from typing import Optional

import ollama

logger = logging.getLogger("translation")

TRANSLATION_MODEL = os.getenv("TRANSLATION_MODEL", "llama3.2:3b")

PROMPT = """\
Translate the following text to Vietnamese.
Return ONLY valid JSON: {{"translation": "..."}}

Text:
{text}"""


def _strip_markdown_fence(text: str) -> str:
    if not text:
        return text
    stripped = re.sub(r"^```[a-zA-Z]*\s*", "", text.strip())
    stripped = re.sub(r"\s*```$", "", stripped)
    return stripped.strip()


def translate_to_vi(text: str, *, model: Optional[str] = None) -> str:
    """Translate text to Vietnamese. Returns original text on failure."""
    if not text:
        return ""

    model_name = model or TRANSLATION_MODEL
    timeout_s = float(os.getenv("TRANSLATION_TIMEOUT_S", "120"))

    try:
        try:
            response = ollama.chat(
                model=model_name,
                messages=[{"role": "user", "content": PROMPT.format(text=text)}],
                options={"timeout": int(timeout_s * 1000)},
            )
        except TypeError:
            response = ollama.chat(
                model=model_name,
                messages=[{"role": "user", "content": PROMPT.format(text=text)}],
            )

        raw = response["message"]["content"].strip()
        data = json.loads(_strip_markdown_fence(raw))
        return str(data.get("translation") or "")

    except Exception:
        logger.exception("Translation failed — returning original text")
        return text
