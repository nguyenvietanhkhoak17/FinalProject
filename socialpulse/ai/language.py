from typing import Optional
import logging

logger = logging.getLogger("language")


def detect_language(text: str) -> str:
    """Detect language code.

    Uses langdetect if installed; falls back to 'vi' heuristic.
    """
    if not text:
        return "unknown"

    try:
        from langdetect import detect  # type: ignore

        lang = detect(text)
        # langdetect returns 'en', 'vi', etc.
        return lang
    except Exception:
        # Very small heuristic fallback
        lowered = text.lower()
        if any(ch in lowered for ch in ["ă", "â", "đ", "ê", "ô", "ơ", "ư", "á", "à", "ả", "ã", "ạ"]):
            return "vi"
        return "unknown"

