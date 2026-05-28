"""Language detection with Vietnamese heuristic fallback."""

import logging

logger = logging.getLogger("language")

_VI_CHARS = set("ăâđêôơưáàảãạắằẳẵặấầẩẫậéèẻẽẹếềểễệíìỉĩịóòỏõọốồổỗộớờởỡợúùủũụứừửữựýỳỷỹỵ")


def detect_language(text: str) -> str:
    """Return ISO language code. Falls back to 'vi' heuristic if langdetect unavailable."""
    if not text:
        return "unknown"

    try:
        from langdetect import detect
        return detect(text)
    except Exception:
        lowered = text.lower()
        if any(ch in lowered for ch in _VI_CHARS):
            return "vi"
        return "unknown"
