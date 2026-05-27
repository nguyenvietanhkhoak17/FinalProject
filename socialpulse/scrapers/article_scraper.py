import re
import logging
from typing import Optional

import trafilatura


logger = logging.getLogger("article_scraper")


def fetch_article(url: str) -> Optional[str]:
    """Download the article page content as text/HTML."""
    if not url:
        return None
    try:
        downloaded = trafilatura.fetch_url(url)
        return downloaded
    except Exception:
        logger.exception("Failed to fetch article url=%s", url)
        return None


def clean_text(text: str) -> str:
    """Normalize whitespace and remove obvious HTML-ish artifacts."""
    if not text:
        return ""

    # Remove HTML tags if any remain
    text = re.sub(r"<[^>]+>", " ", text)

    # Normalize broken encodings / whitespace
    text = re.sub(r"\s+", " ", text).strip()
    return text


def extract_article(url: str) -> Optional[str]:
    """Extract clean main text from a URL using trafilatura."""
    if not url:
        return None

    downloaded = fetch_article(url)
    if not downloaded:
        return None

    try:
        text = trafilatura.extract(downloaded)
    except Exception:
        logger.exception("trafilatura.extract failed for url=%s", url)
        return None

    if not text:
        return None

    return clean_text(text)

