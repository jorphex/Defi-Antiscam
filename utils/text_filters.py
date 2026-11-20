"""Text-only screening shared by Discord and Telegram."""

import logging
import re
from urllib.parse import urlsplit

from unidecode import unidecode

logger = logging.getLogger(__name__)


def test_text_against_regex(text_to_check: str, regex_patterns: list[str], regex_source_label: str | None = None) -> list[str]:
    """
    Tests a given string against a list of regex patterns.
    Returns a list of the patterns that matched.
    """
    if not text_to_check or not regex_patterns:
        return []

    triggered_patterns = []

    for index, pattern in enumerate(regex_patterns, start=1):
        try:
            if re.search(pattern, text_to_check):
                if regex_source_label:
                    triggered_patterns.append(f"{regex_source_label} regex #{index}: {pattern}")
                else:
                    triggered_patterns.append(f"Regex #{index}: {pattern}")
        except re.error as e:
            logger.warning(f"Invalid regex pattern encountered during test: '{pattern}' - {e}")
            continue

    return triggered_patterns

URL_CANDIDATE = re.compile(
    r"(?i)(?<![\w@.\-])(?:https?://[^\s<>()\[\]{}\"'`]+|"
    r"(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,}"
    r"(?::[0-9]+)?(?:[/?#][^\s<>()\[\]{}\"'`]*)?)"
)


def exclude_trusted_urls(text: str, domain_patterns: list[str]) -> str:
    """Exempt complete trusted URL tokens, never other text or lookalike hosts."""
    if not domain_patterns:
        return text

    def replace(match):
        token = match.group(0)
        url = token.rstrip(".,!?;:)]}")
        if "\\" in url:
            return token
        try:
            parsed = urlsplit(url if "://" in url else "https://" + url)
            if parsed.username is not None or not parsed.hostname:
                return token
            host = parsed.hostname.lower().removeprefix("www.")
            for pattern in domain_patterns:
                try:
                    candidate = host + parsed.path if "/" in pattern else host
                    if re.fullmatch(pattern, candidate, re.IGNORECASE):
                        return " " + token[len(url):]
                except re.error:
                    logger.warning("Invalid trusted-domain regex: %s", pattern)
        except ValueError:
            pass
        return token

    return URL_CANDIDATE.sub(replace, text)


def check_text_for_keywords(text_to_check: str, ruleset: dict, regex_source_label: str | None = None) -> list[str]:
    """
    Checks a given string against a specific ruleset, correctly handling
    both "smart" (whole word) and "substring" (simple) keyword checks.
    """
    if not text_to_check or not ruleset:
        return []

    text_to_check = exclude_trusted_urls(text_to_check, ruleset.get("whitelisted_domains_regex", []))

    triggered = []
    normalized_text = unidecode(text_to_check).lower()

    # --- Substring/Simple Keywords (Aggressive Match) ---
    substring_keywords = ruleset.get("substring", []) + ruleset.get("simple_keywords", [])
    for keyword in substring_keywords:
        if keyword.lower() in normalized_text:
            triggered.append(keyword)

    # --- Smart/Whole Word Keywords (Precise Match) ---
    smart_keywords = ruleset.get("smart", [])
    for keyword in smart_keywords:
        pattern = r'\b' + re.escape(keyword.lower()) + r'\b'
        if re.search(pattern, normalized_text):
            triggered.append(keyword)

    # --- Regex Pattern Check (Against ORIGINAL Text) ---
    regex_patterns = ruleset.get("regex_patterns", [])
    if regex_patterns:
        matched_regex_patterns = test_text_against_regex(
            text_to_check,
            regex_patterns,
            regex_source_label=regex_source_label,
        )
        if matched_regex_patterns:
            triggered.extend(matched_regex_patterns)

    return list(dict.fromkeys(triggered))
