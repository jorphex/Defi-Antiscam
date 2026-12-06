"""Text-only screening shared by Discord and Telegram."""

import logging
import re
from urllib.parse import urlsplit

from unidecode import unidecode

logger = logging.getLogger(__name__)


def _remember_excerpt(evidence, label, text, start, end):
    if evidence is None or label in evidence:
        return
    before = text[max(0, start - 48):start]
    match = text[start:end]
    if len(match) > 200:
        match = f"{match[:96]} … {match[-96:]}"
    evidence[label] = (before + match + text[end:end + 48]).strip()


def test_text_against_regex(text_to_check: str, regex_patterns: list[str], regex_source_label: str | None = None,
                            *, evidence: dict[str, str] | None = None) -> list[str]:
    """
    Tests a given string against a list of regex patterns.
    Returns a list of the patterns that matched.
    """
    if not text_to_check or not regex_patterns:
        return []

    triggered_patterns = []

    for index, pattern in enumerate(regex_patterns, start=1):
        try:
            if match := re.search(pattern, text_to_check):
                label = f"{regex_source_label} regex #{index}: {pattern}" if regex_source_label else f"Regex #{index}: {pattern}"
                triggered_patterns.append(label)
                _remember_excerpt(evidence, label, text_to_check, *match.span())
        except re.error as e:
            logger.warning(f"Invalid regex pattern encountered during test: '{pattern}' - {e}")

    return triggered_patterns

URL_TRAILING = ".,!?;:)]}"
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
        url = token.rstrip(URL_TRAILING)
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


def has_text_rules(ruleset: dict) -> bool:
    return any(ruleset.get(key) for key in ("substring", "simple_keywords", "smart", "regex_patterns", "url_regex_patterns"))


def check_text_for_keywords(text_to_check: str, ruleset: dict, regex_source_label: str | None = None,
                            *, evidence: dict[str, str] | None = None) -> list[str]:
    """
    Checks a given string against a specific ruleset, correctly handling
    both "smart" (whole word) and "substring" (simple) keyword checks.
    """
    if not text_to_check or not ruleset:
        return []

    substring_keywords = ruleset.get("substring", []) + ruleset.get("simple_keywords", [])
    smart_keywords = ruleset.get("smart", [])
    regex_patterns = ruleset.get("regex_patterns", [])
    if not (substring_keywords or smart_keywords or regex_patterns):
        return []

    text_to_check = exclude_trusted_urls(text_to_check, ruleset.get("whitelisted_domains_regex", []))
    triggered = []
    if substring_keywords or smart_keywords:
        normalized_source = unidecode(text_to_check)
        normalized_text = normalized_source.lower()
        for keyword in substring_keywords:
            lowered = keyword.lower()
            start = normalized_text.find(lowered)
            if start >= 0:
                triggered.append(keyword)
                _remember_excerpt(evidence, keyword, normalized_source, start, start + len(lowered))
        for keyword in smart_keywords:
            pattern = r'\b' + re.escape(keyword.lower()) + r'\b'
            if match := re.search(pattern, normalized_text):
                triggered.append(keyword)
                _remember_excerpt(evidence, keyword, normalized_source, *match.span())

    triggered.extend(test_text_against_regex(
        text_to_check, regex_patterns, regex_source_label, evidence=evidence,
    ))

    return list(dict.fromkeys(triggered))
