import json
import re

from bs4 import BeautifulSoup

from email_sort.config import get_section_setting

MAX_ACTION_URLS_PER_METHOD = 3
UNWANTED_CATEGORIES = {"Promotional", "Newsletter", "Spam"}
UNWANTED_ACTIONS = {"Promotional", "Newsletter"}
REVIEW_CATEGORIES = {"Social", "Shopping", "Tech", "Health", "Automated"}
PROTECTED_CATEGORIES = {"Security", "Shipping", "Finance", "Work", "Personal", "Travel", "Home"}
PROTECTED_ACTIONS = {"Authentication", "Mandatory", "Personal"}
TRANSACTIONAL_PATTERNS = (
    r"\b(order|purchase|shipment|delivery|delivered|tracking|return|refund)\b",
    r"\b(receipt|invoice|statement|payment|billing|charged|transaction)\b",
    r"\b(password|verification|security|login|sign[- ]?in|two[- ]?factor|2fa|mfa)\b",
    r"\b(reservation|appointment|ticket|subscription renewal|account update)\b",
)
MARKETING_PATTERNS = (
    r"\b(sale|deal|discount|promo|promotion|coupon|offer|save)\b",
    r"\b(new arrivals|recommended for you|shop now|limited time)\b",
    r"\b(newsletter|digest|roundup|unsubscribe|opt out)\b",
)
SPAM_FOLDER_PATTERNS = (
    r"\bspam\b",
    r"\bjunk\b",
    r"\bbulk[ _-]?mail\b",
    r"\$junk",
    r"\$spam",
)


def _extract_urls(list_unsubscribe: str | None) -> tuple[list[str], list[str]]:
    if not list_unsubscribe:
        return [], []
    values = re.findall(r"<([^>]+)>", list_unsubscribe) or re.split(r"\s*,\s*", list_unsubscribe)
    http_urls = [
        value.strip()
        for value in values
        if value.strip().lower().startswith(("http://", "https://"))
    ]
    mailtos = [value.strip() for value in values if value.strip().lower().startswith("mailto:")]
    return http_urls, mailtos


def extract_unsubscribe_urls_from_html(html: str | None) -> list[str]:
    if not html:
        return []
    urls: list[str] = []
    soup = BeautifulSoup(html, "html.parser")
    for anchor in soup.find_all("a", href=True):
        text = anchor.get_text(" ").lower()
        href = str(anchor["href"])
        if href.startswith("http") and (
            "unsubscribe" in href.lower() or "unsubscribe" in text or "opt out" in text
        ):
            urls.append(href)
    return urls[:5]


def _safe_sender(sender: str) -> bool:
    sender_lower = (sender or "").lower()
    configured = get_section_setting("unsubscribe", "safe_senders", [])
    patterns = [str(item).lower() for item in configured]
    return any(re.search(pattern, sender_lower) for pattern in patterns)


def _candidate_key(sender: str, sender_domain: str | None) -> str:
    return f"{(sender or '').lower()}|{(sender_domain or '').lower()}"


def _effective_category(row: dict) -> str:
    if row.get("rule_source") == "manual-correction" and row.get("rule_category"):
        return row["rule_category"]
    return row.get("category") or row.get("rule_category") or row.get("heuristic_category") or ""


def _effective_action(row: dict) -> str:
    if row.get("rule_source") == "manual-correction" and row.get("rule_action"):
        return row["rule_action"]
    return row.get("action") or row.get("rule_action") or row.get("heuristic_action") or ""


def _text_matches_any(text: str, patterns: tuple[str, ...]) -> bool:
    return any(re.search(pattern, text, re.I) for pattern in patterns)


def _message_unsubscribe_signal(row: dict) -> bool:
    http_urls, mailtos = _extract_urls(row.get("list_unsubscribe"))
    return bool(
        http_urls or mailtos or _parse_body_unsubscribe_urls(row.get("body_unsubscribe_links"))
    )


def _parse_body_unsubscribe_urls(value) -> list[str]:
    if not value:
        return []
    try:
        parsed = json.loads(value) if isinstance(value, str) else value
    except TypeError:
        return []
    except json.JSONDecodeError:
        return re.findall(r"https?://[^\s\"'<>),\]]+", value)
    return _collect_urls(parsed)


def _collect_urls(value) -> list[str]:
    if isinstance(value, str):
        return re.findall(r"https?://[^\s\"'<>),\]]+", value)
    if isinstance(value, list):
        return _unique(url for item in value for url in _collect_urls(item))
    if isinstance(value, dict):
        return _unique(url for item in value.values() for url in _collect_urls(item))
    return []


def _message_in_spam_folder(row: dict) -> bool:
    labels = "\n".join(
        str(row.get(field) or "") for field in ("provider_id", "mailbox_ids", "keywords")
    ).lower()
    return _text_matches_any(labels, SPAM_FOLDER_PATTERNS)


def _message_language(row: dict) -> str:
    return str(row.get("language") or "").strip().lower()


def _message_is_protected(row: dict) -> bool:
    category = _effective_category(row)
    action = _effective_action(row)
    subject = row.get("subject") or ""
    snippet = row.get("snippet") or ""
    text = f"{subject}\n{snippet}"
    if action in PROTECTED_ACTIONS or category in {"Security", "Shipping"}:
        return True
    if category in PROTECTED_CATEGORIES and action not in UNWANTED_ACTIONS:
        return True
    return _text_matches_any(text, TRANSACTIONAL_PATTERNS)


def _message_is_unwanted(row: dict) -> bool:
    category = _effective_category(row)
    action = _effective_action(row)
    subject = row.get("subject") or ""
    snippet = row.get("snippet") or ""
    text = f"{subject}\n{snippet}"
    if action in UNWANTED_ACTIONS or category in UNWANTED_CATEGORIES:
        return True
    if row.get("is_digest") and _message_unsubscribe_signal(row):
        return True
    if category in REVIEW_CATEGORIES and _text_matches_any(text, MARKETING_PATTERNS):
        return True
    return False


def _candidate_recommendation(rows: list[dict]) -> tuple[str, bool, str]:
    total = len(rows)
    unwanted = sum(1 for row in rows if _message_is_unwanted(row))
    protected = sum(1 for row in rows if _message_is_protected(row))
    spam_folder = sum(1 for row in rows if _message_in_spam_folder(row))
    non_english = sum(1 for row in rows if _message_language(row) not in {"", "en"})
    linked = sum(1 for row in rows if _message_unsubscribe_signal(row))
    link_ratio = linked / total if total else 0.0
    unwanted_ratio = unwanted / total if total else 0.0

    if non_english:
        return (
            "non-english",
            False,
            f"{non_english}/{total} message(s) are not English; handle separately",
        )
    if spam_folder:
        return (
            "spam-folder",
            False,
            f"{spam_folder}/{total} message(s) are already caught by spam/junk filters",
        )
    if protected:
        return (
            "review",
            False,
            f"mixed sender: {protected} transactional/account-like message(s) found",
        )
    if unwanted == 0:
        return "review", False, "unsubscribe link found but messages are not clearly marketing"
    if unwanted_ratio >= 0.8 and link_ratio >= 0.5:
        return "recommended", False, f"{unwanted}/{total} recent messages look promotional"
    if unwanted_ratio >= 0.5:
        return "review", False, f"{unwanted}/{total} messages look promotional; review first"
    return "review", False, "insufficient marketing-only evidence"


def _unique(values) -> list[str]:
    seen = set()
    unique = []
    for value in values:
        normalized = str(value or "").strip()
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        unique.append(normalized)
    return unique


def _representative_urls(values) -> list[str]:
    return _unique(values)[:MAX_ACTION_URLS_PER_METHOD]


def _dedupe_attempts(attempts: list[tuple[str, str]]) -> list[tuple[str, str]]:
    seen = set()
    deduped = []
    for method, url in attempts:
        key = (method, str(url).strip())
        if not key[1] or key in seen:
            continue
        seen.add(key)
        deduped.append(key)
    return deduped
