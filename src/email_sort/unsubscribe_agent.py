import asyncio
import ipaddress
import json
import platform
import random
import re
import smtplib
import socket
import subprocess
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime, timedelta
from email.message import EmailMessage
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

from email_sort.config import get_config_dir, get_section_setting
from email_sort.db import EMAIL_TABLE, get_db

PROOF_DIR = get_config_dir() / "unsubscribe_proofs"
MAX_ACTION_URLS_PER_METHOD = 3
CLICK_TEXT = (
    "confirm unsubscribe",
    "confirm & unsubscribe",
    "unsubscribe",
    "unsubscribe me",
    "yes, unsubscribe",
    "opt out",
    "opt-out",
    "remove",
    "remove me",
    "stop emails",
    "stop receiving",
)
NEGATIVE_CLICK_TEXT = (
    "undo",
    "resubscribe",
    "keep me subscribed",
    "stay subscribed",
    "cancel",
    "never mind",
)
SUCCESS_TEXT = (
    "you've unsubscribed",
    "you have unsubscribed",
    "you have been unsubscribed",
    "unsubscribed successfully",
    "successfully unsubscribed",
    "you are unsubscribed",
    "you are now unsubscribed",
    "removed from our mailing list",
    "removed from this mailing list",
    "you have been removed",
    "you'll no longer receive",
    "you will no longer receive",
    "you won't receive",
    "no longer receive these emails",
    "you are opted out",
    "you have opted out",
    "successfully opted out",
    "preferences updated",
    "preferences have been updated",
)
ALLOWED_SCHEMES = {"https"}
FOCUS_RESTORE_TIMEOUT_SECONDS = 2
OSASCRIPT = "/usr/bin/osascript"
BROWSER_LAUNCH_ARGS = ["--no-first-run", "--no-default-browser-check"]
BROWSER_GOTO_TIMEOUT_MS = 45000
BROWSER_IDLE_TIMEOUT_MS = 8000
BROWSER_BODY_TIMEOUT_MS = 5000
BROWSER_CLICK_TIMEOUT_MS = 5000
BROWSER_CONTROL_SCAN_LIMIT = 100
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


def _ensure_unsubscribe_request_table(cursor) -> None:
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS unsubscribe_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            candidate_key TEXT NOT NULL,
            sender TEXT NOT NULL,
            sender_domain TEXT,
            status TEXT NOT NULL,
            method TEXT,
            url TEXT,
            error_message TEXT,
            logs TEXT,
            result_json TEXT,
            attempted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_candidate_key
        ON unsubscribe_requests(candidate_key, updated_at)
        """
    )
    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_sender
        ON unsubscribe_requests(sender, updated_at)
        """
    )


def _commit_connection(conn, cursor) -> None:
    commit = getattr(conn, "commit", None)
    if callable(commit):
        commit()
        return
    cursor.connection.commit()


def _latest_unsubscribe_requests(cursor) -> dict[str, dict]:
    _ensure_unsubscribe_request_table(cursor)
    cursor.execute(
        """
        SELECT r.*
        FROM unsubscribe_requests r
        JOIN (
            SELECT candidate_key, MAX(id) AS id
            FROM unsubscribe_requests
            GROUP BY candidate_key
        ) latest
          ON latest.candidate_key = r.candidate_key
         AND latest.id = r.id
        """
    )
    return {row["candidate_key"]: dict(row) for row in cursor.fetchall()}


def _apply_unsubscribe_request(candidate: dict, prior_request: dict | None) -> dict:
    candidate.setdefault("base_status", candidate.get("status") or "review")
    candidate.setdefault("base_selected", bool(candidate.get("selected")))
    candidate.setdefault("base_reason", candidate.get("reason") or "")
    candidate["status"] = candidate["base_status"]
    candidate["selected"] = candidate["base_selected"]
    candidate["reason"] = candidate["base_reason"]
    candidate["unsubscribe_request"] = prior_request
    if not prior_request:
        return candidate
    candidate["selected"] = False
    request_status = prior_request.get("status") or "unknown"
    if request_status == "success":
        candidate["status"] = "unsubscribed"
        candidate["reason"] = (
            f"unsubscribe already succeeded via {prior_request.get('method') or 'unknown'}"
        )
    elif request_status == "kept":
        candidate["status"] = "kept"
        candidate["reason"] = "marked keep; do not unsubscribe"
    else:
        candidate["status"] = "attempted-failed"
        candidate["reason"] = (
            prior_request.get("error_message") or "unsubscribe was already attempted"
        )
    return candidate


def apply_unsubscribe_request_history(
    candidates: list[dict],
    request_history: dict[str, dict] | None = None,
) -> list[dict]:
    if request_history is None:
        conn = get_db()
        try:
            cursor = conn.cursor()
            request_history = _latest_unsubscribe_requests(cursor)
            _commit_connection(conn, cursor)
        finally:
            conn.close()
    for candidate in candidates:
        _apply_unsubscribe_request(candidate, request_history.get(candidate.get("key", "")))
    return candidates


def record_unsubscribe_request(
    candidate: dict, result: dict, logs: list[str] | None = None
) -> None:
    sender = candidate.get("sender") or result.get("sender") or ""
    sender_domain = candidate.get("sender_domain") or ""
    candidate_key = candidate.get("key") or _candidate_key(sender, sender_domain)
    conn = get_db()
    try:
        cursor = conn.cursor()
        _ensure_unsubscribe_request_table(cursor)
        cursor.execute(
            """
            INSERT INTO unsubscribe_requests (
                candidate_key, sender, sender_domain, status, method, url,
                error_message, logs, result_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            """,
            (
                candidate_key,
                sender,
                sender_domain,
                result.get("status") or "unknown",
                result.get("method"),
                result.get("url"),
                result.get("error"),
                json.dumps(logs or []),
                json.dumps(result, sort_keys=True),
            ),
        )
        _commit_connection(conn, cursor)
    finally:
        conn.close()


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


def _is_unsubscribe_click_text(text: str) -> bool:
    normalized = re.sub(r"\s+", " ", text).strip().lower()
    if not normalized:
        return False
    if any(term in normalized for term in NEGATIVE_CLICK_TEXT):
        return False
    return any(term in normalized for term in CLICK_TEXT)


def _has_unsubscribe_success_text(text: str) -> bool:
    normalized = re.sub(r"\s+", " ", text).strip().lower()
    return any(term in normalized for term in SUCCESS_TEXT)


def _frontmost_app_name() -> str | None:
    if platform.system() != "Darwin":
        return None
    try:
        result = subprocess.run(  # noqa: S603 - no shell; fixed local AppleScript query.
            [
                OSASCRIPT,
                "-e",
                'tell application "System Events" to get name of first application process whose frontmost is true',
            ],
            capture_output=True,
            check=False,
            text=True,
            timeout=FOCUS_RESTORE_TIMEOUT_SECONDS,
        )
    except OSError, subprocess.SubprocessError:
        return None
    app_name = result.stdout.strip()
    return app_name or None


def _restore_focus(app_name: str | None) -> None:
    if not app_name or platform.system() != "Darwin":
        return
    escaped_app_name = app_name.replace("\\", "\\\\").replace('"', '\\"')
    try:
        subprocess.run(  # noqa: S603 - no shell; app name comes from local System Events.
            [OSASCRIPT, "-e", f'tell application "{escaped_app_name}" to activate'],
            capture_output=True,
            check=False,
            text=True,
            timeout=FOCUS_RESTORE_TIMEOUT_SECONDS,
        )
    except OSError, subprocess.SubprocessError:
        pass


def _is_safe_url(url: str) -> tuple[bool, str | None]:
    try:
        parsed = urlparse(url)
        hostname = parsed.hostname
    except ValueError as exc:
        return False, f"invalid URL: {exc}"
    if parsed.scheme.lower() not in ALLOWED_SCHEMES:
        return False, "only https URLs are allowed"
    if not hostname:
        return False, "missing hostname"
    try:
        addresses = socket.getaddrinfo(hostname, None)
    except socket.gaierror as exc:
        return False, f"DNS lookup failed: {exc}"
    for family, _, _, _, sockaddr in addresses:
        if family not in {socket.AF_INET, socket.AF_INET6}:
            continue
        ip = ipaddress.ip_address(sockaddr[0])
        if not ip.is_global or ip.is_multicast:
            return False, f"blocked non-global address {ip}"
    return True, None


def _rate_limits() -> tuple[int, int]:
    return (
        int(get_section_setting("unsubscribe", "max_per_hour", 1_000_000)),
        int(get_section_setting("unsubscribe", "max_per_day", 1_000_000)),
    )


def _check_rate_limit(cursor) -> tuple[bool, str | None]:
    max_hour, max_day = _rate_limits()
    hour_ago = (datetime.now() - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    day_ago = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    cursor.execute("SELECT COUNT(*) FROM unsubscribe_log WHERE attempted_at >= ?", (hour_ago,))
    hour_count = cursor.fetchone()[0]
    cursor.execute("SELECT COUNT(*) FROM unsubscribe_log WHERE attempted_at >= ?", (day_ago,))
    day_count = cursor.fetchone()[0]
    if hour_count >= max_hour:
        return False, f"local hourly safety limit reached ({hour_count}/{max_hour})"
    if day_count >= max_day:
        return False, f"local daily safety limit reached ({day_count}/{max_day})"
    return True, None


def _log(sender, url, method, status, screenshot_path=None, error_message=None) -> None:
    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            INSERT INTO unsubscribe_log (sender, url, method, status, screenshot_path, error_message)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (sender, url, method, status, screenshot_path, error_message),
        )
        _commit_connection(conn, cursor)
    finally:
        conn.close()


def _request_with_backoff(method: str, url: str, **kwargs) -> requests.Response:
    last_error: Exception | None = None
    kwargs.pop("allow_redirects", None)
    for attempt in range(4):
        try:
            current_method = method
            current_url = url
            current_kwargs = dict(kwargs)
            response = None
            for _ in range(10):
                response = requests.request(
                    current_method,
                    current_url,
                    timeout=20,
                    allow_redirects=False,
                    **current_kwargs,
                )
                if not response.is_redirect:
                    break
                location = response.headers.get("Location")
                if not location:
                    break
                current_url = urljoin(current_url, location)
                safe, reason = _is_safe_url(current_url)
                if not safe:
                    raise RuntimeError(f"unsafe redirect target: {reason}")
                if response.status_code == 303 or (
                    response.status_code in {301, 302}
                    and current_method.upper() not in {"GET", "HEAD"}
                ):
                    current_method = "GET"
                    current_kwargs = {
                        key: value
                        for key, value in current_kwargs.items()
                        if key not in {"data", "json"}
                    }
                    headers = dict(current_kwargs.get("headers") or {})
                    headers.pop("Content-Type", None)
                    headers.pop("content-type", None)
                    if headers:
                        current_kwargs["headers"] = headers
                    else:
                        current_kwargs.pop("headers", None)
            else:
                raise RuntimeError("too many redirects")
            if response is None:
                raise RuntimeError("request failed before receiving a response")
            if response.status_code not in {429, 500, 502, 503, 504}:
                return response
            last_error = RuntimeError(f"HTTP {response.status_code}")
        except requests.RequestException as exc:
            last_error = exc
        time.sleep((2**attempt) + random.random())
    raise RuntimeError(str(last_error))


def _rfc8058_post(url: str) -> tuple[bool, str | None]:
    safe, reason = _is_safe_url(url)
    if not safe:
        return False, reason
    try:
        response = _request_with_backoff(
            "POST",
            url,
            data="List-Unsubscribe=One-Click",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        return response.status_code < 300, f"HTTP {response.status_code}"
    except Exception as exc:
        return False, str(exc)


def _http_get(url: str) -> tuple[bool, str | None]:
    safe, reason = _is_safe_url(url)
    if not safe:
        return False, reason
    try:
        response = _request_with_backoff("GET", url, allow_redirects=True)
        return response.status_code < 400, f"HTTP {response.status_code}"
    except Exception as exc:
        return False, str(exc)


def _mailto(mailto: str) -> tuple[bool, str | None]:
    smtp_host = get_section_setting("smtp", "host")
    smtp_username = get_section_setting("smtp", "username")
    smtp_password = get_section_setting("smtp", "password")
    if not smtp_host or not smtp_username or not smtp_password:
        return False, "mailto fallback requires [smtp] host, username, password"
    try:
        parsed = urlparse(mailto)
        recipient = unquote(parsed.path)
        query = parse_qs(parsed.query)
        message = EmailMessage()
        message["From"] = smtp_username
        message["To"] = recipient
        message["Subject"] = query.get("subject", ["Unsubscribe"])[0]
        message.set_content(
            query.get("body", ["Please unsubscribe this address from future mailings."])[0]
        )
        with smtplib.SMTP_SSL(
            smtp_host,
            int(get_section_setting("smtp", "port", 465)),
            timeout=20,
        ) as smtp:
            smtp.login(smtp_username, smtp_password)
            smtp.send_message(message)
        return True, None
    except Exception as exc:
        return False, str(exc)


def _browser_launch_error_message(errors: list[tuple[str, str]]) -> str:
    details = "; ".join(f"{label}: {message.splitlines()[0]}" for label, message in errors)
    install_hint = (
        "Playwright browser executable unavailable; install it with "
        "`uv run playwright install chromium` or install Google Chrome."
    )
    return f"{install_hint} Tried bundled Chromium and installed browser channels. {details}"


async def _launch_browser(playwright, headless: bool, slow_mo_ms: int):
    base_options = {
        "headless": headless,
        "slow_mo": slow_mo_ms,
        "args": BROWSER_LAUNCH_ARGS,
    }
    launch_attempts = [
        ("bundled Chromium", {}),
        ("installed Chrome", {"channel": "chrome"}),
        ("installed Microsoft Edge", {"channel": "msedge"}),
    ]
    errors: list[tuple[str, str]] = []
    for label, extra_options in launch_attempts:
        try:
            return await playwright.chromium.launch(**base_options, **extra_options)
        except Exception as exc:
            errors.append((label, str(exc)))
    raise RuntimeError(_browser_launch_error_message(errors))


async def _safe_page_text(page) -> str:
    try:
        return await page.locator("body").inner_text(timeout=BROWSER_BODY_TIMEOUT_MS)
    except Exception:
        return ""


async def _control_text(element) -> str:
    pieces = []
    for attribute in ("value", "aria-label", "title", "alt"):
        try:
            value = await element.get_attribute(attribute)
        except Exception:
            value = None
        if value:
            pieces.append(value)
    try:
        text = await element.inner_text(timeout=1000)
    except Exception:
        text = ""
    if text:
        pieces.append(text)
    return " ".join(pieces)


async def _click_element_if_ready(element) -> bool:
    try:
        if not await element.is_visible():
            return False
        if not await element.is_enabled():
            return False
        await element.click(timeout=BROWSER_CLICK_TIMEOUT_MS)
        return True
    except Exception:
        return False


async def _click_first_unsubscribe_control(page) -> bool:
    selectors = ("button", "input[type=submit]", "input[type=button]", "a", "[role=button]")
    scanned = 0
    for selector in selectors:
        for element in await page.query_selector_all(selector):
            scanned += 1
            if scanned > BROWSER_CONTROL_SCAN_LIMIT:
                return False
            if not _is_unsubscribe_click_text(await _control_text(element)):
                continue
            if await _click_element_if_ready(element):
                return True

    for form in await page.query_selector_all("form"):
        try:
            form_text = await form.inner_text(timeout=1000)
        except Exception:
            form_text = ""
        if not _is_unsubscribe_click_text(form_text):
            continue
        for element in await form.query_selector_all(
            "button, input[type=submit], input[type=button]"
        ):
            text = await _control_text(element)
            if text and any(term in text.lower() for term in NEGATIVE_CLICK_TEXT):
                continue
            if await _click_element_if_ready(element):
                return True
    return False


async def browser_unsubscribe(
    url: str,
    sender_domain: str,
    headless: bool = True,
    slow_mo_ms: int = 0,
) -> tuple[bool, str | None, str | None]:
    safe, reason = _is_safe_url(url)
    if not safe:
        return False, reason, None
    try:
        from playwright.async_api import async_playwright
    except Exception as exc:
        return False, f"Playwright unavailable: {exc}", None

    PROOF_DIR.mkdir(parents=True, exist_ok=True)
    safe_domain = re.sub(r"[^A-Za-z0-9_.-]", "_", sender_domain or "unknown")
    screenshot_path = PROOF_DIR / f"{safe_domain}_{int(time.time())}.png"
    browser = None
    context = None
    frontmost_app = _frontmost_app_name() if not headless else None
    try:
        async with async_playwright() as playwright:
            browser = await _launch_browser(playwright, headless, slow_mo_ms)
            _restore_focus(frontmost_app)
            context = await browser.new_context(service_workers="block")

            async def route_safe_requests(route):
                safe_request, _ = _is_safe_url(route.request.url)
                if not safe_request:
                    await route.abort("blockedbyclient")
                    return
                await route.continue_()

            await context.route("**/*", route_safe_requests)
            page = await context.new_page()

            def close_popup(popup):
                if popup == page or popup.is_closed():
                    return
                asyncio.create_task(popup.close())

            context.on("page", close_popup)
            await page.goto(url, wait_until="domcontentloaded", timeout=BROWSER_GOTO_TIMEOUT_MS)
            safe, reason = _is_safe_url(page.url)
            if not safe:
                return False, f"unsafe redirect target: {reason}", None
            _restore_focus(frontmost_app)
            try:
                await page.wait_for_load_state("networkidle", timeout=BROWSER_IDLE_TIMEOUT_MS)
            except Exception:
                pass
            body_text = await _safe_page_text(page)
            if _has_unsubscribe_success_text(body_text):
                await page.screenshot(path=str(screenshot_path), full_page=True)
                return True, "already showed unsubscribe success", str(screenshot_path)
            clicked = False
            for _ in range(2):
                if not await _click_first_unsubscribe_control(page):
                    break
                _restore_focus(frontmost_app)
                clicked = True
                try:
                    await page.wait_for_load_state("networkidle", timeout=BROWSER_IDLE_TIMEOUT_MS)
                except Exception:
                    pass
                body_text = await _safe_page_text(page)
                if _has_unsubscribe_success_text(body_text):
                    await page.screenshot(path=str(screenshot_path), full_page=True)
                    return True, "unsubscribe success text found", str(screenshot_path)
            await page.screenshot(path=str(screenshot_path), full_page=True)
        if clicked:
            return True, "clicked unsubscribe control; success text not found", str(screenshot_path)
        return False, "no confirmation element found", str(screenshot_path)
    except Exception as exc:
        return False, str(exc), None
    finally:
        if context is not None:
            try:
                await context.close()
            except Exception:
                pass
        if browser is not None:
            try:
                await browser.close()
            except Exception:
                pass


def unsubscribe_candidates(
    limit: int | None = None,
    include_review: bool = False,
    row_limit: int | None = None,
    progress_callback: Callable[[str, int, int, str], None] | None = None,
) -> list[dict]:
    conn = get_db()
    try:
        cursor = conn.cursor()
        request_history = _latest_unsubscribe_requests(cursor)
        _commit_connection(conn, cursor)
        candidates: list[dict] = []
        query = f"""
            SELECT id, source, provider_id, message_id, sender, sender_domain, subject, date, snippet,
                   summary,
                   list_unsubscribe, list_unsubscribe_post, body_unsubscribe_links,
                   COALESCE(
                       CASE WHEN rule_source = 'manual-correction' THEN rule_category END,
                       category,
                       rule_category,
                       heuristic_category
                   ) AS category,
                   COALESCE(
                       CASE WHEN rule_source = 'manual-correction' THEN rule_action END,
                       action,
                       rule_action,
                       heuristic_action
                   ) AS action,
                   category AS llm_category, action AS llm_action,
                   rule_category, rule_action, rule_source,
                   heuristic_category, heuristic_action, is_digest,
                   language, mailbox_ids, keywords
            FROM {EMAIL_TABLE}
            WHERE sender IS NOT NULL AND sender != ''
              AND (list_unsubscribe IS NOT NULL OR body_unsubscribe_links IS NOT NULL)
              AND (dmarc_fail = 0 OR dmarc_arc_override = 1)
            ORDER BY date DESC, sender
        """
        params: list[int] = []
        if row_limit is not None:
            query += " LIMIT ?"
            params.append(int(row_limit))
        if progress_callback:
            progress_callback("query", 0, row_limit or 0, "Querying unsubscribe-linked emails")
        cursor.execute(query, params)
        rows = cursor.fetchall()
        if progress_callback:
            progress_callback("group", 0, len(rows), f"Grouping {len(rows)} email rows by sender")
        grouped: dict[str, list[dict]] = defaultdict(list)
        for index, row in enumerate(rows, start=1):
            row_dict = dict(row)
            if not _message_unsubscribe_signal(row_dict):
                if progress_callback and (index == len(rows) or index % 100 == 0):
                    progress_callback("group", index, len(rows), "Grouping email rows by sender")
                continue
            sender = row_dict["sender"]
            if _safe_sender(sender):
                if progress_callback and (index == len(rows) or index % 100 == 0):
                    progress_callback("group", index, len(rows), "Grouping email rows by sender")
                continue
            grouped[_candidate_key(sender, row_dict.get("sender_domain"))].append(row_dict)
            if progress_callback and (index == len(rows) or index % 100 == 0):
                progress_callback("group", index, len(rows), "Grouping email rows by sender")
        grouped_items = list(grouped.items())
        if progress_callback:
            progress_callback(
                "score",
                0,
                len(grouped_items),
                f"Scoring {len(grouped_items)} sender candidates",
            )
        for index, (key, rows) in enumerate(grouped_items, start=1):
            rows.sort(key=lambda item: item.get("date") or "", reverse=True)
            status, selected, reason = _candidate_recommendation(rows)
            representative = next((row for row in rows if _message_is_unwanted(row)), rows[0])
            categories = sorted(
                {_effective_category(row) for row in rows if _effective_category(row)}
            )
            actions = sorted({_effective_action(row) for row in rows if _effective_action(row)})
            sources = sorted(
                {str(row.get("source") or "").lower() for row in rows if row.get("source")}
            )
            rfc8058_post_urls = []
            list_http_urls = []
            list_mailtos = []
            body_unsubscribe_urls = []
            for row in rows:
                http_urls, mailtos = _extract_urls(row.get("list_unsubscribe"))
                if "List-Unsubscribe=One-Click" in (row.get("list_unsubscribe_post") or ""):
                    rfc8058_post_urls.extend(http_urls)
                list_http_urls.extend(http_urls)
                list_mailtos.extend(mailtos)
                body_unsubscribe_urls.extend(
                    _parse_body_unsubscribe_urls(row.get("body_unsubscribe_links"))
                )
            candidate = {
                "key": key,
                "sender": representative["sender"],
                "sender_domain": representative["sender_domain"],
                "source": representative.get("source") or "",
                "sources": ", ".join(sources),
                "list_unsubscribe": representative["list_unsubscribe"],
                "list_unsubscribe_post": representative["list_unsubscribe_post"],
                "body_unsubscribe_links": representative["body_unsubscribe_links"],
                "rfc8058_post_urls": _unique(rfc8058_post_urls),
                "list_http_urls": _unique(list_http_urls),
                "list_mailtos": _unique(list_mailtos),
                "body_unsubscribe_urls": _unique(body_unsubscribe_urls),
                "category": _effective_category(representative),
                "action": _effective_action(representative),
                "categories": ", ".join(categories),
                "actions": ", ".join(actions),
                "is_digest": max(int(row["is_digest"] or 0) for row in rows),
                "status": status,
                "selected": selected,
                "reason": reason,
                "base_status": status,
                "base_selected": selected,
                "base_reason": reason,
                "unsubscribe_request": None,
                "message_count": len(rows),
                "unwanted_count": sum(1 for row in rows if _message_is_unwanted(row)),
                "protected_count": sum(1 for row in rows if _message_is_protected(row)),
                "spam_folder_count": sum(1 for row in rows if _message_in_spam_folder(row)),
                "non_english_count": sum(
                    1 for row in rows if _message_language(row) not in {"", "en"}
                ),
                "languages": ", ".join(
                    sorted({_message_language(row) or "unknown" for row in rows})
                ),
                "latest_date": rows[0].get("date") or "",
                "latest_subject": rows[0].get("subject") or "",
                "latest_message_id": rows[0].get("message_id") or rows[0].get("provider_id") or "",
                "examples": rows[:5],
            }
            _apply_unsubscribe_request(candidate, request_history.get(key))
            if not include_review and candidate["status"] != "recommended":
                if progress_callback and (index == len(grouped_items) or index % 25 == 0):
                    progress_callback("score", index, len(grouped_items), "Scoring senders")
                continue
            candidates.append(candidate)
            if progress_callback and (index == len(grouped_items) or index % 25 == 0):
                progress_callback("score", index, len(grouped_items), "Scoring senders")
        candidates.sort(
            key=lambda item: (
                1 if item["status"] == "recommended" else 0,
                1 if item["status"] == "review" else 0,
                0 if item["status"] in {"spam-folder", "non-english"} else 1,
                item["unwanted_count"],
                item["latest_date"],
            ),
            reverse=True,
        )
        return candidates[:limit] if limit else candidates
    finally:
        conn.close()


async def process_candidate(
    candidate: dict,
    browser_headless: bool = True,
    browser_slow_mo_ms: int = 0,
    action_cache: dict[tuple[str, str], dict] | None = None,
) -> dict:
    sender = candidate["sender"]
    http_urls = list(candidate.get("list_http_urls") or [])
    mailtos = list(candidate.get("list_mailtos") or [])
    body_urls = list(candidate.get("body_unsubscribe_urls") or [])
    rfc8058_urls = list(candidate.get("rfc8058_post_urls") or [])
    if not http_urls and not mailtos:
        http_urls, mailtos = _extract_urls(candidate.get("list_unsubscribe"))
    if not rfc8058_urls and "List-Unsubscribe=One-Click" in (
        candidate.get("list_unsubscribe_post") or ""
    ):
        rfc8058_urls = list(http_urls)
    if not body_urls and candidate.get("body_unsubscribe_links"):
        try:
            body_urls = json.loads(candidate["body_unsubscribe_links"])
        except TypeError, json.JSONDecodeError:
            body_urls = []
    rfc8058_urls = _unique(rfc8058_urls)
    http_urls = _unique(http_urls)
    browser_urls = _unique([*http_urls, *(url for url in body_urls if str(url).startswith("http"))])
    mailtos = _unique(mailtos)
    attempts: list[tuple[str, str]] = []
    attempts.extend(("rfc8058_post", url) for url in _representative_urls(rfc8058_urls))
    attempts.extend(("http_get", url) for url in _representative_urls(http_urls))
    attempts.extend(("browser_agent", url) for url in _representative_urls(browser_urls))
    attempts.extend(("mailto", mailto) for mailto in _representative_urls(mailtos))
    attempts = _dedupe_attempts(attempts)

    errors = []
    attempt_results = []
    for method, url in attempts:
        cache_key = (method, url)
        cached_result = action_cache.get(cache_key) if action_cache is not None else None
        if cached_result is not None:
            success = cached_result["status"] == "success"
            message = cached_result.get("message")
            attempt_results.append(
                {
                    "method": method,
                    "url": url,
                    "status": cached_result["status"],
                    "message": message,
                    "cached": True,
                }
            )
            if method == "rfc8058_post":
                if success:
                    return {
                        "sender": sender,
                        "status": "success",
                        "method": "rfc8058_post",
                        "url": url,
                        "urls": [url],
                        "attempts": attempt_results,
                        "cached": True,
                    }
                errors.append(f"{method} {url}: cached {message}")
                continue
            if success:
                return {
                    "sender": sender,
                    "status": "success",
                    "method": method,
                    "url": url,
                    "attempts": attempt_results,
                    "cached": True,
                }
            errors.append(f"{method} {url}: cached {message}")
            continue
        conn = get_db()
        try:
            ok, reason = _check_rate_limit(conn.cursor())
        finally:
            conn.close()
        if not ok:
            return {
                "sender": sender,
                "status": "rate_limited",
                "error": reason,
                "attempts": attempt_results,
            }
        screenshot_path = None
        if method == "rfc8058_post":
            success, message = _rfc8058_post(url)
        elif method == "http_get":
            success, message = _http_get(url)
        elif method == "browser_agent":
            success, message, screenshot_path = await browser_unsubscribe(
                url,
                candidate.get("sender_domain") or "",
                headless=browser_headless,
                slow_mo_ms=browser_slow_mo_ms,
            )
        else:
            success, message = _mailto(url)
        _log(sender, url, method, "success" if success else "failed", screenshot_path, message)
        if action_cache is not None:
            action_cache[cache_key] = {
                "status": "success" if success else "failed",
                "message": message,
                "screenshot_path": screenshot_path,
            }
        attempt_results.append(
            {
                "method": method,
                "url": url,
                "status": "success" if success else "failed",
                "message": message,
            }
        )
        if method == "rfc8058_post":
            if success:
                return {
                    "sender": sender,
                    "status": "success",
                    "method": "rfc8058_post",
                    "url": url,
                    "urls": [url],
                    "attempts": attempt_results,
                }
            errors.append(f"{method} {url}: {message}")
            continue
        if success:
            return {
                "sender": sender,
                "status": "success",
                "method": method,
                "url": url,
                "attempts": attempt_results,
            }
        errors.append(f"{method} {url}: {message}")
    if not attempts:
        _log(sender, "", "browser_agent", "needs_review", None, "no unsubscribe target found")
    return {
        "sender": sender,
        "status": "failed",
        "error": "; ".join(errors) or "no unsubscribe target found",
        "attempts": attempt_results,
    }


async def process_unsubscribe_list(
    dry_run: bool = True,
    execute: bool = False,
    yes: bool = False,
    candidate_keys: set[str] | None = None,
    include_review: bool = False,
) -> dict:
    candidates = unsubscribe_candidates(include_review=include_review)
    if candidate_keys is not None:
        candidates = [
            candidate for candidate in candidates if candidate.get("key") in candidate_keys
        ]
    if dry_run or not execute:
        return {"dry_run": True, "total_found": len(candidates), "sample": candidates[:20]}
    if not yes:
        print(f"About to attempt unsubscribe for {len(candidates)} senders.")
        answer = input("Continue? [y/N] ").strip().lower()
        if answer not in {"y", "yes"}:
            return {"cancelled": True, "total_found": len(candidates)}
    results = []
    for candidate in candidates:
        result = await process_candidate(candidate)
        if result.get("status") == "rate_limited":
            results.append(result)
            break
        record_unsubscribe_request(candidate, result)
        results.append(result)
    return {
        "attempted": len(results),
        "successful": [result for result in results if result["status"] == "success"],
        "failed": [result for result in results if result["status"] != "success"],
    }


if __name__ == "__main__":
    asyncio.run(process_unsubscribe_list(dry_run=True))
