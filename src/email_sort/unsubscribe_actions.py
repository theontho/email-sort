import asyncio
import ipaddress
import platform
import random
import re
import smtplib
import socket
import subprocess
import time
from email.message import EmailMessage
from urllib.parse import parse_qs, unquote, urljoin, urlparse

import requests

from email_sort.config import get_config_dir, get_section_setting

PROOF_DIR = get_config_dir() / "unsubscribe_proofs"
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
