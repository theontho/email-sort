import asyncio
import json
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime, timedelta

from email_sort.config import get_section_setting
from email_sort.db import EMAIL_TABLE, get_db
from email_sort.unsubscribe_actions import (
    _browser_launch_error_message as _browser_launch_error_message,
)
from email_sort.unsubscribe_actions import (
    _has_unsubscribe_success_text as _has_unsubscribe_success_text,
)
from email_sort.unsubscribe_actions import (
    _http_get,
    _mailto,
    _rfc8058_post,
    browser_unsubscribe,
)
from email_sort.unsubscribe_actions import (
    _is_safe_url as _is_safe_url,
)
from email_sort.unsubscribe_actions import (
    _is_unsubscribe_click_text as _is_unsubscribe_click_text,
)
from email_sort.unsubscribe_scoring import (
    _candidate_key,
    _candidate_recommendation,
    _dedupe_attempts,
    _effective_action,
    _effective_category,
    _extract_urls,
    _message_in_spam_folder,
    _message_is_protected,
    _message_is_unwanted,
    _message_language,
    _message_unsubscribe_signal,
    _parse_body_unsubscribe_urls,
    _representative_urls,
    _safe_sender,
    _unique,
)
from email_sort.unsubscribe_scoring import (
    extract_unsubscribe_urls_from_html as extract_unsubscribe_urls_from_html,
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
