import asyncio

import pytest

from email_sort.db import EMAIL_TABLE, create_email_table
from email_sort.export import export_unsubscribe_list
from email_sort.unsubscribe_agent import _is_safe_url, unsubscribe_candidates


def test_unsafe_unsubscribe_urls_are_blocked():
    assert _is_safe_url("http://example.com/unsubscribe")[0] is False
    assert _is_safe_url("https://127.0.0.1/unsubscribe")[0] is False
    assert _is_safe_url("https://localhost/unsubscribe")[0] is False
    assert _is_safe_url("https://224.0.0.1/unsubscribe")[0] is False
    assert _is_safe_url("https://[ff02::1]/unsubscribe")[0] is False


def test_unsubscribe_candidates_use_effective_rule_category(sqlite_conn, monkeypatch):
    monkeypatch.setattr("email_sort.unsubscribe_agent._safe_sender", lambda sender: False)
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.execute(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, list_unsubscribe,
            rule_category, rule_action, rule_confidence, rule_source
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "test",
            "1",
            "bot@example.com",
            "example.com",
            "<https://example.com/unsub>",
            "Promotional",
            "Promotional",
            1.0,
            "sender-override",
        ),
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))

    candidates = unsubscribe_candidates()
    assert len(candidates) == 1
    assert candidates[0]["category"] == "Promotional"


def test_unsubscribe_candidates_do_not_preselect_mixed_transactional_sender(
    sqlite_conn, monkeypatch
):
    monkeypatch.setattr("email_sort.unsubscribe_agent._safe_sender", lambda sender: False)
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.executemany(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, subject, snippet,
            list_unsubscribe, category, action, confidence, classify_model,
            dmarc_fail, dmarc_arc_override
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "test",
                "promo",
                "store@example.com",
                "example.com",
                "20% off everything",
                "Limited time offer. Unsubscribe below.",
                "<https://example.com/unsub>",
                "Promotional",
                "Promotional",
                0.95,
                "model@test",
                0,
                0,
            ),
            (
                "test",
                "receipt",
                "store@example.com",
                "example.com",
                "Your order receipt",
                "Invoice and delivery details for your purchase.",
                "<https://example.com/unsub>",
                "Finance",
                "Informational",
                0.92,
                "model@test",
                0,
                0,
            ),
        ],
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))

    assert unsubscribe_candidates() == []
    candidates = unsubscribe_candidates(include_review=True)
    assert len(candidates) == 1
    assert candidates[0]["selected"] is False
    assert candidates[0]["status"] == "review"
    assert candidates[0]["protected_count"] == 1


def test_unsubscribe_candidates_recommend_marketing_only_sender_without_preselecting(
    sqlite_conn, monkeypatch
):
    monkeypatch.setattr("email_sort.unsubscribe_agent._safe_sender", lambda sender: False)
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.executemany(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, subject, snippet,
            list_unsubscribe, category, action, confidence, classify_model,
            dmarc_fail, dmarc_arc_override
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "test",
                "promo-1",
                "deals@example.com",
                "example.com",
                "Weekend sale",
                "Shop now and save.",
                "<https://example.com/unsub>",
                "Promotional",
                "Promotional",
                0.95,
                "model@test",
                0,
                0,
            ),
            (
                "test",
                "promo-2",
                "deals@example.com",
                "example.com",
                "New arrivals",
                "Recommended for you.",
                "<https://example.com/unsub>",
                "Newsletter",
                "Newsletter",
                0.9,
                "model@test",
                0,
                0,
            ),
        ],
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))

    candidates = unsubscribe_candidates()
    assert len(candidates) == 1
    assert candidates[0]["selected"] is False
    assert candidates[0]["status"] == "recommended"
    assert candidates[0]["unwanted_count"] == 2


def test_unsubscribe_candidates_mark_prior_success_unsubscribed(sqlite_conn, monkeypatch):
    from email_sort.unsubscribe_agent import record_unsubscribe_request

    monkeypatch.setattr("email_sort.unsubscribe_agent._safe_sender", lambda sender: False)
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.execute(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, subject, snippet,
            list_unsubscribe, category, action, confidence, classify_model,
            dmarc_fail, dmarc_arc_override
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "test",
            "promo-1",
            "deals@example.com",
            "example.com",
            "Weekend sale",
            "Shop now and save.",
            "<https://example.com/unsub>",
            "Promotional",
            "Promotional",
            0.95,
            "model@test",
            0,
            0,
        ),
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))
    record_unsubscribe_request(
        {
            "key": "deals@example.com|example.com",
            "sender": "deals@example.com",
            "sender_domain": "example.com",
        },
        {
            "sender": "deals@example.com",
            "status": "success",
            "method": "http_get",
            "url": "https://example.com/unsub",
        },
        ["Starting deals@example.com", "Success deals@example.com via http_get"],
    )

    assert unsubscribe_candidates() == []
    candidates = unsubscribe_candidates(include_review=True)
    assert len(candidates) == 1
    assert candidates[0]["status"] == "unsubscribed"
    assert candidates[0]["selected"] is False
    assert "already succeeded" in candidates[0]["reason"]
    assert candidates[0]["unsubscribe_request"]["method"] == "http_get"


def test_unsubscribe_candidates_keep_all_group_rfc8058_targets(sqlite_conn, monkeypatch):
    monkeypatch.setattr("email_sort.unsubscribe_agent._safe_sender", lambda sender: False)
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.executemany(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, subject, snippet,
            list_unsubscribe, list_unsubscribe_post, category, action,
            dmarc_fail, dmarc_arc_override
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "test",
                "promo-1",
                "deals@example.com",
                "example.com",
                "Weekly deals",
                "Shop now.",
                "<https://example.com/list-a/unsub>",
                "List-Unsubscribe=One-Click",
                "Promotional",
                "Promotional",
                0,
                0,
            ),
            (
                "test",
                "promo-2",
                "deals@example.com",
                "example.com",
                "Daily deals",
                "More offers.",
                "<https://example.com/list-b/unsub>",
                "List-Unsubscribe=One-Click",
                "Newsletter",
                "Newsletter",
                0,
                0,
            ),
        ],
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))

    candidates = unsubscribe_candidates()

    assert len(candidates) == 1
    assert candidates[0]["rfc8058_post_urls"] == [
        "https://example.com/list-a/unsub",
        "https://example.com/list-b/unsub",
    ]


def test_process_candidate_stops_after_first_group_rfc8058_success(sqlite_conn, monkeypatch):
    from email_sort.unsubscribe_agent import process_candidate

    calls = []

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))
    monkeypatch.setattr(
        "email_sort.unsubscribe_agent._check_rate_limit", lambda cursor: (True, None)
    )
    monkeypatch.setattr("email_sort.unsubscribe_agent._log", lambda *args, **kwargs: None)

    def fake_post(url):
        calls.append(url)
        return True, "ok"

    monkeypatch.setattr("email_sort.unsubscribe_agent._rfc8058_post", fake_post)

    result = asyncio.run(
        process_candidate(
            {
                "sender": "deals@example.com",
                "sender_domain": "example.com",
                "rfc8058_post_urls": [
                    "https://example.com/list-a/unsub",
                    "https://example.com/list-b/unsub",
                ],
                "list_http_urls": [
                    "https://example.com/list-a/unsub",
                    "https://example.com/list-b/unsub",
                ],
            }
        )
    )

    assert calls == ["https://example.com/list-a/unsub"]
    assert result["status"] == "success"
    assert result["method"] == "rfc8058_post"
    assert result["urls"] == calls


def test_browser_text_helpers_avoid_resubscribe_and_detect_success():
    from email_sort.unsubscribe_agent import (
        _browser_launch_error_message,
        _has_unsubscribe_success_text,
        _is_unsubscribe_click_text,
    )

    assert _is_unsubscribe_click_text("Confirm & Unsubscribe") is True
    assert _is_unsubscribe_click_text("Yes, unsubscribe me") is True
    assert _is_unsubscribe_click_text("Stop receiving these emails") is True
    assert _is_unsubscribe_click_text("Undo and Resubscribe") is False
    assert _is_unsubscribe_click_text("Keep me subscribed") is False
    assert _has_unsubscribe_success_text("You've unsubscribed successfully.") is True
    assert _has_unsubscribe_success_text("You have been removed from our mailing list.") is True
    assert _has_unsubscribe_success_text("Your preferences have been updated.") is True
    assert "playwright install chromium" in _browser_launch_error_message(
        [("bundled Chromium", "Executable doesn't exist")]
    )


def test_process_candidate_reuses_cached_action(sqlite_conn, monkeypatch):
    from email_sort.unsubscribe_agent import process_candidate

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    calls = []
    action_cache = {}
    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))
    monkeypatch.setattr(
        "email_sort.unsubscribe_agent._check_rate_limit", lambda cursor: (True, None)
    )
    monkeypatch.setattr("email_sort.unsubscribe_agent._log", lambda *args, **kwargs: None)

    def fake_post(url):
        calls.append(url)
        return True, "ok"

    monkeypatch.setattr("email_sort.unsubscribe_agent._rfc8058_post", fake_post)
    candidate = {
        "sender": "deals@example.com",
        "sender_domain": "example.com",
        "rfc8058_post_urls": ["https://example.com/unsub"],
    }

    first = asyncio.run(process_candidate(candidate, action_cache=action_cache))
    second = asyncio.run(process_candidate(candidate, action_cache=action_cache))

    assert first["status"] == "success"
    assert second["status"] == "success"
    assert second["cached"] is True
    assert calls == ["https://example.com/unsub"]


def test_process_candidate_returns_rate_limited_status(sqlite_conn, monkeypatch):
    from email_sort.unsubscribe_agent import process_candidate

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))
    monkeypatch.setattr(
        "email_sort.unsubscribe_agent._check_rate_limit",
        lambda cursor: (False, "local hourly safety limit reached (10/10)"),
    )
    monkeypatch.setattr(
        "email_sort.unsubscribe_agent._rfc8058_post",
        lambda url: (_ for _ in ()).throw(AssertionError("should not attempt network")),
    )

    result = asyncio.run(
        process_candidate(
            {
                "sender": "deals@example.com",
                "sender_domain": "example.com",
                "rfc8058_post_urls": ["https://example.com/unsub"],
            }
        )
    )

    assert result["status"] == "rate_limited"
    assert "local hourly safety limit" in result["error"]


def test_unsubscribe_default_local_safety_limits_are_high(monkeypatch):
    from email_sort.unsubscribe_agent import _rate_limits

    monkeypatch.setattr(
        "email_sort.unsubscribe_agent.get_section_setting",
        lambda section, key, default=None: default,
    )

    assert _rate_limits() == (1_000_000, 1_000_000)


def test_unsubscribe_candidates_deprioritize_spam_folder_and_non_english(sqlite_conn, monkeypatch):
    monkeypatch.setattr("email_sort.unsubscribe_agent._safe_sender", lambda sender: False)
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.executemany(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, subject, snippet,
            list_unsubscribe, category, action, confidence, classify_model,
            language, mailbox_ids, keywords, dmarc_fail, dmarc_arc_override
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "test",
                "INBOX:1",
                "deals@example.com",
                "example.com",
                "Weekend sale",
                "Shop now and save.",
                "<https://example.com/unsub>",
                "Promotional",
                "Promotional",
                0.95,
                "model@test",
                "en",
                "INBOX",
                None,
                0,
                0,
            ),
            (
                "test",
                "Spam:2",
                "spammy@example.com",
                "example.com",
                "Weekend sale",
                "Shop now and save.",
                "<https://example.com/unsub>",
                "Promotional",
                "Promotional",
                0.95,
                "model@test",
                "en",
                "Spam",
                None,
                0,
                0,
            ),
            (
                "test",
                "INBOX:3",
                "promo-fr@example.com",
                "example.com",
                "Soldes",
                "Achetez maintenant.",
                "<https://example.com/unsub>",
                "Promotional",
                "Promotional",
                0.95,
                "model@test",
                "fr",
                "INBOX",
                None,
                0,
                0,
            ),
        ],
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))

    recommended = unsubscribe_candidates()
    assert [candidate["sender"] for candidate in recommended] == ["deals@example.com"]

    candidates = {
        candidate["sender"]: candidate for candidate in unsubscribe_candidates(include_review=True)
    }
    assert candidates["deals@example.com"]["status"] == "recommended"
    assert candidates["spammy@example.com"]["status"] == "spam-folder"
    assert candidates["spammy@example.com"]["selected"] is False
    assert candidates["promo-fr@example.com"]["status"] == "non-english"
    assert candidates["promo-fr@example.com"]["selected"] is False


def test_export_unsubscribe_list_uses_manual_correction_priority(sqlite_conn, tmp_path):
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.execute(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, list_unsubscribe,
            category, action, confidence, classify_model,
            rule_category, rule_action, rule_confidence, rule_source
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "test",
            "1",
            "shop@example.com",
            "example.com",
            "<https://example.com/unsub>",
            "Finance",
            "Mandatory",
            0.9,
            "model@test",
            "Promotional",
            "Promotional",
            1.0,
            "manual-correction",
        ),
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def close(self):
            pass

    output = tmp_path / "unsubscribe.csv"
    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setattr("email_sort.export.get_db", lambda: ConnWrapper(sqlite_conn))
        monkeypatch.setattr("email_sort.unsubscribe_agent.get_db", lambda: ConnWrapper(sqlite_conn))
        export_unsubscribe_list(str(output))
    finally:
        monkeypatch.undo()

    assert "Promotional" in output.read_text()
