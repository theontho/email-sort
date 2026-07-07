import pytest

from email_sort.db import EMAIL_TABLE, create_email_table, get_db


def test_heuristic_fields_do_not_fill_llm_fields(sqlite_conn):
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.execute(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, message_id, sender, heuristic_category,
            heuristic_action, heuristic_confidence, category, action, confidence
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "gmail",
            "1",
            "<1@example>",
            "news@example.com",
            "Automated",
            "Archive",
            1.0,
            None,
            None,
            None,
        ),
    )
    sqlite_conn.commit()

    cursor.execute(
        f"SELECT heuristic_category, heuristic_action, category, action FROM {EMAIL_TABLE}"
    )
    row = cursor.fetchone()
    assert row["heuristic_category"] == "Automated"
    assert row["heuristic_action"] == "Archive"
    assert row["category"] is None
    assert row["action"] is None


def test_rule_fields_do_not_fill_llm_or_heuristic_fields(sqlite_conn):
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.execute(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, message_id, sender, rule_category,
            rule_action, rule_confidence, rule_source, category, action,
            heuristic_category, heuristic_action
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "gmail",
            "1",
            "<1@example>",
            "friend@example.com",
            "Personal",
            "Mandatory",
            1.0,
            "user-reply",
            None,
            None,
            None,
            None,
        ),
    )
    sqlite_conn.commit()

    cursor.execute(
        f"SELECT rule_category, rule_action, category, action, heuristic_category FROM {EMAIL_TABLE}"
    )
    row = cursor.fetchone()
    assert row["rule_category"] == "Personal"
    assert row["rule_action"] == "Mandatory"
    assert row["category"] is None
    assert row["action"] is None
    assert row["heuristic_category"] is None


def test_heuristics_uses_progress_for_interactive_runs(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        def predict(self, text):
            return (["__label__en"], [0.99])

    class FakeProgress:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.tasks = []
            self.started = False
            self.stopped = False

        def start(self):
            self.started = True

        def stop(self):
            self.stopped = True

        def add_task(self, description, total=None):
            self.tasks.append({"description": description, "total": total, "advanced": 0})
            return len(self.tasks) - 1

        def advance(self, task, advance=1):
            self.tasks[task]["advanced"] += advance

    created_progress = []

    def fake_make_progress(**kwargs):
        progress = FakeProgress(**kwargs)
        created_progress.append(progress)
        return progress

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.executemany(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, subject, date, snippet, to_address, headers,
                body_html, dmarc_fail, has_arc, arc_auth_results, thread_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "test",
                    "1",
                    "Daily Digest",
                    "2026-01-01T10:00:00Z",
                    "hello",
                    "me@example.com",
                    '{"List-Id": "digest.example.com"}',
                    '<a href="https://example.com/unsubscribe">unsubscribe</a>',
                    0,
                    0,
                    "",
                    "thread-1",
                ),
                (
                    "test",
                    "2",
                    "Daily Digest",
                    "2026-01-01T11:00:00Z",
                    "hello again",
                    "me@example.com",
                    "{}",
                    "",
                    0,
                    0,
                    "",
                    "thread-1",
                ),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: FakeModel())
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: True)
    monkeypatch.setattr(heuristics, "make_progress", fake_make_progress)

    heuristics.run_heuristics()

    task_descriptions = [
        task["description"] for progress in created_progress for task in progress.tasks
    ]
    assert "Running heuristics in emails" in task_descriptions
    assert "Preparing duplicate/digest rows" in task_descriptions
    assert "Detecting duplicate messages" in task_descriptions
    assert "Detecting digest senders" in task_descriptions
    assert "Propagating thread classifications" in task_descriptions
    assert all(progress.started and progress.stopped for progress in created_progress)

    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT heuristic_category FROM {EMAIL_TABLE} WHERE provider_id = ?",
            ("2",),
        )
        assert cursor.fetchone()["heuristic_category"] == "Newsletter"
    finally:
        conn.close()


def test_heuristics_match_personal_alias_domains(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        def predict(self, text):
            return (["__label__en"], [0.99])

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.execute(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, sender, sender_domain, subject, snippet,
                to_address, delivered_to, headers, body_html, dmarc_fail,
                has_arc, arc_auth_results
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "test",
                "alias",
                "alerts@example.com",
                "example.com",
                "Hello",
                "Body",
                "Alias <chase@s.hmmfn.com>",
                "",
                "{}",
                "",
                0,
                0,
                "",
            ),
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: FakeModel())
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: False)
    monkeypatch.setattr(
        heuristics,
        "get_setting",
        lambda key, default=None: ["hmmfn.com"] if key == "my_domains" else default,
    )

    heuristics.run_heuristics()

    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT is_not_for_me FROM {EMAIL_TABLE} WHERE provider_id = ?",
            ("alias",),
        )
        assert cursor.fetchone()["is_not_for_me"] == 0
    finally:
        conn.close()


def test_heuristics_use_default_my_domains_when_config_empty(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        def predict(self, text):
            return (["__label__en"], [0.99])

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.execute(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, sender, sender_domain, subject, snippet,
                to_address, delivered_to, headers, body_html, dmarc_fail,
                has_arc, arc_auth_results
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "test",
                "default-domain",
                "alerts@example.com",
                "example.com",
                "Hello",
                "Body",
                "Me <person@gmail.com>",
                "",
                "{}",
                "",
                0,
                0,
                "",
            ),
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: FakeModel())
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: False)
    monkeypatch.setattr(
        heuristics, "get_setting", lambda key, default=None: [] if key == "my_domains" else default
    )

    heuristics.run_heuristics()

    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT is_not_for_me FROM {EMAIL_TABLE} WHERE provider_id = ?",
            ("default-domain",),
        )
        assert cursor.fetchone()["is_not_for_me"] == 0
    finally:
        conn.close()


def test_heuristics_classify_obvious_notifications(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        def predict(self, text):
            return (["__label__en"], [0.99])

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.executemany(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, sender, sender_domain, subject, snippet,
                to_address, headers, body_html, dmarc_fail, has_arc,
                arc_auth_results
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "test",
                    "shipping",
                    "trackingupdates@fedex.com",
                    "fedex.com",
                    "FedEx Shipment 123 Delivered",
                    "Your package was delivered",
                    "me@example.com",
                    '{"List-Id": "marketing.fedex.com"}',
                    "",
                    0,
                    0,
                    "",
                ),
                (
                    "test",
                    "security",
                    "security@example.com",
                    "example.com",
                    "Your verification code is 123456",
                    "Use this one-time code to sign in",
                    "me@example.com",
                    "{}",
                    "",
                    0,
                    0,
                    "",
                ),
                (
                    "test",
                    "finance",
                    "no.reply.alerts@chase.com",
                    "chase.com",
                    "Your credit card payment is due",
                    "Minimum payment due soon",
                    "me@example.com",
                    "{}",
                    "",
                    0,
                    0,
                    "",
                ),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: FakeModel())
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: False)
    monkeypatch.setattr(
        heuristics,
        "get_setting",
        lambda key, default=None: ["example.com"] if key == "my_domains" else default,
    )

    heuristics.run_heuristics()

    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"""
            SELECT provider_id, heuristic_category, heuristic_action, heuristic_matches
            FROM {EMAIL_TABLE}
            ORDER BY provider_id
            """
        )
        rows = {row["provider_id"]: row for row in cursor.fetchall()}
        assert rows["shipping"]["heuristic_category"] == "Shipping"
        assert rows["shipping"]["heuristic_action"] == "Informational"
        assert "List-Id" not in rows["shipping"]["heuristic_matches"]
        assert rows["security"]["heuristic_category"] == "Security"
        assert rows["security"]["heuristic_action"] == "Authentication"
        assert rows["finance"]["heuristic_category"] == "Finance"
        assert rows["finance"]["heuristic_action"] == "Mandatory"
    finally:
        conn.close()


def test_heuristics_recompute_replaces_existing_heuristic_category(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        def predict(self, text):
            return (["__label__en"], [0.99])

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.execute(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, sender, sender_domain, subject, snippet,
                to_address, headers, body_html, dmarc_fail, has_arc,
                arc_auth_results, heuristic_category, heuristic_action,
                heuristic_confidence, heuristic_processed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "test",
                "shipping-recompute",
                "trackingupdates@fedex.com",
                "fedex.com",
                "FedEx Shipment 123 Delivered",
                "Your package was delivered",
                "me@example.com",
                '{"List-Id": "marketing.fedex.com"}',
                "",
                0,
                0,
                "",
                "Newsletter",
                "Informational",
                1.0,
                "2026-01-01 00:00:00",
            ),
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: FakeModel())
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: False)
    monkeypatch.setattr(
        heuristics,
        "get_setting",
        lambda key, default=None: ["example.com"] if key == "my_domains" else default,
    )

    heuristics.run_heuristics(recompute=True)

    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT heuristic_category FROM {EMAIL_TABLE} WHERE provider_id = ?",
            ("shipping-recompute",),
        )
        assert cursor.fetchone()["heuristic_category"] == "Shipping"
    finally:
        conn.close()


def test_social_heuristic_does_not_match_instagram_domain_alone():
    from email_sort.heuristics import _deterministic_notification_classification

    assert (
        _deterministic_notification_classification(
            "security@mail.instagram.com",
            "mail.instagram.com",
            "Password reset",
            "Reset your password",
            {},
        )[0]
        == "Security"
    )


def test_notification_heuristics_ignore_generic_snippet_keywords():
    from email_sort.heuristics import _deterministic_notification_classification

    assert (
        _deterministic_notification_classification(
            "news@abebooks.com",
            "abebooks.com",
            "Find Textbooks You Need",
            "Free shipping on books this week",
            {},
        )
        is None
    )
    assert (
        _deterministic_notification_classification(
            "editorialstaff@flipboard.com",
            "flipboard.com",
            "10 for Today",
            "Read the article using this verification-free link",
            {},
        )
        is None
    )


def test_heuristics_rolls_back_current_batch_on_interrupt(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        def predict(self, text):
            raise KeyboardInterrupt

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.execute(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, subject, snippet, to_address, headers,
                body_html, dmarc_fail, has_arc, arc_auth_results
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("test", "1", "Hello", "body", "me@example.com", "{}", "", 0, 0, ""),
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: FakeModel())
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: False)

    with pytest.raises(SystemExit) as exc_info:
        heuristics.run_heuristics()

    assert exc_info.value.code == 130


def test_heuristics_incremental_and_recompute_modes(monkeypatch):
    from email_sort import heuristics

    class FakeModel:
        calls = 0

        def predict(self, text):
            self.calls += 1
            return (["__label__en"], [0.99])

    model = FakeModel()
    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.executemany(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, subject, snippet, to_address, headers,
                body_html, dmarc_fail, has_arc, arc_auth_results, heuristic_processed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "test",
                    "old",
                    "Old",
                    "already done",
                    "me@example.com",
                    "{}",
                    "",
                    0,
                    0,
                    "",
                    "2026-01-01 00:00:00",
                ),
                ("test", "new", "New", "needs work", "me@example.com", "{}", "", 0, 0, "", None),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(heuristics, "download_model", lambda: None)
    monkeypatch.setattr(heuristics.fasttext, "load_model", lambda path: model)
    monkeypatch.setattr(heuristics.sys.stdout, "isatty", lambda: False)

    heuristics.run_heuristics()
    assert model.calls == 1

    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT provider_id, heuristic_processed_at FROM {EMAIL_TABLE} ORDER BY provider_id"
        )
        rows = {row["provider_id"]: row["heuristic_processed_at"] for row in cursor.fetchall()}
        assert rows["old"] == "2026-01-01 00:00:00"
        assert rows["new"] is not None
    finally:
        conn.close()

    heuristics.run_heuristics(recompute=True)
    assert model.calls == 3
