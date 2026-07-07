import argparse
import email
import queue
from email import policy
from pathlib import Path

import pytest

from email_sort.classify import parse_classification
from email_sort.cli import build_parser
from email_sort.config import AppConfig, get_section_setting, get_setting, load_config
from email_sort.db import EMAIL_TABLE, create_email_table, get_db
from email_sort.email_parse import message_record, upsert_email
from email_sort.log import setup_logging
from email_sort.precheck import _writable_dir, run_precheck
from email_sort.sender_analysis import _addresses_contain_domain, _compute, _parse_date


def test_upsert_uses_source_and_provider_id(sqlite_conn):
    cursor = sqlite_conn.cursor()
    create_email_table(cursor)

    message = email.message_from_string(
        "From: Example <a@example.com>\nTo: me@example.net\nSubject: Hello\n\nBody",
        policy=policy.default,
    )
    first = message_record(message, "gmail", provider_id="provider-1")
    second = message_record(message, "fastmail", provider_id="provider-1")

    upsert_email(cursor, first)
    upsert_email(cursor, second)
    sqlite_conn.commit()

    cursor.execute(f"SELECT source, provider_id FROM {EMAIL_TABLE} ORDER BY source")
    assert [tuple(row) for row in cursor.fetchall()] == [
        ("fastmail", "provider-1"),
        ("gmail", "provider-1"),
    ]


def test_missing_message_id_gets_stable_provider_id():
    message = email.message_from_string(
        "From: Example <a@example.com>\nSubject: Hello\n\nBody",
        policy=policy.default,
    )
    record = message_record(message, "custom-source")

    assert record["message_id"] == ""
    assert len(record["provider_id"]) == 64
    assert record["source"] == "custom-source"


def test_fastmail_new_only_query_uses_received_after_filter(monkeypatch):
    from email_sort import ingest_fastmail

    seen_payloads = []

    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {
                "methodResponses": [
                    [
                        "Email/query",
                        {
                            "ids": ["message-1"],
                            "total": 1,
                        },
                        "0",
                    ]
                ]
            }

    def fake_post(api_url, headers, json, timeout):
        seen_payloads.append(json)
        return Response()

    monkeypatch.setattr(ingest_fastmail.requests, "post", fake_post)

    assert ingest_fastmail._fetch_all_email_ids(
        "https://api.example.test/jmap",
        {"Authorization": "Bearer token"},
        "acct",
        "2026-07-05T12:00:00Z",
    ) == ["message-1"]

    query_args = seen_payloads[0]["methodCalls"][0][1]
    assert query_args["filter"] == {"after": "2026-07-05T12:00:00Z"}


def test_parse_classification_extracts_last_valid_csv_line():
    content = """
    I should classify this as a password email.
    Security, 0.97, Password Reset, Reset link for your account password, Authentication
    """
    assert parse_classification(content) == (
        "Security",
        0.97,
        "Password Reset",
        "Reset link for your account password",
        "Authentication",
    )


def test_parse_classification_normalizes_case():
    assert parse_classification("spam, 0.95, phishing, Likely phishing scam, promotional") == (
        "Spam",
        0.95,
        "phishing",
        "Likely phishing scam",
        "Promotional",
    )


def test_classify_single_email_logs_all_llm_output_fields(monkeypatch):
    from email_sort import classify

    classify.stop_event.clear()
    statuses = []
    prompts = []

    class FakeCompletions:
        def create(self, **kwargs):
            prompts.append(kwargs["messages"][1]["content"])
            return argparse.Namespace(
                choices=[
                    argparse.Namespace(
                        message=argparse.Namespace(
                            content="Security, 0.97, Password Reset, Reset link for your account password, Authentication"
                        )
                    )
                ]
            )

    class FakeClient:
        def __init__(self):
            self.chat = argparse.Namespace(completions=FakeCompletions())

    monkeypatch.setattr(
        classify,
        "update_status",
        lambda email_id, msg, is_finished=False: statuses.append((email_id, msg, is_finished)),
    )

    worker_pool = queue.Queue()
    worker_pool.put((FakeClient(), "model", "http://server", "server"))
    result_queue = queue.Queue()

    classify.classify_single_email(
        worker_pool,
        result_queue,
        {
            "id": 42,
            "sender": "sender@example.com",
            "date": "2026-05-03T18:54:19",
            "subject": "Password reset",
            "snippet": "snippet text should not be preferred",
            "body_text": "Use this link to reset your password.",
        },
    )

    assert "Body:\nUse this link to reset your password." in prompts[-1]
    assert "snippet text should not be preferred" not in prompts[-1]

    logged = statuses[-1][1]
    assert statuses[-1] == (42, logged, True)
    assert "Security" in logged
    assert "2026-05-03T18:54:19" in logged
    assert "0.97" in logged
    assert "Password Reset" in logged
    assert "Reset link for your account password" in logged
    assert "Authentication" in logged
    assert logged.rfind("Authentication") < logged.rfind("Reset link for your account password")

    result = result_queue.get_nowait()
    assert result[:5] == (
        "Security",
        0.97,
        "Password Reset",
        "Reset link for your account password",
        "Authentication",
    )
    assert result[5] == "model@server"
    assert result[7] == 42


def test_classify_single_email_falls_back_to_snippet(monkeypatch):
    from email_sort import classify

    classify.stop_event.clear()
    prompts = []

    class FakeCompletions:
        def create(self, **kwargs):
            prompts.append(kwargs["messages"][1]["content"])
            return argparse.Namespace(
                choices=[
                    argparse.Namespace(
                        message=argparse.Namespace(
                            content="Other, 0.5, Fallback, Snippet fallback used, Informational"
                        )
                    )
                ]
            )

    class FakeClient:
        def __init__(self):
            self.chat = argparse.Namespace(completions=FakeCompletions())

    monkeypatch.setattr(classify, "update_status", lambda *args, **kwargs: None)

    worker_pool = queue.Queue()
    worker_pool.put((FakeClient(), "model", "http://server", "server"))
    result_queue = queue.Queue()

    classify.classify_single_email(
        worker_pool,
        result_queue,
        {
            "id": 43,
            "sender": "sender@example.com",
            "date": "2026-05-03T18:54:19",
            "subject": "Fallback",
            "snippet": "Use the snippet when body is empty.",
            "body_text": "",
        },
    )

    assert "Body:\nUse the snippet when body is empty." in prompts[-1]


def test_classification_status_and_log_panels_are_separate():
    from email_sort import classify

    classify.active_tasks.clear()
    classify.finished_tasks.clear()

    classify.add_log("startup log")
    classify.update_status(1, "active worker")
    classify.update_status(1, "finished worker", is_finished=True)

    active_panel = classify.create_active_panel()
    log_panel = classify.create_log_panel()

    assert active_panel.title == "Active Workers"
    assert log_panel.title == "Recent Log"
    assert list(classify.active_tasks.values()) == []
    assert list(classify.finished_tasks) == ["finished worker", "startup log"]


def test_classify_limit_zero_does_not_process_rows(monkeypatch, capsys):
    from email_sort import classify

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.execute(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, sender, subject, snippet, language,
                is_not_for_me, dmarc_fail, dmarc_arc_override
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("test", "1", "sender@example.com", "Hello", "Body", "en", 0, 0, 0),
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(classify, "apply_sender_prefilters", lambda source: 0)
    monkeypatch.setattr(classify, "apply_has_user_reply_prefilter", lambda source: 0)

    classify.classify_emails(limit=0)

    output = capsys.readouterr().out
    assert "No emails to classify." in output
    assert "classification complete (classified 0 emails in" in output


def test_classify_skips_rule_classified_rows(monkeypatch, capsys):
    from email_sort import classify

    conn = get_db()
    try:
        cursor = conn.cursor()
        create_email_table(cursor)
        cursor.execute(
            f"""
            INSERT INTO {EMAIL_TABLE} (
                source, provider_id, sender, subject, snippet, language,
                is_not_for_me, dmarc_fail, dmarc_arc_override, rule_category,
                rule_action, rule_confidence, rule_source
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "test",
                "1",
                "sender@example.com",
                "Hello",
                "Body",
                "en",
                0,
                0,
                0,
                "Personal",
                "Mandatory",
                1.0,
                "user-reply",
            ),
        )
        conn.commit()
    finally:
        conn.close()

    monkeypatch.setattr(classify, "apply_sender_prefilters", lambda source: 0)
    monkeypatch.setattr(classify, "apply_has_user_reply_prefilter", lambda source: 0)

    classify.classify_emails()

    assert "No emails to classify." in capsys.readouterr().out


def test_classification_writer_advances_progress_per_result(monkeypatch):
    from email_sort.classify import classification_writer

    class FakeProgress:
        def __init__(self):
            self.advanced = 0

        def update(self, task, advance=0):
            self.advanced += advance

    result_queue = __import__("queue").Queue()
    result_queue.put(
        ("Finance", 0.9, "Receipt", "Receipt for recent purchase", "Informational", "model", 1.0, 1)
    )
    result_queue.put(
        ("Security", 0.8, "Login", "New login notification", "Authentication", "model", 1.0, 2)
    )
    result_queue.put(None)
    progress = FakeProgress()
    written_batches = []

    monkeypatch.setattr(
        "email_sort.classify._write_batch",
        lambda cursor, batch: written_batches.append(list(batch)),
    )

    classification_writer(result_queue, progress, "task", batch_size=100)

    assert progress.advanced == 2
    assert len(written_batches) == 1
    assert len(written_batches[0]) == 2


def test_classification_writer_counts_written_results(monkeypatch):
    from email_sort.classify import classification_writer

    result_queue = __import__("queue").Queue()
    result_queue.put(
        ("Finance", 0.9, "Receipt", "Receipt for recent purchase", "Informational", "model", 1.0, 1)
    )
    result_queue.put(
        ("Security", 0.8, "Login", "New login notification", "Authentication", "model", 1.0, 2)
    )
    result_queue.put(None)
    stats = {"classified": 0}

    monkeypatch.setattr("email_sort.classify._write_batch", lambda cursor, batch: None)

    classification_writer(result_queue, None, None, batch_size=1, stats=stats)

    assert stats["classified"] == 2


def test_format_duration_for_classification_summary():
    from email_sort.classify import _format_duration

    assert _format_duration(33) == "33s"
    assert _format_duration(123) == "2m3s"
    assert _format_duration(7413) == "2h3m33s"


def test_domain_matching_uses_parsed_addresses():
    assert _addresses_contain_domain("User <user@mail.com>", "mail.com") is True
    assert _addresses_contain_domain("User <user@gmail.com>", "mail.com") is False


def test_sender_analysis_normalizes_mixed_timezone_dates():
    assert _parse_date("2026-01-01T12:00:00+00:00").tzinfo is None
    assert _parse_date("Thu, 01 Jan 2026 07:00:00 -0500").tzinfo is None

    stats = _compute(
        "sender",
        "news@example.com",
        [
            {
                "sender_domain": "example.com",
                "to_address": "me@example.net",
                "date": "2026-01-01T12:00:00+00:00",
                "effective_category": "Newsletter",
                "dmarc_fail": 0,
            },
            {
                "sender_domain": "example.com",
                "to_address": "me@example.net",
                "date": "Thu, 01 Jan 2026 07:30:00 -0500",
                "effective_category": "Newsletter",
                "dmarc_fail": 0,
            },
            {
                "sender_domain": "example.com",
                "to_address": "me@example.net",
                "date": "2026-01-01T13:00:00",
                "effective_category": "Newsletter",
                "dmarc_fail": 0,
            },
        ],
    )

    assert stats["first_seen"] == "2026-01-01T12:00:00"
    assert stats["last_seen"] == "2026-01-01T13:00:00"
    assert stats["burst_count"] == 1


def test_user_reply_prefilter_uses_rule_fields(sqlite_conn, monkeypatch):
    from email_sort import sender_analysis

    cursor = sqlite_conn.cursor()
    create_email_table(cursor)
    cursor.execute(
        """
        CREATE TABLE sender_stats (
            sender TEXT PRIMARY KEY,
            has_user_reply BOOLEAN NOT NULL DEFAULT 0
        )
        """
    )
    cursor.execute(
        "INSERT INTO sender_stats (sender, has_user_reply) VALUES (?, ?)", ("@example.com", 1)
    )
    cursor.execute(
        f"""
        INSERT INTO {EMAIL_TABLE} (
            source, provider_id, sender, sender_domain, category, action
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        ("test", "1", "friend@example.com", "example.com", None, None),
    )
    sqlite_conn.commit()

    class ConnWrapper:
        def __init__(self, conn):
            self.conn = conn

        def cursor(self):
            return self.conn.cursor()

        def commit(self):
            self.conn.commit()

        def close(self):
            pass

    monkeypatch.setattr(sender_analysis, "get_db", lambda: ConnWrapper(sqlite_conn))

    assert sender_analysis.apply_has_user_reply_prefilter() == 1
    cursor.execute(
        f"SELECT category, action, rule_category, rule_action, rule_source FROM {EMAIL_TABLE}"
    )
    row = cursor.fetchone()
    assert row["category"] is None
    assert row["action"] is None
    assert row["rule_category"] == "Personal"
    assert row["rule_action"] == "Mandatory"
    assert row["rule_source"] == "user-reply"


def test_sender_analysis_uses_effective_separated_category():
    stats = _compute(
        "sender",
        "promo@example.com",
        [
            {
                "sender_domain": "example.com",
                "to_address": "me@example.net",
                "date": "2026-01-01T12:00:00Z",
                "effective_category": "Promotional",
                "dmarc_fail": 0,
            },
            {
                "sender_domain": "example.com",
                "to_address": "me@example.net",
                "date": "2026-01-02T12:00:00Z",
                "effective_category": "Spam",
                "dmarc_fail": 0,
            },
        ],
    )

    assert stats["promotional_ratio"] == 0.5
    assert stats["spam_ratio"] == 0.5


def test_typed_config_rejects_unknown_keys():
    with pytest.raises(ValueError):
        AppConfig.model_validate({"general": {"unknown": True}})


def test_typed_config_requires_list_shapes():
    with pytest.raises(ValueError):
        AppConfig.model_validate({"imap": {"folders": "INBOX,Archive"}})


def test_env_fallback_for_unconfigured_secrets(monkeypatch):
    monkeypatch.setenv("FASTMAIL_TOKEN", "fastmail-secret")
    monkeypatch.setenv("SMTP_PASSWORD", "smtp-secret")
    load_config(reload=True)

    assert get_setting("fastmail_token") == "fastmail-secret"
    assert get_section_setting("smtp", "password") == "smtp-secret"


def test_writable_dir_handles_mkdir_errors(monkeypatch, tmp_path):
    def fail_mkdir(self, *args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr(Path, "mkdir", fail_mkdir)

    assert _writable_dir(tmp_path / "blocked") is False


def test_precheck_fails_on_unhealthy_server(monkeypatch, tmp_path):
    config_path = tmp_path / "conf.toml"
    config_path.write_text('[[servers]]\nname = "bad"\nurl = "http://example.invalid/v1"\n')

    class Response:
        ok = False
        status_code = 500

    monkeypatch.setenv("EMAIL_SORT_CONFIG", str(config_path))
    monkeypatch.setattr("email_sort.precheck.socket.getaddrinfo", lambda *args: [])
    monkeypatch.setattr("email_sort.precheck.requests.get", lambda *args, **kwargs: Response())
    load_config(reload=True)

    ok, results = run_precheck(check_servers=True)

    assert ok is False
    assert "LLM server unhealthy: bad HTTP 500" in results


def test_setup_logging_survives_unwritable_file_handler(monkeypatch):
    def fail_file_handler(*args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr("logging.FileHandler", fail_file_handler)

    setup_logging(log_file="/blocked/email-sort.log")


def test_cli_subcommands_have_visible_help():
    def check_parser(parser):
        for action in parser._actions:
            if not isinstance(action, argparse._SubParsersAction):
                continue
            for choice_action in action._choices_actions:
                assert choice_action.help not in (None, argparse.SUPPRESS, ""), choice_action.dest
            for subparser in action.choices.values():
                check_parser(subparser)

    check_parser(build_parser())


def test_benchmark_classification_parser_options():
    args = build_parser().parse_args(
        [
            "benchmark-classification",
            "m5",
            "--caps",
            "500,1000,4000",
            "--samples",
            "2",
            "--models",
            "model-a,model-b",
            "--source",
            "gmail",
            "--output-dir",
            "bench-out",
            "--timeout",
            "12.5",
            "--max-tokens",
            "128",
            "--backend",
            "opencode",
            "--opencode-agent",
            "summary",
            "--opencode-provider",
            "github-copilot",
            "--no-progress",
            "--redact-inputs",
        ]
    )

    assert args.server == "m5"
    assert args.backend == "opencode"
    assert args.caps == [500, 1000, 4000]
    assert args.samples == 2
    assert args.models == ["model-a", "model-b"]
    assert args.source == "gmail"
    assert args.output_dir == "bench-out"
    assert args.timeout == 12.5
    assert args.max_tokens == 128
    assert args.opencode_agent == "summary"
    assert args.opencode_provider == "github-copilot"
    assert args.no_progress is True
    assert args.redact_inputs is True


def test_benchmark_classification_opencode_defaults_without_server():
    args = build_parser().parse_args(["benchmark-classification", "--backend", "opencode"])

    assert args.server is None
    assert args.backend == "opencode"
    assert args.models is None
    assert args.opencode_agent == "summary"


def test_benchmark_models_parser_options():
    args = build_parser().parse_args(["benchmark-models", "--backend", "opencode"])

    assert args.server is None
    assert args.backend == "opencode"


def test_benchmark_classification_missing_server_error(monkeypatch, capsys):
    from email_sort import cli

    def fail_benchmark(**kwargs):
        raise ValueError("No enabled server named 'm4' found. Available servers: m5")

    monkeypatch.setattr("email_sort.benchmark.benchmark_classification", fail_benchmark)

    args = build_parser().parse_args(["benchmark-classification", "m4"])

    with pytest.raises(SystemExit) as exc:
        cli.command_benchmark_classification(args)

    assert exc.value.code == 2
    assert "Benchmark configuration error" in capsys.readouterr().out
