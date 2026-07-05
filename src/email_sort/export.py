import csv
import json
from pathlib import Path

from email_sort.db import EMAIL_TABLE, get_db
from email_sort.unsubscribe_agent import unsubscribe_candidates

OUT_DIR = Path("out")


def export_ban_list(path: str = "out/ban_list.csv") -> None:
    OUT_DIR.mkdir(exist_ok=True)
    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"""
            SELECT sender_domain,
                   CASE
                       WHEN language != 'en' THEN 'Foreign Language (' || language || ')'
                       WHEN is_not_for_me = 1 THEN 'Not for me'
                       WHEN rule_source = 'manual-correction' AND rule_category = 'Spam' THEN 'Spam (Rule)'
                       WHEN category = 'Spam' THEN 'Spam (LLM)'
                       WHEN rule_category = 'Spam' THEN 'Spam (Rule)'
                        WHEN heuristic_category = 'Spam' THEN 'Spam (Heuristic)'
                       WHEN dmarc_fail = 1 AND dmarc_arc_override = 0 THEN 'Authentication Failed'
                       ELSE 'Unknown'
                   END AS reason,
                   COUNT(*) AS count
            FROM {EMAIL_TABLE}
            WHERE language != 'en'
               OR is_not_for_me = 1
                OR category = 'Spam'
                OR rule_category = 'Spam'
                OR heuristic_category = 'Spam'
               OR (dmarc_fail = 1 AND dmarc_arc_override = 0)
            GROUP BY sender_domain, reason
            ORDER BY count DESC
            """
        )
        with open(path, "w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["sender_domain", "reason", "count"])
            for row in cursor.fetchall():
                writer.writerow([row["sender_domain"], row["reason"], row["count"]])
    finally:
        conn.close()
    print(f"Wrote {path}")


def export_unsubscribe_list(path: str = "out/unsubscribe_list.csv") -> None:
    OUT_DIR.mkdir(exist_ok=True)
    candidates = unsubscribe_candidates(include_review=True)
    with open(path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(
            [
                "sender",
                "sender_domain",
                "category",
                "actions",
                "status",
                "selected",
                "reason",
                "is_digest",
                "count",
                "unwanted_count",
                "protected_count",
                "spam_folder_count",
                "non_english_count",
                "languages",
                "list_unsubscribe",
                "body_links",
            ]
        )
        for row in candidates:
            writer.writerow(
                [
                    row["sender"],
                    row["sender_domain"],
                    row["category"],
                    row["actions"],
                    row["status"],
                    int(bool(row["selected"])),
                    row["reason"],
                    row["is_digest"],
                    row["message_count"],
                    row["unwanted_count"],
                    row["protected_count"],
                    row["spam_folder_count"],
                    row["non_english_count"],
                    row["languages"],
                    row["list_unsubscribe"],
                    row["body_unsubscribe_links"],
                ]
            )
    print(f"Wrote {path}")


def export_sender_reputation(path: str = "out/sender_reputation.csv") -> None:
    OUT_DIR.mkdir(exist_ok=True)
    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM sender_stats ORDER BY total_emails DESC")
        rows = cursor.fetchall()
        with open(path, "w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow([column[0] for column in cursor.description])
            for row in rows:
                writer.writerow([row[column[0]] for column in cursor.description])
    finally:
        conn.close()
    print(f"Wrote {path}")


def export_corrections(path: str = "out/corrections.jsonl") -> None:
    OUT_DIR.mkdir(exist_ok=True)
    conn = get_db()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM corrections ORDER BY corrected_at DESC")
        with open(path, "w") as file:
            for row in cursor.fetchall():
                file.write(json.dumps(dict(row), sort_keys=True) + "\n")
    finally:
        conn.close()
    print(f"Wrote {path}")


def export_results() -> None:
    export_sender_reputation()
    export_ban_list()
    export_unsubscribe_list()
