import { DatabaseSync } from "node:sqlite";
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";

import {
  EMAIL_TABLE,
  LOCAL_MAX_PER_DAY,
  LOCAL_MAX_PER_HOUR,
  dbPath,
  readTomlSectionNumber,
} from "./unsubscribe-config.js";
import type { Candidate, ExecuteResult, RequestRow } from "./unsubscribe-types.js";

export function ensureTables(db: DatabaseSync): void {
  db.exec(`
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
    );
    CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_candidate_key
      ON unsubscribe_requests(candidate_key, updated_at);
    CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_candidate_key_id
      ON unsubscribe_requests(candidate_key, id);
    CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_sender
      ON unsubscribe_requests(sender, updated_at);
    CREATE TABLE IF NOT EXISTS unsubscribe_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      sender TEXT NOT NULL,
      url TEXT NOT NULL,
      method TEXT NOT NULL,
      status TEXT NOT NULL,
      screenshot_path TEXT,
      attempted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      error_message TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_emails_unsubscribe_scan
      ON ${EMAIL_TABLE}(date DESC, sender, sender_domain)
      WHERE sender IS NOT NULL
        AND sender != ''
        AND (list_unsubscribe IS NOT NULL OR body_unsubscribe_links IS NOT NULL)
        AND (dmarc_fail = 0 OR dmarc_arc_override = 1);
  `);
}

export function openDb(): DatabaseSync {
  const path = dbPath();
  mkdirSync(dirname(path), { recursive: true });
  const db = new DatabaseSync(path);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=30000; PRAGMA foreign_keys=ON;");
  ensureTables(db);
  return db;
}

export function latestRequests(db: DatabaseSync): Map<string, RequestRow> {
  const rows = db
    .prepare(
      `
      SELECT r.*
      FROM unsubscribe_requests r
      JOIN (
        SELECT candidate_key, MAX(id) AS id
        FROM unsubscribe_requests
        GROUP BY candidate_key
      ) latest ON latest.candidate_key = r.candidate_key AND latest.id = r.id
      `,
    )
    .all() as RequestRow[];
  return new Map(rows.map((row) => [row.candidate_key, row]));
}

export function recordRequest(candidate: Candidate, result: ExecuteResult, logs: string[] = []): void {
  if (result.status === "rate_limited") return;
  const db = openDb();
  try {
    db.prepare(
      `
      INSERT INTO unsubscribe_requests (
        candidate_key, sender, sender_domain, status, method, url,
        error_message, logs, result_json, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
      `,
    ).run(
      candidate.key,
      candidate.sender,
      candidate.sender_domain,
      result.status,
      result.method ?? null,
      result.url ?? null,
      result.error ?? null,
      JSON.stringify(logs),
      JSON.stringify(result),
    );
  } finally {
    db.close();
  }
}

export function recordKeep(candidate: Candidate, logs: string[] = []): void {
  recordRequest(
    candidate,
    {
      sender: candidate.sender,
      status: "kept",
      method: "keep",
    },
    logs.length ? logs : [`Marked ${candidate.sender} as keep; do not unsubscribe.`],
  );
}

export function checkLocalSafetyLimit(db: DatabaseSync): string | null {
  const maxHour = readTomlSectionNumber("unsubscribe", "max_per_hour", LOCAL_MAX_PER_HOUR);
  const maxDay = readTomlSectionNumber("unsubscribe", "max_per_day", LOCAL_MAX_PER_DAY);
  const hourAgo = new Date(Date.now() - 60 * 60 * 1000).toISOString().replace("T", " ").slice(0, 19);
  const dayAgo = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString().replace("T", " ").slice(0, 19);
  const hourCount = (db.prepare("SELECT COUNT(*) AS count FROM unsubscribe_log WHERE attempted_at >= ?").get(hourAgo) as { count: number }).count;
  const dayCount = (db.prepare("SELECT COUNT(*) AS count FROM unsubscribe_log WHERE attempted_at >= ?").get(dayAgo) as { count: number }).count;
  if (hourCount >= maxHour) return `local hourly safety limit reached (${hourCount}/${maxHour})`;
  if (dayCount >= maxDay) return `local daily safety limit reached (${dayCount}/${maxDay})`;
  return null;
}

export function logAttempt(
  sender: string,
  url: string,
  method: string,
  status: string,
  screenshotPath: string | null,
  errorMessageValue: string | null,
): void {
  const db = openDb();
  try {
    db.prepare("INSERT INTO unsubscribe_log (sender, url, method, status, screenshot_path, error_message) VALUES (?, ?, ?, ?, ?, ?)").run(
      sender,
      url,
      method,
      status,
      screenshotPath,
      errorMessageValue,
    );
  } finally {
    db.close();
  }
}
