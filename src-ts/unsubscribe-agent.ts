import { DatabaseSync } from "node:sqlite";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { homedir, platform } from "node:os";
import { dirname, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { spawnSync } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { createInterface } from "node:readline/promises";
import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { connect as tlsConnect, type TLSSocket } from "node:tls";
import { chromium, type Browser, type BrowserContext, type Locator, type Page } from "playwright";

const EMAIL_TABLE = "emails";
const LOCAL_MAX_PER_HOUR = 1_000_000;
const LOCAL_MAX_PER_DAY = 1_000_000;
const BROWSER_LAUNCH_ARGS = ["--no-first-run", "--no-default-browser-check"];
const BROWSER_GOTO_TIMEOUT_MS = 45_000;
const BROWSER_IDLE_TIMEOUT_MS = 8_000;
const BROWSER_BODY_TIMEOUT_MS = 5_000;
const BROWSER_CLICK_TIMEOUT_MS = 5_000;
const BROWSER_CONTROL_SCAN_LIMIT = 100;
const URL_SAFETY_TIMEOUT_MS = 10_000;
const FETCH_ATTEMPT_TIMEOUT_MS = 20_000;
const ACTION_TIMEOUT_MS = 120_000;
const MAX_ACTION_URLS_PER_METHOD = 3;
const MAX_REMOTE_RETRY_AFTER_MS = 60_000;
const RESPONSE_TEXT_SNIPPET_LIMIT = 20_000;
const FETCH_DEFAULT_HEADERS = {
  "User-Agent":
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36",
  Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,text/plain;q=0.7,*/*;q=0.5",
  "Accept-Language": "en-US,en;q=0.9",
};

const CLICK_TEXT = [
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
];
const NEGATIVE_CLICK_TEXT = [
  "undo",
  "resubscribe",
  "keep me subscribed",
  "stay subscribed",
  "cancel",
  "never mind",
];
const SUCCESS_TEXT = [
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
  "successfully opted-out",
  "you are opted-out",
  "you have been opted out",
  "you have been opted-out",
  "preferences updated",
  "preferences have been updated",
  "email preferences updated",
  "email preferences have been updated",
  "subscription preferences updated",
  "subscription preferences have been updated",
  "already unsubscribed",
  "already been unsubscribed",
  "successfully removed",
  "been successfully removed",
  "request has been received",
];
const PROTECTED_CATEGORIES = new Set([
  "Security",
  "Shipping",
  "Finance",
  "Work",
  "Personal",
  "Travel",
  "Home",
]);
const PROTECTED_ACTIONS = new Set(["Authentication", "Mandatory", "Personal"]);
const UNWANTED_CATEGORIES = new Set(["Promotional", "Newsletter", "Spam"]);
const UNWANTED_ACTIONS = new Set(["Promotional", "Newsletter"]);
const REVIEW_CATEGORIES = new Set(["Social", "Shopping", "Tech", "Health", "Automated"]);
const TRANSACTIONAL_PATTERNS = [
  /\b(order|purchase|shipment|delivery|delivered|tracking|return|refund)\b/i,
  /\b(receipt|invoice|statement|payment|billing|charged|transaction)\b/i,
  /\b(password|verification|security|login|sign[- ]?in|two[- ]?factor|2fa|mfa)\b/i,
  /\b(reservation|appointment|ticket|subscription renewal|account update)\b/i,
];
const MARKETING_PATTERNS = [
  /\b(sale|deal|discount|promo|promotion|coupon|offer|save)\b/i,
  /\b(new arrivals|recommended for you|shop now|limited time)\b/i,
  /\b(newsletter|digest|roundup|unsubscribe|opt out)\b/i,
];
const SPAM_FOLDER_PATTERNS = [/\bspam\b/i, /\bjunk\b/i, /\bbulk[ _-]?mail\b/i, /\$junk/i, /\$spam/i];

export type EmailRow = {
  id: number;
  source: string | null;
  provider_id: string | null;
  message_id: string | null;
  sender: string;
  sender_domain: string | null;
  subject: string | null;
  date: string | null;
  snippet: string | null;
  summary: string | null;
  body_text?: string | null;
  body_html?: string | null;
  list_unsubscribe: string | null;
  list_unsubscribe_post: string | null;
  body_unsubscribe_links: string | null;
  category: string | null;
  action: string | null;
  rule_source: string | null;
  rule_category?: string | null;
  rule_action?: string | null;
  heuristic_category: string | null;
  heuristic_action: string | null;
  is_digest: number | null;
  language: string | null;
  mailbox_ids: string | null;
  keywords: string | null;
};

export type RequestRow = {
  id: number;
  candidate_key: string;
  sender: string;
  sender_domain: string | null;
  status: string;
  method: string | null;
  url: string | null;
  error_message: string | null;
  logs: string | null;
  result_json: string | null;
  attempted_at: string | null;
  updated_at: string | null;
};

export type Candidate = {
  key: string;
  sender: string;
  sender_domain: string;
  source?: string;
  sources: string;
  status: string;
  selected: boolean;
  reason: string;
  base_status: string;
  base_selected: boolean;
  base_reason: string;
  category: string;
  action: string;
  categories: string;
  actions: string;
  languages: string;
  latest_date: string;
  latest_subject: string;
  latest_message_id?: string;
  message_count: number;
  unwanted_count: number;
  protected_count: number;
  spam_folder_count: number;
  non_english_count: number;
  list_unsubscribe: string | null;
  list_unsubscribe_post: string | null;
  body_unsubscribe_links: string | null;
  rfc8058_post_urls: string[];
  list_http_urls: string[];
  list_mailtos: string[];
  body_unsubscribe_urls: string[];
  examples: EmailRow[];
  unsubscribe_request?: RequestRow;
};

export type ActionResult = {
  method: string;
  url: string;
  status: "success" | "failed";
  message?: string | null;
  screenshot_path?: string | null;
  cached?: boolean;
};

type ProgressCallback = (message: string) => void;

type ActionOutcome = {
  success: boolean;
  message: string;
  screenshotPath?: string | null;
  rateLimited?: boolean;
};

export type ExecuteResult = {
  key?: string;
  sender: string;
  status: "success" | "failed" | "rate_limited" | "kept";
  method?: string;
  url?: string;
  urls?: string[];
  error?: string;
  cached?: boolean;
  attempts?: ActionResult[];
};

export type CandidateScanOptions = {
  limit?: number | null;
  includeReview?: boolean;
  rowLimit?: number | null;
  progressCallback?: (phase: string, processed: number, total: number, message: string) => void;
};

export type ProcessCandidateOptions = {
  browserHeadless?: boolean;
  browserSlowMoMs?: number;
  actionCache?: Map<string, ActionResult>;
  progressCallback?: ProgressCallback;
};

export type ProcessUnsubscribeListOptions = {
  dryRun?: boolean;
  execute?: boolean;
  yes?: boolean;
  candidateKeys?: Set<string>;
  includeReview?: boolean;
  browserHeadless?: boolean;
  browserSlowMoMs?: number;
};

function defaultConfigDir(): string {
  if (process.platform === "win32") return join(process.env.APPDATA ?? homedir(), "email-sort");
  return join(homedir(), ".config", "email-sort");
}

function configPath(): string {
  if (process.env.EMAIL_SORT_CONFIG) return resolve(process.env.EMAIL_SORT_CONFIG);
  const localPath = resolve("conf.toml");
  if (existsSync(localPath)) return localPath;
  return join(defaultConfigDir(), "conf.toml");
}

function readTomlText(): string {
  try {
    return readFileSync(configPath(), "utf8");
  } catch {
    return "";
  }
}

function expandHome(path: string): string {
  return path.replace(/^~(?=$|\/|\\)/, homedir());
}

function readTomlString(key: string): string | null {
  const match = readTomlText().match(new RegExp(`^\\s*${key}\\s*=\\s*["']([^"']+)["']`, "m"));
  return match?.[1] ?? null;
}

function tomlSection(section: string): string {
  const match = readTomlText().match(new RegExp(`\\[${section}\\]([\\s\\S]*?)(?:\\n\\[|$)`));
  return match?.[1] ?? "";
}

function readTomlSectionString(section: string, key: string): string | null {
  const match = tomlSection(section).match(new RegExp(`^\\s*${key}\\s*=\\s*["']([^"']+)["']`, "m"));
  return match?.[1] ?? null;
}

function readTomlSectionNumber(section: string, key: string, fallback: number): number {
  const match = tomlSection(section).match(new RegExp(`^\\s*${key}\\s*=\\s*(\\d+)`, "m"));
  return match ? Number(match[1]) : fallback;
}

function readTomlSectionArray(section: string, key: string): string[] {
  const match = tomlSection(section).match(new RegExp(`^\\s*${key}\\s*=\\s*\\[([^\\]]*)\\]`, "m"));
  if (!match) return [];
  return [...match[1].matchAll(/["']([^"']+)["']/g)].map((item) => item[1]);
}

export function dbPath(): string {
  if (process.env.EMAIL_SORT_DB) return resolve(process.env.EMAIL_SORT_DB);
  const configuredDataDir = readTomlString("data_dir");
  if (configuredDataDir) return join(resolve(expandHome(configuredDataDir)), "emails.db");
  return join(dirname(configPath()), "data", "emails.db");
}

function configDir(): string {
  return dirname(configPath());
}

function safeSenderPatterns(): string[] {
  return readTomlSectionArray("unsubscribe", "safe_senders");
}

function safeSender(sender: string): boolean {
  const lower = sender.toLowerCase();
  return safeSenderPatterns().some((pattern) => {
    try {
      return new RegExp(pattern, "i").test(lower);
    } catch {
      return lower.includes(pattern.toLowerCase());
    }
  });
}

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
      ON emails(date DESC, sender, sender_domain)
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

export function extractUrls(listUnsubscribe: string | null | undefined): { httpUrls: string[]; mailtos: string[] } {
  if (!listUnsubscribe) return { httpUrls: [], mailtos: [] };
  const values = listUnsubscribe.match(/<([^>]+)>/g)?.map((value) => value.slice(1, -1)) ?? listUnsubscribe.split(/\s*,\s*/);
  const httpUrls = values.filter((value) => value.trim().toLowerCase().startsWith("http")).map((value) => value.trim());
  const mailtos = values.filter((value) => value.trim().toLowerCase().startsWith("mailto:")).map((value) => value.trim());
  return { httpUrls: unique(httpUrls), mailtos: unique(mailtos) };
}

export function unique(values: Iterable<unknown>): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const value of values) {
    const normalized = String(value ?? "").trim();
    if (!normalized || seen.has(normalized)) continue;
    seen.add(normalized);
    out.push(normalized);
  }
  return out;
}

export function candidateKey(sender: string, senderDomain: string | null | undefined): string {
  return `${(sender || "").toLowerCase()}|${(senderDomain ?? "").toLowerCase()}`;
}

function effectiveCategory(row: EmailRow): string {
  if (row.rule_source === "manual-correction" && row.rule_category) return row.rule_category;
  return row.category ?? row.rule_category ?? row.heuristic_category ?? "";
}

function effectiveAction(row: EmailRow): string {
  if (row.rule_source === "manual-correction" && row.rule_action) return row.rule_action;
  return row.action ?? row.rule_action ?? row.heuristic_action ?? "";
}

function textMatchesAny(text: string, patterns: RegExp[]): boolean {
  return patterns.some((pattern) => pattern.test(text));
}

function messageLanguage(row: EmailRow): string {
  return (row.language ?? "").trim().toLowerCase();
}

function messageInSpamFolder(row: EmailRow): boolean {
  const labels = `${row.provider_id ?? ""}\n${row.mailbox_ids ?? ""}\n${row.keywords ?? ""}`;
  return textMatchesAny(labels, SPAM_FOLDER_PATTERNS);
}

function messageUnsubscribeSignal(row: EmailRow): boolean {
  const { httpUrls, mailtos } = extractUrls(row.list_unsubscribe);
  return httpUrls.length > 0 || mailtos.length > 0 || parseBodyUrls(row.body_unsubscribe_links).length > 0;
}

function messageProtected(row: EmailRow): boolean {
  const category = effectiveCategory(row);
  const action = effectiveAction(row);
  const text = `${row.subject ?? ""}\n${row.snippet ?? ""}`;
  if (PROTECTED_ACTIONS.has(action) || category === "Security" || category === "Shipping") return true;
  if (PROTECTED_CATEGORIES.has(category) && !UNWANTED_ACTIONS.has(action)) return true;
  return textMatchesAny(text, TRANSACTIONAL_PATTERNS);
}

function messageUnwanted(row: EmailRow): boolean {
  const category = effectiveCategory(row);
  const action = effectiveAction(row);
  const text = `${row.subject ?? ""}\n${row.snippet ?? ""}`;
  if (UNWANTED_ACTIONS.has(action) || UNWANTED_CATEGORIES.has(category)) return true;
  if (row.is_digest && messageUnsubscribeSignal(row)) return true;
  return REVIEW_CATEGORIES.has(category) && textMatchesAny(text, MARKETING_PATTERNS);
}

function recommendation(rows: EmailRow[]): { status: string; selected: boolean; reason: string } {
  const total = rows.length;
  const unwanted = rows.filter(messageUnwanted).length;
  const protectedCount = rows.filter(messageProtected).length;
  const spamFolder = rows.filter(messageInSpamFolder).length;
  const nonEnglish = rows.filter((row) => !["", "en"].includes(messageLanguage(row))).length;
  const linked = rows.filter(messageUnsubscribeSignal).length;
  const unwantedRatio = total ? unwanted / total : 0;
  const linkRatio = total ? linked / total : 0;
  if (nonEnglish) return { status: "non-english", selected: false, reason: `${nonEnglish}/${total} message(s) are not English; handle separately` };
  if (spamFolder) return { status: "spam-folder", selected: false, reason: `${spamFolder}/${total} message(s) are already caught by spam/junk filters` };
  if (protectedCount) return { status: "review", selected: false, reason: `mixed sender: ${protectedCount} transactional/account-like message(s) found` };
  if (!unwanted) return { status: "review", selected: false, reason: "unsubscribe link found but messages are not clearly marketing" };
  if (unwantedRatio >= 0.8 && linkRatio >= 0.5) return { status: "recommended", selected: false, reason: `${unwanted}/${total} recent messages look promotional` };
  if (unwantedRatio >= 0.5) return { status: "review", selected: false, reason: `${unwanted}/${total} messages look promotional; review first` };
  return { status: "review", selected: false, reason: "insufficient marketing-only evidence" };
}

export function applyRequest(candidate: Candidate, request: RequestRow | undefined): Candidate {
  candidate.status = candidate.base_status;
  candidate.selected = candidate.base_selected;
  candidate.reason = candidate.base_reason;
  candidate.unsubscribe_request = request;
  if (!request) return candidate;
  candidate.selected = false;
  if (request.status === "success") {
    candidate.status = "unsubscribed";
    candidate.reason = `unsubscribe already succeeded via ${request.method ?? "unknown"}`;
  } else if (request.status === "kept") {
    candidate.status = "kept";
    candidate.reason = "marked keep; do not unsubscribe";
  } else if (retryableRequestFailure(request)) {
    candidate.status = candidate.base_status;
    candidate.reason = `previous attempt hit a temporary limit/error; retry allowed: ${request.error_message ?? "unsubscribe was not completed"}`;
  } else {
    candidate.status = "attempted-failed";
    candidate.reason = request.error_message ?? "unsubscribe was already attempted";
  }
  return candidate;
}

function retryableRequestFailure(request: RequestRow): boolean {
  const message = `${request.status ?? ""}\n${request.error_message ?? ""}`.toLowerCase();
  return (
    message.includes("rate limit") ||
    message.includes("rate_limited") ||
    message.includes("http 429") ||
    message.includes("timed out") ||
    message.includes("timeout") ||
    message.includes("browser executable unavailable") ||
    message.includes("executable doesn't exist")
  );
}

export function applyRequestHistory(candidates: Candidate[]): Candidate[] {
  const db = openDb();
  try {
    const history = latestRequests(db);
    for (const candidate of candidates) applyRequest(candidate, history.get(candidate.key));
    return candidates;
  } finally {
    db.close();
  }
}

function parseBodyUrls(value: string | null): string[] {
  if (!value) return [];
  try {
    const parsed = JSON.parse(value) as unknown;
    return collectUrls(parsed);
  } catch {
    return collectUrls(value);
  }
}

function collectUrls(value: unknown): string[] {
  if (typeof value === "string") {
    return unique([...value.matchAll(/https?:\/\/[^\s"'<>),\]]+/gi)].map((match) => match[0].replace(/[.,;:]+$/, "")));
  }
  if (Array.isArray(value)) return unique(value.flatMap((item) => collectUrls(item)));
  if (value && typeof value === "object") return unique(Object.values(value as Record<string, unknown>).flatMap((item) => collectUrls(item)));
  return [];
}

export function unsubscribeCandidates(options: CandidateScanOptions = {}): Candidate[] {
  const { limit = null, includeReview = false, rowLimit = null, progressCallback } = options;
  const db = openDb();
  try {
    const history = latestRequests(db);
    const params = rowLimit === null ? [] : [Number(rowLimit)];
    if (progressCallback) progressCallback("query", 0, rowLimit ?? 0, "Querying unsubscribe-linked emails");
    const rawRows = db
      .prepare(
        `
        SELECT id, source, provider_id, message_id, sender, sender_domain, subject, date, snippet,
               summary, list_unsubscribe, list_unsubscribe_post, body_unsubscribe_links,
               COALESCE(
                 CASE WHEN rule_source = 'manual-correction' THEN rule_category END,
                 category, rule_category, heuristic_category
               ) AS category,
               COALESCE(
                 CASE WHEN rule_source = 'manual-correction' THEN rule_action END,
                 action, rule_action, heuristic_action
               ) AS action,
               category AS llm_category, action AS llm_action,
               rule_category, rule_action, rule_source,
               heuristic_category, heuristic_action, is_digest,
               language, mailbox_ids, keywords
        FROM ${EMAIL_TABLE}
        WHERE sender IS NOT NULL AND sender != ''
          AND (list_unsubscribe IS NOT NULL OR body_unsubscribe_links IS NOT NULL)
          AND (dmarc_fail = 0 OR dmarc_arc_override = 1)
        ORDER BY date DESC, sender
        ${rowLimit === null ? "" : "LIMIT ?"}
        `,
      )
      .all(...params) as EmailRow[];
    const rows = rawRows.filter(messageUnsubscribeSignal);
    if (progressCallback) progressCallback("group", 0, rows.length, `Grouping ${rows.length} email rows by sender`);
    const groups = new Map<string, EmailRow[]>();
    for (const [index, row] of rows.entries()) {
      if (!safeSender(row.sender)) {
        const key = candidateKey(row.sender, row.sender_domain);
        const group = groups.get(key) ?? [];
        group.push(row);
        groups.set(key, group);
      }
      if (progressCallback && (index + 1 === rows.length || (index + 1) % 100 === 0)) {
        progressCallback("group", index + 1, rows.length, "Grouping email rows by sender");
      }
    }
    const candidates: Candidate[] = [];
    const grouped = [...groups.entries()];
    if (progressCallback) progressCallback("score", 0, grouped.length, `Scoring ${grouped.length} sender candidates`);
    for (const [index, [key, group]] of grouped.entries()) {
      group.sort((a, b) => String(b.date ?? "").localeCompare(String(a.date ?? "")));
      const rec = recommendation(group);
      const representative = group.find(messageUnwanted) ?? group[0];
      if (!representative) continue;
      const categories = unique(group.map(effectiveCategory).filter(Boolean)).sort();
      const actions = unique(group.map(effectiveAction).filter(Boolean)).sort();
      const sources = unique(group.map((row) => (row.source ?? "").toLowerCase()).filter(Boolean)).sort();
      const rfc8058PostUrls: string[] = [];
      const listHttpUrls: string[] = [];
      const listMailtos: string[] = [];
      const bodyUnsubscribeUrls: string[] = [];
      for (const row of group) {
        const { httpUrls, mailtos } = extractUrls(row.list_unsubscribe);
        if ((row.list_unsubscribe_post ?? "").includes("List-Unsubscribe=One-Click")) rfc8058PostUrls.push(...httpUrls);
        listHttpUrls.push(...httpUrls);
        listMailtos.push(...mailtos);
        bodyUnsubscribeUrls.push(...parseBodyUrls(row.body_unsubscribe_links));
      }
      const candidate: Candidate = {
        key,
        sender: representative.sender,
        sender_domain: representative.sender_domain ?? "",
        source: representative.source ?? "",
        sources: sources.join(", "),
        status: rec.status,
        selected: rec.selected,
        reason: rec.reason,
        base_status: rec.status,
        base_selected: rec.selected,
        base_reason: rec.reason,
        category: effectiveCategory(representative),
        action: effectiveAction(representative),
        categories: categories.join(", "),
        actions: actions.join(", "),
        languages: unique(group.map((row) => messageLanguage(row) || "unknown")).sort().join(", "),
        latest_date: group[0]?.date ?? "",
        latest_subject: group[0]?.subject ?? "",
        latest_message_id: group[0]?.message_id ?? group[0]?.provider_id ?? "",
        message_count: group.length,
        unwanted_count: group.filter(messageUnwanted).length,
        protected_count: group.filter(messageProtected).length,
        spam_folder_count: group.filter(messageInSpamFolder).length,
        non_english_count: group.filter((row) => !["", "en"].includes(messageLanguage(row))).length,
        list_unsubscribe: representative.list_unsubscribe,
        list_unsubscribe_post: representative.list_unsubscribe_post,
        body_unsubscribe_links: representative.body_unsubscribe_links,
        rfc8058_post_urls: unique(rfc8058PostUrls),
        list_http_urls: unique(listHttpUrls),
        list_mailtos: unique(listMailtos),
        body_unsubscribe_urls: unique(bodyUnsubscribeUrls),
        examples: group.slice(0, 5),
      };
      applyRequest(candidate, history.get(key));
      if (includeReview || candidate.status === "recommended") candidates.push(candidate);
      if (progressCallback && (index + 1 === grouped.length || (index + 1) % 25 === 0)) {
        progressCallback("score", index + 1, grouped.length, "Scoring senders");
      }
    }
    candidates.sort((a, b) => {
      const score = (item: Candidate): number =>
        Number(item.status === "recommended") * 10_000 +
        Number(item.status === "review") * 1_000 +
        (item.status === "spam-folder" || item.status === "non-english" ? 0 : 100) +
        item.unwanted_count;
      return score(b) - score(a) || b.latest_date.localeCompare(a.latest_date);
    });
    return limit === null ? candidates : candidates.slice(0, limit);
  } finally {
    db.close();
  }
}

export function actionKey(method: string, url: string): string {
  return `${method}\u0000${url}`;
}

function dedupeActions(actions: Array<[string, string]>): Array<[string, string]> {
  const seen = new Set<string>();
  const deduped: Array<[string, string]> = [];
  for (const [method, url] of actions) {
    const key = actionKey(method, url);
    if (!url || seen.has(key)) continue;
    seen.add(key);
    deduped.push([method, url]);
  }
  return deduped;
}

export function representativeUrls(values: Iterable<unknown>): string[] {
  const byFamily = new Map<string, string>();
  for (const url of unique(values)) {
    const family = unsubscribeUrlFamily(url);
    if (!byFamily.has(family)) byFamily.set(family, url);
  }
  return [...byFamily.values()].slice(0, MAX_ACTION_URLS_PER_METHOD);
}

function unsubscribeUrlFamily(url: string): string {
  try {
    const parsed = new URL(url);
    if (parsed.protocol === "mailto:") {
      const recipient = parsed.pathname.toLowerCase();
      const domain = recipient.includes("@") ? recipient.split("@").at(-1) : recipient;
      return `mailto:${domain ?? recipient}`;
    }
    const path = parsed.pathname
      .split("/")
      .map((segment) => (tokenLikeValue(segment) ? ":token" : segment.toLowerCase()))
      .join("/");
    const queryKeys = [...parsed.searchParams.keys()].sort().join("&");
    return `${parsed.protocol}//${parsed.hostname.toLowerCase()}${path}${queryKeys ? `?${queryKeys}` : ""}`;
  } catch {
    return url;
  }
}

function tokenLikeValue(value: string): boolean {
  const decoded = decodeURIComponent(value).trim();
  if (!decoded) return false;
  if (/^[0-9a-f]{8}-[0-9a-f-]{13,}$/i.test(decoded)) return true;
  if (/^\d{6,}$/.test(decoded)) return true;
  if (decoded.length >= 20 && /^[A-Za-z0-9._~+/=-]+$/.test(decoded)) return true;
  return false;
}

function countByMethod(actions: Array<[string, string]>): string {
  const counts = new Map<string, number>();
  for (const [method] of actions) counts.set(method, (counts.get(method) ?? 0) + 1);
  return [...counts.entries()].map(([method, count]) => `${methodLabel(method)}: ${count}`).join(", ") || "none";
}

function ipv6Bytes(address: string): number[] | null {
  const normalized = address.toLowerCase().split("%", 1)[0];
  const [head = "", tail = ""] = normalized.split("::");
  if (normalized.split("::").length > 2) return null;
  const parsePart = (part: string): number[] => {
    if (!part) return [];
    const pieces = part.split(":");
    const out: number[] = [];
    for (const piece of pieces) {
      if (piece.includes(".")) {
        const octets = piece.split(".").map(Number);
        if (octets.length !== 4 || octets.some((octet) => !Number.isInteger(octet) || octet < 0 || octet > 255)) return [];
        out.push((octets[0] << 8) | octets[1], (octets[2] << 8) | octets[3]);
      } else {
        const value = Number.parseInt(piece, 16);
        if (!piece || !Number.isInteger(value) || value < 0 || value > 0xffff) return [];
        out.push(value);
      }
    }
    return out;
  };
  const headParts = parsePart(head);
  const tailParts = parsePart(tail);
  const missing = 8 - headParts.length - tailParts.length;
  if (missing < 0 || (!normalized.includes("::") && missing !== 0)) return null;
  const words = [...headParts, ...Array.from({ length: missing }, () => 0), ...tailParts];
  if (words.length !== 8) return null;
  return words.flatMap((word) => [word >> 8, word & 0xff]);
}

function bytesMatchPrefix(bytes: number[], prefix: number[], bits: number): boolean {
  const fullBytes = Math.floor(bits / 8);
  const remainingBits = bits % 8;
  for (let index = 0; index < fullBytes; index += 1) {
    if (bytes[index] !== prefix[index]) return false;
  }
  if (!remainingBits) return true;
  const mask = 0xff << (8 - remainingBits);
  return (bytes[fullBytes] & mask) === (prefix[fullBytes] & mask);
}

function nonGlobalIp(address: string): boolean {
  if (isIP(address) === 4) {
    const [a = 0, b = 0, c = 0] = address.split(".").map(Number);
    return (
      a === 0 ||
      a === 10 ||
      a === 127 ||
      a >= 224 ||
      (a === 100 && b >= 64 && b <= 127) ||
      (a === 169 && b === 254) ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 192 && b === 0 && c === 0) ||
      (a === 192 && b === 0 && c === 2) ||
      (a === 192 && b === 168) ||
      (a === 198 && [18, 19].includes(b)) ||
      (a === 198 && b === 51 && c === 100) ||
      (a === 203 && b === 0 && c === 113)
    );
  }
  if (isIP(address) === 6) {
    const bytes = ipv6Bytes(address);
    if (!bytes) return true;
    const ranges: Array<[number[], number]> = [
      [ipv6Bytes("::")!, 128],
      [ipv6Bytes("::1")!, 128],
      [ipv6Bytes("::ffff:0:0")!, 96],
      [ipv6Bytes("64:ff9b:1::")!, 48],
      [ipv6Bytes("100::")!, 64],
      [ipv6Bytes("2001::")!, 23],
      [ipv6Bytes("2001:2::")!, 48],
      [ipv6Bytes("2001:db8::")!, 32],
      [ipv6Bytes("2002::")!, 16],
      [ipv6Bytes("3fff::")!, 20],
      [ipv6Bytes("fc00::")!, 7],
      [ipv6Bytes("fe80::")!, 10],
      [ipv6Bytes("ff00::")!, 8],
    ];
    return ranges.some(([prefix, bits]) => bytesMatchPrefix(bytes, prefix, bits));
  }
  return true;
}

export async function safeHttpsUrl(url: string): Promise<{ safe: boolean; reason?: string }> {
  try {
    const parsed = new URL(url);
    if (parsed.protocol !== "https:") return { safe: false, reason: "only https URLs are allowed" };
    const hostname = parsed.hostname.replace(/^\[|\]$/g, "");
    const addresses = await Promise.race([
      lookup(hostname, { all: true }),
      sleep(URL_SAFETY_TIMEOUT_MS).then(() => {
        throw new Error(`DNS lookup timed out after ${URL_SAFETY_TIMEOUT_MS / 1000}s`);
      }),
    ]);
    for (const address of addresses) {
      if (nonGlobalIp(address.address)) {
        return { safe: false, reason: `blocked non-global address ${address.address}` };
      }
    }
    return { safe: true };
  } catch (error) {
    return { safe: false, reason: errorMessage(error) };
  }
}

function logUrl(url: string): string {
  try {
    const parsed = new URL(url);
    return `${parsed.protocol}//${parsed.host}${parsed.pathname}${parsed.search ? "?..." : ""}`;
  } catch {
    return url;
  }
}

function redirectInit(init: RequestInit, status: number): RequestInit {
  if (status !== 303 && !(["POST", "PUT", "PATCH"].includes(String(init.method ?? "GET").toUpperCase()) && [301, 302].includes(status))) {
    return init;
  }
  const headers = new Headers(init.headers);
  headers.delete("content-type");
  return {
    ...init,
    method: "GET",
    body: undefined,
    headers,
  };
}

function fetchHeaders(initHeaders: RequestInit["headers"]): Headers {
  const headers = new Headers(FETCH_DEFAULT_HEADERS);
  const provided = new Headers(initHeaders);
  for (const [key, value] of provided) headers.set(key, value);
  return headers;
}

function retryAfterMs(value: string | null): number | null {
  if (!value) return null;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, MAX_REMOTE_RETRY_AFTER_MS);
  const dateMs = Date.parse(value);
  if (!Number.isNaN(dateMs)) return Math.min(Math.max(0, dateMs - Date.now()), MAX_REMOTE_RETRY_AFTER_MS);
  return null;
}

async function responseTextSnippet(response: Response): Promise<string> {
  const contentType = response.headers.get("content-type") ?? "";
  if (contentType && !/(text|html|json|xml|javascript|x-www-form-urlencoded)/i.test(contentType)) return "";
  try {
    return (await response.text()).slice(0, RESPONSE_TEXT_SNIPPET_LIMIT);
  } catch {
    return "";
  }
}

async function requestWithBackoff(url: string, init: RequestInit, progress?: ProgressCallback): Promise<Response> {
  let lastError: unknown;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    let delayMs = 2 ** attempt * 1000 + Math.random() * 250;
    try {
      let currentUrl = url;
      let currentInit: RequestInit = { ...init, headers: fetchHeaders(init.headers) };
      for (let redirectCount = 0; redirectCount <= 10; redirectCount += 1) {
        progress?.(`HTTP attempt ${attempt + 1}/4 ${String(currentInit.method ?? "GET")} ${logUrl(currentUrl)}`);
        const response = await fetch(currentUrl, {
          ...currentInit,
          redirect: "manual",
          signal: AbortSignal.timeout(FETCH_ATTEMPT_TIMEOUT_MS),
        });
        progress?.(`HTTP ${response.status} from ${logUrl(currentUrl)}`);
        if (response.status >= 300 && response.status < 400) {
          const location = response.headers.get("location");
          if (!location) return response;
          const nextUrl = new URL(location, currentUrl).href;
          progress?.(`Validating redirect ${redirectCount + 1}/10 to ${logUrl(nextUrl)}`);
          const safe = await safeHttpsUrl(nextUrl);
          if (!safe.safe) throw new Error(`unsafe redirect target: ${safe.reason ?? "unknown"}`);
          currentUrl = nextUrl;
          currentInit = redirectInit(currentInit, response.status);
          continue;
        }
        if (![429, 500, 502, 503, 504].includes(response.status)) return response;
        lastError = new Error(`HTTP ${response.status}`);
        delayMs = retryAfterMs(response.headers.get("retry-after")) ?? delayMs;
        progress?.(`Retryable HTTP ${response.status}; backing off before retry`);
        break;
      }
      if (lastError === undefined) lastError = new Error("too many redirects");
    } catch (error) {
      lastError = error;
      progress?.(`HTTP attempt ${attempt + 1}/4 failed: ${errorMessage(error)}`);
    }
    await sleep(delayMs);
  }
  throw lastError instanceof Error ? lastError : new Error(String(lastError));
}

async function safeFetchOutcome(url: string, init: RequestInit, successStatus: (status: number) => boolean, progress?: ProgressCallback): Promise<ActionOutcome> {
  progress?.(`Validating URL safety for ${logUrl(url)}`);
  const safe = await safeHttpsUrl(url);
  if (!safe.safe) {
    progress?.(`URL blocked before request: ${safe.reason ?? "unsafe URL"}`);
    return { success: false, message: safe.reason ?? "unsafe URL" };
  }
  progress?.(`URL safety passed for ${logUrl(url)}`);
  try {
    const response = await requestWithBackoff(url, init, progress);
    const text = await responseTextSnippet(response);
    if (text && hasSuccessText(text)) return { success: true, message: `HTTP ${response.status}; unsubscribe success text found` };
    if (response.status === 429) return { success: false, message: "remote rate limited (HTTP 429)", rateLimited: true };
    return { success: successStatus(response.status), message: `HTTP ${response.status}` };
  } catch (error) {
    const message = errorMessage(error);
    if (message.includes("HTTP 429")) return { success: false, message: "remote rate limited (HTTP 429)", rateLimited: true };
    return { success: false, message };
  }
}

export async function rfc8058Post(url: string, progress?: ProgressCallback): Promise<ActionOutcome> {
  const parsed = new URL(url);
  return safeFetchOutcome(
    url,
    {
      method: "POST",
      body: "List-Unsubscribe=One-Click",
      headers: { "Content-Type": "application/x-www-form-urlencoded", Origin: parsed.origin, Referer: `${parsed.origin}/` },
      redirect: "follow",
    },
    (status) => status < 300,
    progress,
  );
}

export async function httpGet(url: string, progress?: ProgressCallback): Promise<ActionOutcome> {
  return safeFetchOutcome(url, { method: "GET", redirect: "follow" }, (status) => status < 400, progress);
}

export function isUnsubscribeClickText(text: string): boolean {
  const normalized = text.replace(/\s+/g, " ").trim().toLowerCase();
  if (!normalized) return false;
  if (NEGATIVE_CLICK_TEXT.some((term) => normalized.includes(term))) return false;
  return CLICK_TEXT.some((term) => normalized.includes(term));
}

export function hasSuccessText(text: string): boolean {
  const normalized = text.replace(/\s+/g, " ").trim().toLowerCase();
  return SUCCESS_TEXT.some((term) => normalized.includes(term));
}

function frontmostAppName(): string | null {
  if (platform() !== "darwin") return null;
  const result = spawnSync("/usr/bin/osascript", ["-e", 'tell application "System Events" to get name of first application process whose frontmost is true'], {
    encoding: "utf8",
    timeout: 2000,
  });
  return result.stdout?.trim() || null;
}

function restoreFocus(appName: string | null): void {
  if (!appName || platform() !== "darwin") return;
  const escaped = appName.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
  spawnSync("/usr/bin/osascript", ["-e", `tell application "${escaped}" to activate`], {
    encoding: "utf8",
    timeout: 2000,
  });
}

function browserLaunchErrorMessage(errors: Array<[string, string]>): string {
  const details = errors.map(([label, message]) => `${label}: ${message.split("\n")[0]}`).join("; ");
  return `Playwright browser executable unavailable; install it with \`npx playwright install chromium\` or install Google Chrome. Tried bundled Chromium and installed browser channels. ${details}`;
}

async function launchBrowser(headless: boolean, slowMoMs: number): Promise<Browser> {
  const baseOptions = { headless, slowMo: slowMoMs, args: BROWSER_LAUNCH_ARGS };
  const launchAttempts: Array<[string, object]> = [
    ["bundled Chromium", {}],
    ["installed Chrome", { channel: "chrome" }],
    ["installed Microsoft Edge", { channel: "msedge" }],
  ];
  const errors: Array<[string, string]> = [];
  for (const [label, extraOptions] of launchAttempts) {
    try {
      return await chromium.launch({ ...baseOptions, ...extraOptions });
    } catch (error) {
      errors.push([label, errorMessage(error)]);
    }
  }
  throw new Error(browserLaunchErrorMessage(errors));
}

async function safePageText(page: Page): Promise<string> {
  return page.locator("body").innerText({ timeout: BROWSER_BODY_TIMEOUT_MS }).catch(() => "");
}

async function controlText(control: Locator): Promise<string> {
  const pieces: string[] = [];
  for (const attribute of ["value", "aria-label", "title", "alt"]) {
    const value = await control.getAttribute(attribute).catch(() => null);
    if (value) pieces.push(value);
  }
  const text = await control.innerText({ timeout: 1000 }).catch(() => "");
  if (text) pieces.push(text);
  return pieces.join(" ");
}

async function clickControlIfReady(control: Locator): Promise<boolean> {
  try {
    if (!(await control.isVisible({ timeout: 1000 }))) return false;
    if (!(await control.isEnabled({ timeout: 1000 }))) return false;
    await control.click({ timeout: BROWSER_CLICK_TIMEOUT_MS });
    return true;
  } catch {
    return false;
  }
}

async function clickFirstUnsubscribeControl(page: Page): Promise<boolean> {
  const controls = page.locator("button, input[type=submit], input[type=button], a, [role=button]");
  const controlCount = Math.min(await controls.count().catch(() => 0), BROWSER_CONTROL_SCAN_LIMIT);
  for (let index = 0; index < controlCount; index += 1) {
    const control = controls.nth(index);
    if (!isUnsubscribeClickText(await controlText(control))) continue;
    if (await clickControlIfReady(control)) return true;
  }

  const forms = page.locator("form");
  const formCount = Math.min(await forms.count().catch(() => 0), BROWSER_CONTROL_SCAN_LIMIT);
  for (let index = 0; index < formCount; index += 1) {
    const form = forms.nth(index);
    const formText = await form.innerText({ timeout: 1000 }).catch(() => "");
    if (!isUnsubscribeClickText(formText)) continue;
    const submitControls = form.locator("button, input[type=submit], input[type=button]");
    const submitCount = Math.min(await submitControls.count().catch(() => 0), BROWSER_CONTROL_SCAN_LIMIT);
    for (let submitIndex = 0; submitIndex < submitCount; submitIndex += 1) {
      const submitControl = submitControls.nth(submitIndex);
      const text = await controlText(submitControl);
      if (text && NEGATIVE_CLICK_TEXT.some((term) => text.toLowerCase().includes(term))) continue;
      if (await clickControlIfReady(submitControl)) return true;
    }
  }
  return false;
}

export async function browserUnsubscribe(
  url: string,
  senderDomain: string,
  headless = true,
  slowMoMs = 0,
  progress?: ProgressCallback,
): Promise<{ success: boolean; message: string; screenshotPath?: string | null }> {
  progress?.(`Browser fallback validating URL safety for ${logUrl(url)}`);
  const safe = await safeHttpsUrl(url);
  if (!safe.safe) {
    progress?.(`Browser fallback blocked before launch: ${safe.reason ?? "unsafe URL"}`);
    return { success: false, message: safe.reason ?? "unsafe URL" };
  }
  const previousApp = headless ? null : frontmostAppName();
  let browser: Browser | null = null;
  let context: BrowserContext | null = null;
  let screenshotPath: string | null = null;
  try {
    progress?.(`Launching ${headless ? "headless" : "visible"} browser`);
    browser = await launchBrowser(headless, slowMoMs);
    restoreFocus(previousApp);
    context = await browser.newContext({ serviceWorkers: "block" });
    await context.route("**/*", async (route) => {
      const safeRequest = await safeHttpsUrl(route.request().url());
      if (!safeRequest.safe) {
        await route.abort("blockedbyclient");
        return;
      }
      await route.continue();
    });
    const page = await context.newPage();
    context.on("page", (newPage) => {
      if (newPage === page || newPage.isClosed()) return;
      void newPage.close().catch(() => undefined);
    });
    progress?.(`Browser navigating to ${logUrl(url)} (timeout ${BROWSER_GOTO_TIMEOUT_MS / 1000}s)`);
    await page.goto(url, { waitUntil: "domcontentloaded", timeout: BROWSER_GOTO_TIMEOUT_MS });
    const finalUrlSafe = await safeHttpsUrl(page.url());
    if (!finalUrlSafe.safe) return { success: false, message: `unsafe redirect target: ${finalUrlSafe.reason ?? "unknown"}` };
    progress?.(`Browser loaded ${logUrl(page.url())}; waiting briefly for quiet network`);
    restoreFocus(previousApp);
    await page.waitForLoadState("networkidle", { timeout: BROWSER_IDLE_TIMEOUT_MS }).catch(() => undefined);
    let bodyText = await safePageText(page);
    const proofDir = join(configDir(), "unsubscribe_proofs_ts");
    mkdirSync(proofDir, { recursive: true });
    const safeDomain = senderDomain.replace(/[^A-Za-z0-9_.-]/g, "_") || "unknown";
    screenshotPath = join(proofDir, `${safeDomain}_${Date.now()}.png`);
    if (hasSuccessText(bodyText)) {
      progress?.("Browser page already shows unsubscribe success text; saving proof screenshot");
      await page.screenshot({ path: screenshotPath, fullPage: true }).catch(() => undefined);
      return { success: true, message: "already showed unsubscribe success", screenshotPath };
    }
    let clicked = false;
    for (let i = 0; i < 2; i += 1) {
      progress?.(`Browser scanning page controls for unsubscribe action (pass ${i + 1}/2)`);
      const clickedThisRound = await clickFirstUnsubscribeControl(page);
      if (!clickedThisRound) break;
      restoreFocus(previousApp);
      clicked = true;
      progress?.("Browser clicked unsubscribe control; waiting for result");
      await page.waitForLoadState("networkidle", { timeout: BROWSER_IDLE_TIMEOUT_MS }).catch(() => undefined);
      bodyText = await safePageText(page);
      if (hasSuccessText(bodyText)) {
        progress?.("Browser found unsubscribe success text after click; saving proof screenshot");
        await page.screenshot({ path: screenshotPath, fullPage: true }).catch(() => undefined);
        return { success: true, message: "unsubscribe success text found", screenshotPath };
      }
    }
    progress?.("Browser saving final proof screenshot");
    await page.screenshot({ path: screenshotPath, fullPage: true }).catch(() => undefined);
    if (clicked) return { success: true, message: "clicked unsubscribe control; success text not found", screenshotPath };
    return { success: false, message: "no confirmation element found", screenshotPath };
  } catch (error) {
    return { success: false, message: errorMessage(error), screenshotPath };
  } finally {
    await context?.close().catch(() => undefined);
    await browser?.close().catch(() => undefined);
    restoreFocus(previousApp);
  }
}

function smtpConfig(): { host: string; port: number; username: string; password: string } | null {
  const host = readTomlSectionString("smtp", "host");
  const username = readTomlSectionString("smtp", "username");
  const password = readTomlSectionString("smtp", "password");
  if (!host || !username || !password) return null;
  return {
    host,
    port: readTomlSectionNumber("smtp", "port", 465),
    username,
    password,
  };
}

function smtpCommand(socket: TLSSocket, command: string): void {
  socket.write(command.endsWith("\r\n") ? command : `${command}\r\n`);
}

async function smtpRead(socket: TLSSocket): Promise<string> {
  let buffer = "";
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      cleanup();
      socket.destroy(new Error("SMTP timeout"));
      reject(new Error("SMTP timeout"));
    }, 20_000);
    const onData = (chunk: Buffer): void => {
      buffer += chunk.toString("utf8");
      const lines = buffer.split(/\r?\n/).filter(Boolean);
      const last = lines.at(-1);
      if (last && /^\d{3} /.test(last)) {
        cleanup();
        resolve(buffer);
      }
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(error);
    };
    const cleanup = (): void => {
      clearTimeout(timeout);
      socket.off("data", onData);
      socket.off("error", onError);
    };
    socket.on("data", onData);
    socket.on("error", onError);
  });
}

async function smtpExpect(socket: TLSSocket, command: string | null, expected: number[]): Promise<string> {
  if (command !== null) smtpCommand(socket, command);
  const response = await smtpRead(socket);
  const code = Number(response.slice(0, 3));
  if (!expected.includes(code)) throw new Error(`SMTP ${response.trim()}`);
  return response;
}

function smtpMessage(from: string, to: string, subject: string, body: string): string {
  const normalizedBody = body.replace(/\r\n?/g, "\n").split("\n").map((line) => (line.startsWith(".") ? `.${line}` : line)).join("\r\n");
  return [
    `From: ${from}`,
    `To: ${to}`,
    `Subject: ${subject.replace(/\r?\n/g, " ")}`,
    "Content-Type: text/plain; charset=utf-8",
    "",
    normalizedBody,
    ".",
    "",
  ].join("\r\n");
}

function safeSmtpAddress(value: string, label: string): string {
  const address = value.trim();
  if (!address) throw new Error(`${label} is empty`);
  if (/[\r\n\x00<>;,]/.test(address) || /\s/.test(address)) {
    throw new Error(`${label} contains unsafe characters`);
  }
  if (!/^[^@]+@[^@]+$/.test(address)) throw new Error(`${label} is not a single email address`);
  return address;
}

async function smtpSendMail(config: { host: string; port: number; username: string; password: string }, to: string, subject: string, body: string): Promise<void> {
  const from = safeSmtpAddress(config.username, "SMTP username");
  const recipient = safeSmtpAddress(to, "mailto recipient");
  const socket = tlsConnect({ host: config.host, port: config.port, servername: config.host });
  socket.setTimeout(20_000);
  try {
    await new Promise<void>((resolve, reject) => {
      socket.once("secureConnect", resolve);
      socket.once("error", reject);
      socket.once("timeout", () => {
        socket.destroy(new Error("SMTP timeout"));
        reject(new Error("SMTP timeout"));
      });
    });
    await smtpExpect(socket, null, [220]);
    await smtpExpect(socket, "EHLO localhost", [250]);
    await smtpExpect(socket, "AUTH LOGIN", [334]);
    await smtpExpect(socket, Buffer.from(config.username).toString("base64"), [334]);
    await smtpExpect(socket, Buffer.from(config.password).toString("base64"), [235]);
    await smtpExpect(socket, `MAIL FROM:<${from}>`, [250]);
    await smtpExpect(socket, `RCPT TO:<${recipient}>`, [250, 251]);
    await smtpExpect(socket, "DATA", [354]);
    await smtpExpect(socket, smtpMessage(from, recipient, subject, body), [250]);
    await smtpExpect(socket, "QUIT", [221]).catch(() => "");
  } finally {
    socket.destroy();
  }
}

export async function mailtoUnsubscribe(mailto: string, progress?: ProgressCallback): Promise<{ success: boolean; message: string }> {
  const config = smtpConfig();
  if (!config) return { success: false, message: "mailto fallback requires [smtp] host, username, password" };
  try {
    const parsed = new URL(mailto);
    const recipient = safeSmtpAddress(decodeURIComponent(parsed.pathname), "mailto recipient");
    const subject = parsed.searchParams.get("subject") ?? "Unsubscribe";
    const body = parsed.searchParams.get("body") ?? "Please unsubscribe this address from future mailings.";
    progress?.(`Sending mailto unsubscribe to ${recipient} through configured SMTP host ${config.host}:${config.port}`);
    await smtpSendMail(config, recipient, subject, body);
    return { success: true, message: "SMTP unsubscribe request sent" };
  } catch (error) {
    return { success: false, message: errorMessage(error) };
  }
}

function checkLocalSafetyLimit(db: DatabaseSync): string | null {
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

function logAttempt(sender: string, url: string, method: string, status: string, screenshotPath: string | null, errorMessageValue: string | null): void {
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

function methodLabel(method: string): string {
  if (method === "rfc8058_post") return "RFC8058 one-click POST";
  if (method === "http_get") return "HTTP GET";
  if (method === "browser_agent") return "browser fallback";
  if (method === "mailto") return "mailto SMTP fallback";
  return method;
}

async function withActionTimeout<T>(promise: Promise<T>, method: string): Promise<T> {
  let timeout: NodeJS.Timeout | null = null;
  try {
    return await Promise.race([
      promise,
      new Promise<T>((_resolve, reject) => {
        timeout = setTimeout(() => {
          reject(new Error(`${methodLabel(method)} timed out after ${ACTION_TIMEOUT_MS / 1000}s`));
        }, ACTION_TIMEOUT_MS);
      }),
    ]);
  } finally {
    if (timeout) clearTimeout(timeout);
  }
}

export async function processCandidate(candidate: Candidate, options: ProcessCandidateOptions = {}): Promise<ExecuteResult> {
  const browserHeadless = options.browserHeadless ?? true;
  const browserSlowMoMs = options.browserSlowMoMs ?? 0;
  const actionCache = options.actionCache;
  const progress = options.progressCallback;
  let httpUrls = [...(candidate.list_http_urls ?? [])];
  const mailtos = [...(candidate.list_mailtos ?? [])];
  let bodyUrls = [...(candidate.body_unsubscribe_urls ?? [])];
  let rfc8058Urls = [...(candidate.rfc8058_post_urls ?? [])];
  if (!httpUrls.length && !mailtos.length) {
    const extracted = extractUrls(candidate.list_unsubscribe);
    httpUrls = extracted.httpUrls;
    mailtos.push(...extracted.mailtos);
  }
  if (!rfc8058Urls.length && (candidate.list_unsubscribe_post ?? "").includes("List-Unsubscribe=One-Click")) {
    rfc8058Urls = [...httpUrls];
  }
  if (!bodyUrls.length && candidate.body_unsubscribe_links) bodyUrls = parseBodyUrls(candidate.body_unsubscribe_links);

  const allRfc8058Urls = unique(rfc8058Urls);
  const allHttpUrls = unique(httpUrls);
  const allBrowserUrls = unique([...httpUrls, ...bodyUrls.filter((url) => url.startsWith("http"))]);
  const allMailtos = unique(mailtos);
  const actions: Array<[string, string]> = [];
  actions.push(...representativeUrls(allRfc8058Urls).map((url): [string, string] => ["rfc8058_post", url]));
  actions.push(...representativeUrls(allHttpUrls).map((url): [string, string] => ["http_get", url]));
  actions.push(...representativeUrls(allBrowserUrls).map((url): [string, string] => ["browser_agent", url]));
  actions.push(...representativeUrls(allMailtos).map((url): [string, string] => ["mailto", url]));

  const deduped = dedupeActions(actions);
  progress?.(
    `Candidate can try up to ${deduped.length} representative unsubscribe action(s): ${countByMethod(deduped)}.`,
  );
  const skippedCount = allRfc8058Urls.length + allHttpUrls.length + allBrowserUrls.length + allMailtos.length - deduped.length;
  if (skippedCount > 0) {
    progress?.(`Skipped ${skippedCount} older duplicate/historical unsubscribe token(s); trying newest representative URLs first.`);
  }
  const attempts: ActionResult[] = [];
  const errors: string[] = [];

  for (const [method, url] of deduped) {
    const key = actionKey(method, url);
    const cached = actionCache?.get(key);
    if (cached) {
      progress?.(`Reusing cached ${methodLabel(method)} result for ${logUrl(url)}: ${cached.status}${cached.message ? ` (${cached.message})` : ""}`);
      attempts.push({ ...cached, cached: true });
      if (cached.status === "success") return { sender: candidate.sender, status: "success", method, url, urls: method === "rfc8058_post" ? [url] : undefined, attempts, cached: true };
      errors.push(`${method} ${url}: cached ${cached.message ?? ""}`);
      continue;
    }

    const db = openDb();
    try {
      progress?.(`Checking local unsubscribe safety limits before ${methodLabel(method)}`);
      const limited = checkLocalSafetyLimit(db);
      if (limited) return { sender: candidate.sender, status: "rate_limited", error: limited, attempts };
    } finally {
      db.close();
    }

    let outcome: ActionOutcome;
    progress?.(`Starting ${methodLabel(method)} strategy for ${logUrl(url)} (watchdog ${ACTION_TIMEOUT_MS / 1000}s)`);
    try {
      if (method === "rfc8058_post") outcome = await withActionTimeout(rfc8058Post(url, progress), method);
      else if (method === "http_get") outcome = await withActionTimeout(httpGet(url, progress), method);
      else if (method === "browser_agent") outcome = await withActionTimeout(browserUnsubscribe(url, candidate.sender_domain, browserHeadless, browserSlowMoMs, progress), method);
      else outcome = await withActionTimeout(mailtoUnsubscribe(url, progress), method);
    } catch (error) {
      outcome = { success: false, message: errorMessage(error) };
    }
    progress?.(`${methodLabel(method)} finished with ${outcome.success ? "success" : "failure"}: ${outcome.message}`);

    const actionResult: ActionResult = {
      method,
      url,
      status: outcome.success ? "success" : "failed",
      message: outcome.message,
      screenshot_path: outcome.screenshotPath ?? null,
    };
    actionCache?.set(key, actionResult);
    attempts.push(actionResult);
    logAttempt(candidate.sender, url, method, actionResult.status, outcome.screenshotPath ?? null, outcome.message);

    if (outcome.rateLimited) {
      errors.push(`${method} ${url}: ${outcome.message}`);
      return { sender: candidate.sender, status: "rate_limited", error: outcome.message, attempts };
    }

    if (method === "rfc8058_post") {
      if (outcome.success) return { sender: candidate.sender, status: "success", method, url, urls: [url], attempts };
      errors.push(`${method} ${url}: ${outcome.message}`);
      continue;
    }
    if (outcome.success) return { sender: candidate.sender, status: "success", method, url, attempts };
    errors.push(`${method} ${url}: ${outcome.message}`);
  }

  if (!deduped.length) logAttempt(candidate.sender, "", "browser_agent", "needs_review", null, "no unsubscribe target found");
  return { sender: candidate.sender, status: "failed", error: errors.join("; ") || "no unsubscribe target found", attempts };
}

async function confirmExecution(count: number): Promise<boolean> {
  if (!process.stdin.isTTY) return false;
  const rl = createInterface({ input: process.stdin, output: process.stdout });
  try {
    const answer = await rl.question(`About to attempt unsubscribe for ${count} senders. Continue? [y/N] `);
    return ["y", "yes"].includes(answer.trim().toLowerCase());
  } finally {
    rl.close();
  }
}

export async function processUnsubscribeList(options: ProcessUnsubscribeListOptions = {}): Promise<object> {
  const dryRun = options.dryRun ?? !options.execute;
  const execute = options.execute ?? false;
  const candidates = unsubscribeCandidates({ includeReview: options.includeReview ?? false });
  const selected = options.candidateKeys
    ? candidates.filter((candidate) => options.candidateKeys?.has(candidate.key))
    : candidates;

  if (dryRun || !execute) {
    return { dry_run: true, total_found: selected.length, sample: selected.slice(0, 20) };
  }
  if (!options.yes && !(await confirmExecution(selected.length))) {
    return { cancelled: true, total_found: selected.length };
  }

  const results: ExecuteResult[] = [];
  const actionCache = new Map<string, ActionResult>();
  for (const candidate of selected) {
    const result = await processCandidate(candidate, {
      browserHeadless: options.browserHeadless ?? true,
      browserSlowMoMs: options.browserSlowMoMs ?? 0,
      actionCache,
    });
    result.key = candidate.key;
    results.push(result);
    if (result.status === "rate_limited") break;
    recordRequest(candidate, result);
  }
  return {
    attempted: results.length,
    successful: results.filter((result) => result.status === "success"),
    failed: results.filter((result) => result.status !== "success"),
  };
}

function parseCliArgs(argv: string[]): ProcessUnsubscribeListOptions {
  const options: ProcessUnsubscribeListOptions = {};
  const candidateKeys = new Set<string>();
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--dry-run") options.dryRun = true;
    else if (arg === "--execute") {
      options.execute = true;
      options.dryRun = false;
    } else if (arg === "--yes") options.yes = true;
    else if (arg === "--include-review") options.includeReview = true;
    else if (arg === "--show-browser") options.browserHeadless = false;
    else if (arg === "--browser-slow-mo-ms") options.browserSlowMoMs = Number(argv[++index] ?? "0");
    else if (arg === "--candidate-key") candidateKeys.add(argv[++index] ?? "");
    else if (arg === "--help" || arg === "-h") {
      console.log("Usage: npm run ts:unsubscribe -- [--dry-run|--execute] [--yes] [--include-review] [--show-browser] [--candidate-key KEY]");
      process.exit(0);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  if (candidateKeys.size) options.candidateKeys = candidateKeys;
  return options;
}

function printCliResult(result: Record<string, unknown>): void {
  if (result.dry_run) {
    console.log(`Dry run found ${String(result.total_found)} unsubscribe candidates`);
    const sample = Array.isArray(result.sample) ? (result.sample as Candidate[]) : [];
    for (const candidate of sample) {
      console.log(`${candidate.sender}\t${candidate.status}\t${candidate.reason}`);
    }
    return;
  }
  if (result.cancelled) {
    console.log(`Cancelled before attempting ${String(result.total_found)} candidates`);
    return;
  }
  console.log(`Attempted ${String(result.attempted)} unsubscribe candidates`);
  console.log(`Successful: ${Array.isArray(result.successful) ? result.successful.length : 0}`);
  console.log(`Failed: ${Array.isArray(result.failed) ? result.failed.length : 0}`);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  processUnsubscribeList(parseCliArgs(process.argv.slice(2)))
    .then((result) => printCliResult(result as Record<string, unknown>))
    .catch((error: unknown) => {
      console.error(errorMessage(error));
      process.exitCode = 1;
    });
}
