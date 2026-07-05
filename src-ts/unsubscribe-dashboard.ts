import { DatabaseSync } from "node:sqlite";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir, platform } from "node:os";
import { dirname, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { spawnSync } from "node:child_process";
import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { chromium, type Browser } from "playwright";

const EMAIL_TABLE = "emails";
const SCAN_ROW_LIMIT = 2500;
const SCAN_CANDIDATE_LIMIT = 250;
const HOST = process.env.EMAIL_SORT_TS_HOST ?? "127.0.0.1";
const PORT = Number(process.env.EMAIL_SORT_TS_PORT ?? "8766");
const FAVICON_SVG =
  "data:image/svg+xml," +
  "%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E" +
  "%3Crect width='64' height='64' rx='14' fill='%230d1117'/%3E" +
  "%3Cpath d='M12 20h40v24H12z' fill='%23238636'/%3E" +
  "%3Cpath d='M12 20l20 15 20-15' fill='none' stroke='%23e6edf3' stroke-width='5' stroke-linejoin='round'/%3E" +
  "%3Ccircle cx='49' cy='17' r='8' fill='%23ff7b72'/%3E" +
  "%3C/svg%3E";
const LOCAL_MAX_PER_HOUR = 1_000_000;
const LOCAL_MAX_PER_DAY = 1_000_000;
const SCAN_CACHE_VERSION = 2;
const CLICK_TEXT = ["confirm unsubscribe", "confirm & unsubscribe", "unsubscribe", "opt out", "remove"];
const NEGATIVE_CLICK_TEXT = ["undo", "resubscribe", "cancel"];
const SUCCESS_TEXT = [
  "you've unsubscribed",
  "you have unsubscribed",
  "unsubscribed successfully",
  "successfully unsubscribed",
  "you are unsubscribed",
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
const DEFAULT_SAFE_SENDERS = ["bank", "security", "2fa", "password"];

type EmailRow = {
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
  heuristic_category: string | null;
  heuristic_action: string | null;
  is_digest: number | null;
  language: string | null;
  mailbox_ids: string | null;
  keywords: string | null;
};

type RequestRow = {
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

type Candidate = {
  key: string;
  sender: string;
  sender_domain: string;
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

type ExecuteResult = {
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

type ActionResult = {
  method: string;
  url: string;
  status: "success" | "failed";
  message?: string | null;
  screenshot_path?: string | null;
  cached?: boolean;
};

type ScanState = {
  state: "idle" | "scanning" | "complete" | "error";
  phase: string;
  processed: number;
  total: number;
  message: string;
  candidate_count: number;
  selected_count: number;
  error: string | null;
  candidates: Candidate[];
};

type ExecuteState = {
  state: "idle" | "running" | "complete" | "error" | "paused";
  processed: number;
  total: number;
  message: string;
  logs: string[];
  results: ExecuteResult[];
  current_key: string | null;
  error: string | null;
};

let scanState: ScanState = {
  state: "idle",
  phase: "idle",
  processed: 0,
  total: 0,
  message: "Waiting to scan",
  candidate_count: 0,
  selected_count: 0,
  error: null,
  candidates: [],
};
let executeState: ExecuteState = {
  state: "idle",
  processed: 0,
  total: 0,
  message: "No unsubscribe job running",
  logs: [],
  results: [],
  current_key: null,
  error: null,
};
let executeOptions = { browserHeadless: false };
let scanRunning = false;
let executeRunning = false;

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

function readTomlString(path: string, key: string): string | null {
  try {
    const text = readFileSync(path, "utf8");
    const match = text.match(new RegExp(`^\\s*${key}\\s*=\\s*["']([^"']+)["']`, "m"));
    return match?.[1] ?? null;
  } catch {
    return null;
  }
}

function readTomlSectionString(path: string, section: string, key: string): string | null {
  try {
    const text = readFileSync(path, "utf8");
    const sectionMatch = text.match(new RegExp(`\\[${section}\\]([\\s\\S]*?)(?:\\n\\[|$)`));
    const sectionText = sectionMatch?.[1] ?? "";
    const match = sectionText.match(new RegExp(`^\\s*${key}\\s*=\\s*["']([^"']+)["']`, "m"));
    return match?.[1] ?? null;
  } catch {
    return null;
  }
}

function readTomlSectionArray(path: string, section: string, key: string): string[] {
  try {
    const text = readFileSync(path, "utf8");
    const sectionMatch = text.match(new RegExp(`\\[${section}\\]([\\s\\S]*?)(?:\\n\\[|$)`));
    const sectionText = sectionMatch?.[1] ?? "";
    const match = sectionText.match(new RegExp(`^\\s*${key}\\s*=\\s*\\[([^\\]]*)\\]`, "m"));
    if (!match) return [];
    return [...match[1].matchAll(/["']([^"']+)["']/g)].map((item) => item[1]);
  } catch {
    return [];
  }
}

function dbPath(): string {
  if (process.env.EMAIL_SORT_DB) return resolve(process.env.EMAIL_SORT_DB);
  const activeConfigPath = configPath();
  const configuredDataDir = readTomlString(activeConfigPath, "data_dir");
  if (configuredDataDir) return join(resolve(configuredDataDir.replace(/^~/, homedir())), "emails.db");
  return join(dirname(activeConfigPath), "data", "emails.db");
}

function configDir(): string {
  return dirname(configPath());
}

function scanCachePath(): string {
  return join(configDir(), "unsubscribe_dashboard_scan_cache_ts.json");
}

function safeSenderPatterns(): string[] {
  const configured = readTomlSectionArray(configPath(), "unsubscribe", "safe_senders");
  return configured.length ? configured : DEFAULT_SAFE_SENDERS;
}

function safeSender(sender: string): boolean {
  const lower = sender.toLowerCase();
  return safeSenderPatterns().some((pattern) => lower.includes(pattern.toLowerCase()));
}

function openDb(): DatabaseSync {
  const path = dbPath();
  mkdirSync(dirname(path), { recursive: true });
  const db = new DatabaseSync(path);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=30000; PRAGMA foreign_keys=ON;");
  ensureTables(db);
  return db;
}

function scanCacheSignature(): object {
  const db = openDb();
  try {
    const row = db.prepare(`SELECT COUNT(*) AS count, COALESCE(MAX(id), 0) AS max_id FROM ${EMAIL_TABLE}`).get() as {
      count: number;
      max_id: number;
    };
    return {
      version: SCAN_CACHE_VERSION,
      row_limit: SCAN_ROW_LIMIT,
      candidate_limit: SCAN_CANDIDATE_LIMIT,
      db_path: dbPath(),
      email_count: row.count,
      max_email_id: row.max_id,
    };
  } finally {
    db.close();
  }
}

function loadScanCache(signature: object): Candidate[] | null {
  try {
    if (!existsSync(scanCachePath())) return null;
    const payload = JSON.parse(readFileSync(scanCachePath(), "utf8")) as {
      signature?: unknown;
      candidates?: Candidate[];
    };
    if (JSON.stringify(payload.signature) !== JSON.stringify(signature)) return null;
    return Array.isArray(payload.candidates) ? applyRequestHistory(payload.candidates) : null;
  } catch {
    return null;
  }
}

function saveScanCache(signature: object, candidates: Candidate[]): void {
  try {
    mkdirSync(dirname(scanCachePath()), { recursive: true });
    writeFileSync(scanCachePath(), JSON.stringify({ signature, cached_at: Date.now(), candidates }));
  } catch {
    // Cache writes are best-effort; scans still work without disk cache.
  }
}

function ensureTables(db: DatabaseSync): void {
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
    CREATE INDEX IF NOT EXISTS idx_emails_unsubscribe_scan
      ON emails(date DESC, sender, sender_domain)
      WHERE sender IS NOT NULL
        AND sender != ''
        AND (list_unsubscribe IS NOT NULL OR body_unsubscribe_links IS NOT NULL)
        AND (dmarc_fail = 0 OR dmarc_arc_override = 1);
  `);
}

function latestRequests(db: DatabaseSync): Map<string, RequestRow> {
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

function recordRequest(candidate: Candidate, result: ExecuteResult, logs: string[]): void {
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

function keepCandidates(keys: Set<string>): object {
  const map = candidateMap();
  const kept: string[] = [];
  for (const key of keys) {
    const candidate = map.get(key);
    if (!candidate) continue;
    recordRequest(
      candidate,
      {
        sender: candidate.sender,
        status: "kept",
        method: "keep",
      },
      [`Marked ${candidate.sender} as keep; do not unsubscribe.`],
    );
    kept.push(key);
  }
  applyRequestHistory(scanState.candidates);
  scanState = {
    ...scanState,
    selected_count: scanState.candidates.filter((candidate) => candidate.selected).length,
  };
  return { kept: kept.length, keys: kept };
}

function extractUrls(listUnsubscribe: string | null | undefined): { httpUrls: string[]; mailtos: string[] } {
  if (!listUnsubscribe) return { httpUrls: [], mailtos: [] };
  const rawParts = listUnsubscribe.match(/<[^>]+>|[^,\s]+/g) ?? [];
  const httpUrls: string[] = [];
  const mailtos: string[] = [];
  for (const part of rawParts) {
    const value = part.trim().replace(/^</, "").replace(/>$/, "");
    if (value.startsWith("https://")) httpUrls.push(value);
    if (value.startsWith("mailto:")) mailtos.push(value);
  }
  return { httpUrls: unique(httpUrls), mailtos: unique(mailtos) };
}

function unique(values: Iterable<unknown>): string[] {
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

function candidateKey(sender: string, senderDomain: string | null | undefined): string {
  return `${sender.toLowerCase()}|${(senderDomain ?? "").toLowerCase()}`;
}

function effectiveCategory(row: EmailRow): string {
  return row.category ?? row.heuristic_category ?? "";
}

function effectiveAction(row: EmailRow): string {
  return row.action ?? row.heuristic_action ?? "";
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
  return Boolean(row.list_unsubscribe || row.body_unsubscribe_links);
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

function applyRequest(candidate: Candidate, request: RequestRow | undefined): Candidate {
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
  } else {
    candidate.status = "attempted-failed";
    candidate.reason = request.error_message ?? "unsubscribe was already attempted";
  }
  return candidate;
}

function applyRequestHistory(candidates: Candidate[]): Candidate[] {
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
    return Array.isArray(parsed) ? unique(parsed) : [];
  } catch {
    return [];
  }
}

function scanCandidates(): Candidate[] {
  const db = openDb();
  try {
    const history = latestRequests(db);
    const rows = db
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
               rule_source, heuristic_category, heuristic_action, is_digest,
               language, mailbox_ids, keywords
        FROM ${EMAIL_TABLE}
        WHERE sender IS NOT NULL AND sender != ''
          AND (list_unsubscribe IS NOT NULL OR body_unsubscribe_links IS NOT NULL)
          AND (dmarc_fail = 0 OR dmarc_arc_override = 1)
        ORDER BY date DESC, sender
        LIMIT ?
        `,
      )
      .all(SCAN_ROW_LIMIT) as EmailRow[];
    const groups = new Map<string, EmailRow[]>();
    for (const row of rows) {
      if (safeSender(row.sender)) continue;
      const key = candidateKey(row.sender, row.sender_domain);
      const group = groups.get(key) ?? [];
      group.push(row);
      groups.set(key, group);
    }
    const candidates: Candidate[] = [];
    let processed = 0;
    for (const [key, group] of groups.entries()) {
      processed += 1;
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
      candidates.push(candidate);
      scanState = { ...scanState, processed, total: groups.size, phase: "score", message: "Scoring sender candidates" };
    }
    candidates.sort((a, b) => {
      const score = (item: Candidate): number => Number(item.status === "recommended") * 10000 + (item.status === "review" ? 1000 : 0) + item.unwanted_count;
      return score(b) - score(a) || b.latest_date.localeCompare(a.latest_date);
    });
    return candidates.slice(0, SCAN_CANDIDATE_LIMIT);
  } finally {
    db.close();
  }
}

function startScan(force = false): ScanState {
  if (scanRunning) return publicScanState();
  if (scanState.state === "complete" && !force) return publicScanState();
  const signature = scanCacheSignature();
  if (!force) {
    const cached = loadScanCache(signature);
    if (cached) {
      scanState = {
        state: "complete",
        phase: "complete",
        processed: cached.length,
        total: cached.length,
        message: `Loaded ${cached.length} cached candidates`,
        candidate_count: cached.length,
        selected_count: cached.filter((candidate) => candidate.selected).length,
        error: null,
        candidates: cached,
      };
      return publicScanState();
    }
  }
  scanRunning = true;
  scanState = { ...scanState, state: "scanning", phase: "query", processed: 0, total: SCAN_ROW_LIMIT, message: "Starting TypeScript candidate scan", error: null };
  const worker = new Worker(new URL(import.meta.url), { workerData: { task: "scan-candidates" } });
  worker.on("message", (messageData: { candidates?: Candidate[]; error?: string }) => {
    if (messageData.error) {
      scanState = { ...scanState, state: "error", phase: "error", message: "Candidate scan failed", error: messageData.error, candidates: [] };
      return;
    }
    const candidates = messageData.candidates ?? [];
    saveScanCache(signature, candidates);
      const selected = candidates.filter((candidate) => candidate.selected).length;
      scanState = {
        state: "complete",
        phase: "complete",
        processed: candidates.length,
        total: candidates.length,
        message: `Loaded ${candidates.length} candidates`,
        candidate_count: candidates.length,
        selected_count: selected,
        error: null,
        candidates,
      };
  });
  worker.on("error", (error: Error) => {
    scanState = { ...scanState, state: "error", phase: "error", message: "Candidate scan failed", error: error.message, candidates: [] };
  });
  worker.on("exit", () => {
    scanRunning = false;
  });
  return publicScanState();
}

function publicScanState(): ScanState {
  return { ...scanState, candidates: [] };
}

function publicExecuteState(): ExecuteState {
  return { ...executeState };
}

function candidateMap(): Map<string, Candidate> {
  if (!scanState.candidates.length) scanState.candidates = scanCandidates();
  applyRequestHistory(scanState.candidates);
  return new Map(scanState.candidates.map((candidate) => [candidate.key, candidate]));
}

function actionKey(method: string, url: string): string {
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

function privateOrReservedIp(address: string): boolean {
  if (isIP(address) === 4) {
    const parts = address.split(".").map(Number);
    const [a, b] = parts;
    return (
      a === 10 ||
      a === 127 ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 192 && b === 168) ||
      (a === 169 && b === 254) ||
      a === 0 ||
      a >= 224
    );
  }
  if (isIP(address) === 6) {
    const lower = address.toLowerCase();
    return lower === "::1" || lower.startsWith("fc") || lower.startsWith("fd") || lower.startsWith("fe80:");
  }
  return true;
}

async function safeHttpsUrl(url: string): Promise<{ safe: boolean; reason?: string }> {
  try {
    const parsed = new URL(url);
    if (parsed.protocol !== "https:") return { safe: false, reason: "non-HTTPS URL" };
    const addresses = await lookup(parsed.hostname, { all: true });
    for (const address of addresses) {
      if (privateOrReservedIp(address.address)) {
        return { safe: false, reason: `blocked private or reserved address ${address.address}` };
      }
    }
    return { safe: true };
  } catch (error) {
    return { safe: false, reason: errorMessage(error) };
  }
}

async function requestWithBackoff(url: string, init: RequestInit): Promise<Response> {
  let lastError: unknown;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    try {
      const response = await fetch(url, init);
      const safe = await safeHttpsUrl(response.url);
      if (!safe.safe) throw new Error(`unsafe redirect target: ${safe.reason ?? "unknown"}`);
      if (![429, 500, 502, 503, 504].includes(response.status)) return response;
      lastError = new Error(`HTTP ${response.status}`);
    } catch (error) {
      lastError = error;
    }
    await sleep(2 ** attempt * 1000 + Math.random() * 250);
  }
  throw lastError instanceof Error ? lastError : new Error(String(lastError));
}

async function safeFetchOutcome(url: string, init: RequestInit, successStatus: (status: number) => boolean): Promise<{ success: boolean; message: string }> {
  const safe = await safeHttpsUrl(url);
  if (!safe.safe) return { success: false, message: safe.reason ?? "unsafe URL" };
  try {
    const response = await requestWithBackoff(url, init);
    return { success: successStatus(response.status), message: `HTTP ${response.status}` };
  } catch {
    return { success: false, message: "request failed" };
  }
}

async function rfc8058Post(url: string): Promise<{ success: boolean; message: string }> {
  return safeFetchOutcome(url, {
    method: "POST",
    body: "List-Unsubscribe=One-Click",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    redirect: "follow",
  }, (status) => status < 300);
}

async function httpGet(url: string): Promise<{ success: boolean; message: string }> {
  return safeFetchOutcome(url, { method: "GET", redirect: "follow" }, (status) => status < 400);
}

function isUnsubscribeClickText(text: string): boolean {
  const normalized = text.replace(/\s+/g, " ").trim().toLowerCase();
  if (!normalized) return false;
  if (NEGATIVE_CLICK_TEXT.some((term) => normalized.includes(term))) return false;
  return CLICK_TEXT.some((term) => normalized.includes(term));
}

function hasSuccessText(text: string): boolean {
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

async function browserUnsubscribe(
  url: string,
  senderDomain: string,
  headless: boolean,
): Promise<{ success: boolean; message: string; screenshotPath?: string | null }> {
  const safe = await safeHttpsUrl(url);
  if (!safe.safe) return { success: false, message: safe.reason ?? "unsafe URL" };
  const previousApp = headless ? null : frontmostAppName();
  let browser: Browser | null = null;
  let screenshotPath: string | null = null;
  try {
    browser = await chromium.launch({ headless, args: ["--no-first-run", "--no-default-browser-check"] });
    restoreFocus(previousApp);
    const page = await browser.newPage();
    await page.goto(url, { waitUntil: "domcontentloaded", timeout: 20_000 });
    restoreFocus(previousApp);
    await page.waitForLoadState("networkidle", { timeout: 8_000 }).catch(() => undefined);
    let bodyText = await page.locator("body").innerText({ timeout: 5_000 }).catch(() => "");
    if (hasSuccessText(bodyText)) return { success: true, message: "already showed unsubscribe success" };
    for (let i = 0; i < 2; i += 1) {
      const controls = await page.locator("button, input[type=submit], a").all();
      let clicked = false;
      for (const control of controls) {
        const text = (await control.innerText().catch(async () => (await control.getAttribute("value")) ?? "")) || "";
        if (!isUnsubscribeClickText(text)) continue;
        await control.click({ timeout: 10_000 });
        restoreFocus(previousApp);
        clicked = true;
        break;
      }
      if (!clicked) break;
      await page.waitForLoadState("networkidle", { timeout: 8_000 }).catch(() => undefined);
      bodyText = await page.locator("body").innerText({ timeout: 5_000 }).catch(() => "");
      if (hasSuccessText(bodyText)) return { success: true, message: "unsubscribe success text found" };
    }
    const proofDir = join(dirname(dbPath()), "unsubscribe_proofs_ts");
    mkdirSync(proofDir, { recursive: true });
    const safeDomain = senderDomain.replace(/[^A-Za-z0-9_.-]/g, "_") || "unknown";
    screenshotPath = join(proofDir, `${safeDomain}_${Date.now()}.png`);
    await page.screenshot({ path: screenshotPath, fullPage: true }).catch(() => undefined);
    return { success: false, message: "no confirmation element found", screenshotPath };
  } catch (error) {
    return { success: false, message: errorMessage(error), screenshotPath };
  } finally {
    await browser?.close().catch(() => undefined);
    restoreFocus(previousApp);
  }
}

function checkLocalSafetyLimit(db: DatabaseSync): string | null {
  const hourAgo = new Date(Date.now() - 60 * 60 * 1000).toISOString().replace("T", " ").slice(0, 19);
  const dayAgo = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString().replace("T", " ").slice(0, 19);
  const hourCount = (db.prepare("SELECT COUNT(*) AS count FROM unsubscribe_log WHERE attempted_at >= ?").get(hourAgo) as { count: number }).count;
  const dayCount = (db.prepare("SELECT COUNT(*) AS count FROM unsubscribe_log WHERE attempted_at >= ?").get(dayAgo) as { count: number }).count;
  if (hourCount >= LOCAL_MAX_PER_HOUR) return `local hourly safety limit reached (${hourCount}/${LOCAL_MAX_PER_HOUR})`;
  if (dayCount >= LOCAL_MAX_PER_DAY) return `local daily safety limit reached (${dayCount}/${LOCAL_MAX_PER_DAY})`;
  return null;
}

function logAttempt(
  sender: string,
  url: string,
  method: string,
  status: string,
  errorMessage: string | null,
  screenshotPath: string | null = null,
): void {
  const db = openDb();
  try {
    db.exec(`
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
    `);
    db.prepare("INSERT INTO unsubscribe_log (sender, url, method, status, screenshot_path, error_message) VALUES (?, ?, ?, ?, ?, ?)").run(
      sender,
      url,
      method,
      status,
      screenshotPath,
      errorMessage,
    );
  } finally {
    db.close();
  }
}

async function processCandidate(candidate: Candidate, actionCache: Map<string, ActionResult>): Promise<ExecuteResult> {
  const actions: Array<[string, string]> = [];
  actions.push(...candidate.rfc8058_post_urls.map((url): [string, string] => ["rfc8058_post", url]));
  actions.push(...candidate.list_http_urls.map((url): [string, string] => ["http_get", url]));
  const browserUrls = unique([...candidate.list_http_urls, ...candidate.body_unsubscribe_urls.filter((url) => url.startsWith("http"))]);
  actions.push(...browserUrls.map((url): [string, string] => ["browser_agent", url]));
  actions.push(...candidate.list_mailtos.map((url): [string, string] => ["mailto", url]));
  const deduped = dedupeActions(actions);
  const rfcTotal = unique(candidate.rfc8058_post_urls).length;
  const rfcSuccesses: string[] = [];
  const attempts: ActionResult[] = [];
  const errors: string[] = [];
  for (const [method, url] of deduped) {
    const key = actionKey(method, url);
    const cached = actionCache.get(key);
    if (cached) {
      attempts.push({ ...cached, cached: true });
      if (cached.status === "success" && method === "rfc8058_post") rfcSuccesses.push(url);
      if (cached.status === "success" && method !== "rfc8058_post") return { sender: candidate.sender, status: "success", method, url, attempts, cached: true };
      if (method === "rfc8058_post" && rfcSuccesses.length === rfcTotal) return { sender: candidate.sender, status: "success", method, url, urls: rfcSuccesses, attempts, cached: true };
      errors.push(`${method} ${url}: cached ${cached.message ?? ""}`);
      continue;
    }
    const db = openDb();
    try {
      const limited = checkLocalSafetyLimit(db);
      if (limited) return { sender: candidate.sender, status: "rate_limited", error: limited, attempts };
    } finally {
      db.close();
    }
    let outcome: { success: boolean; message: string; screenshotPath?: string | null };
    if (method === "rfc8058_post") outcome = await rfc8058Post(url);
    else if (method === "http_get") outcome = await httpGet(url);
    else if (method === "browser_agent") outcome = await browserUnsubscribe(url, candidate.sender_domain, executeOptions.browserHeadless);
    else outcome = { success: false, message: "mailto fallback is not implemented in the TypeScript dashboard yet" };
    const actionResult: ActionResult = {
      method,
      url,
      status: outcome.success ? "success" : "failed",
      message: outcome.message,
      screenshot_path: outcome.screenshotPath ?? null,
    };
    actionCache.set(key, actionResult);
    attempts.push(actionResult);
    logAttempt(candidate.sender, url, method, actionResult.status, outcome.message, outcome.screenshotPath ?? null);
    if (method === "rfc8058_post") {
      if (outcome.success) rfcSuccesses.push(url);
      if (rfcSuccesses.length === rfcTotal) return { sender: candidate.sender, status: "success", method, url, urls: rfcSuccesses, attempts };
      errors.push(`${method} ${url}: ${outcome.message}`);
      continue;
    }
    if (outcome.success) return { sender: candidate.sender, status: "success", method, url, attempts };
    errors.push(`${method} ${url}: ${outcome.message}`);
  }
  return { sender: candidate.sender, status: "failed", error: errors.join("; ") || "no unsubscribe target found", attempts };
}

function appendExecuteLog(message: string): void {
  console.log(`unsubscribe-ts-dashboard: ${message}`);
  executeState = { ...executeState, logs: [...executeState.logs, `[${new Date().toLocaleTimeString()}] ${message}`].slice(-500) };
}

function startExecute(keys: Set<string>, showBrowser: boolean): ExecuteState {
  if (executeRunning) return publicExecuteState();
  executeRunning = true;
  executeOptions = { browserHeadless: !showBrowser };
  const map = candidateMap();
  const candidates = [...keys].map((key) => map.get(key)).filter((candidate): candidate is Candidate => Boolean(candidate));
  executeState = {
    state: "running",
    processed: 0,
    total: candidates.length,
    message: `Starting unsubscribe job for ${candidates.length} candidate(s)`,
    logs: [],
    results: [],
    current_key: null,
    error: null,
  };
  void Promise.resolve()
    .then(async () => {
      const actionCache = new Map<string, ActionResult>();
      const results: ExecuteResult[] = [];
      for (let index = 0; index < candidates.length; index += 1) {
        const candidate = candidates[index]!;
        const candidateLogs: string[] = [];
        const log = (message: string): void => {
          candidateLogs.push(message);
          appendExecuteLog(message);
        };
        log(`Starting ${candidate.sender}`);
        if (showBrowser) log("Browser fallback will open visible Chromium windows when needed.");
        executeState = { ...executeState, processed: index, current_key: candidate.key, message: `Attempting unsubscribe for ${candidate.sender}` };
        const result = await processCandidate(candidate, actionCache);
        result.key = candidate.key;
        results.push(result);
        if (result.status === "rate_limited") {
          log(`Paused ${candidate.sender}: ${result.error ?? "local safety limit reached"}`);
          executeState = { ...executeState, state: "paused", processed: index, current_key: null, message: `Unsubscribe job paused: ${result.error ?? "local safety limit reached"}`, results };
          return;
        }
        if (result.status === "success") log(`Success ${candidate.sender} via ${result.method ?? "unknown method"}${result.cached ? " (reused cached unsubscribe action)" : ""}`);
        else log(`Failed ${candidate.sender}: ${result.error ?? "unknown error"}`);
        recordRequest(candidate, result, candidateLogs);
        executeState = { ...executeState, processed: index + 1, results };
      }
      const successCount = results.filter((result) => result.status === "success").length;
      executeState = { ...executeState, state: "complete", processed: candidates.length, current_key: null, message: `Unsubscribe job complete: ${successCount}/${candidates.length} succeeded`, results };
      appendExecuteLog(`Complete: ${successCount}/${candidates.length} succeeded.`);
    })
    .catch((error: unknown) => {
      executeState = { ...executeState, state: "error", error: errorMessage(error), message: "Unsubscribe job failed", current_key: null };
      appendExecuteLog(`Error: ${errorMessage(error)}`);
    })
    .finally(() => {
      executeRunning = false;
    });
  return publicExecuteState();
}

function escapeHtml(value: unknown): string {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function normalizeReadableText(text: string): string {
  return text
    .replace(/\r\n?/g, "\n")
    .replace(/[ \t]+/g, " ")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

function htmlToReadableText(rawHtml: string): string {
  let html = rawHtml;
  html = html.replace(/<script[\s\S]*?<\/script>/gi, "");
  html = html.replace(/<style[\s\S]*?<\/style>/gi, "");
  html = html.replace(/<head[\s\S]*?<\/head>/gi, "");
  html = html.replace(/<meta[\s\S]*?>/gi, "");
  html = html.replace(/<link[\s\S]*?>/gi, "");
  html = html.replace(/<img[\s\S]*?>/gi, "");
  html = html.replace(/<svg[\s\S]*?<\/svg>/gi, "");
  html = html.replace(/<(p|div|section|article|header|footer|h[1-6]|li|br|tr)[^>]*>/gi, "\n");
  html = html.replace(/<[^>]+>/g, "");
  html = html
    .replace(/&nbsp;/g, " ")
    .replace(/&amp;/g, "&")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'");
  return normalizeReadableText(
    html
      .split("\n")
      .map((line) => line.replace(/\s+/g, " ").trim())
      .filter((line) => !/[{}]|(?:^|;)\s*[a-z-]+\s*:\s*[^;]+;/i.test(line))
      .join("\n"),
  );
}

function paragraphHtml(text: string): string {
  const normalized = normalizeReadableText(text);
  if (!normalized) return "<p class=\"muted\">No readable body found.</p>";
  return normalized
    .split(/\n{2,}/)
    .map((paragraph) => `<p>${escapeHtml(paragraph).replaceAll("\n", "<br>")}</p>`)
    .join("\n");
}

function emailPayload(emailId: number): object {
  const db = openDb();
  try {
    const row = db
      .prepare(
        `
        SELECT sender, subject, date, snippet, summary, body_text, body_html,
               COALESCE(
                 CASE WHEN rule_source = 'manual-correction' THEN rule_category END,
                 category, rule_category, heuristic_category
               ) AS category,
               COALESCE(
                 CASE WHEN rule_source = 'manual-correction' THEN rule_action END,
                 action, rule_action, heuristic_action
               ) AS action
        FROM ${EMAIL_TABLE}
        WHERE id = ?
        `,
      )
      .get(emailId) as (EmailRow & { body_text: string | null; body_html: string | null }) | undefined;
    if (!row) return { error: `Email id ${emailId} not found` };
    const body = row.body_html
      ? htmlToReadableText(row.body_html)
      : row.body_text
        ? /<[^>]+>/.test(row.body_text)
          ? htmlToReadableText(row.body_text)
          : row.body_text
        : row.snippet ?? "";
    const meta = [
      ["From", row.sender],
      ["Date", row.date],
      ["Classification", `${row.category ?? ""}/${row.action ?? ""}`],
    ]
      .filter(([, value]) => String(value ?? "").replace("/", ""))
      .map(([label, value]) => `<span><strong>${escapeHtml(label)}:</strong> ${escapeHtml(value)}</span>`)
      .join("");
    const summaryHtml = row.summary ? `<aside class="email-summary"><strong>Summary:</strong> ${escapeHtml(row.summary)}</aside>` : "";
    return {
      subject: row.subject ?? "",
      html: `
        <header class="email-full-header">
          <h2>${escapeHtml(row.subject || "(no subject)")}</h2>
          <div class="email-full-meta">${meta}</div>
        </header>
        ${summaryHtml}
        <section class="email-full-body">${paragraphHtml(body)}</section>
      `,
    };
  } finally {
    db.close();
  }
}

function candidateRow(candidate: Candidate): string {
  const checked = candidate.selected ? " checked" : "";
  const disabled = candidate.status === "unsubscribed" ? " disabled" : "";
  const rowId = candidate.key.replace(/[^A-Za-z0-9_-]/g, "_");
  const examples = candidate.examples
    .map(
      (example) => `
        <article class="email-preview">
          <strong>${escapeHtml(example.subject || "(no subject)")}</strong>
          <span class="muted">${escapeHtml(example.date)}</span>
          ${example.summary ? `<aside class="email-summary compact"><strong>Summary:</strong> ${escapeHtml(example.summary)}</aside>` : ""}
          <p>${escapeHtml(example.snippet || "")}</p>
          <button class="secondary small more-toggle" type="button" data-email-id="${example.id}">More</button>
        </article>
      `,
    )
    .join("");
  return `
    <tr class="candidate-row" data-selected-default="${candidate.selected}" data-status="${escapeHtml(candidate.status)}" data-first-email-id="${candidate.examples[0]?.id ?? ""}">
      <td><input type="checkbox" name="candidate" value="${escapeHtml(candidate.key)}"${checked}${disabled}></td>
      <td><span class="badge ${escapeHtml(candidate.status)}">${escapeHtml(candidate.status)}</span></td>
      <td><strong>${sourceMarkerHtml(candidate.sources)}${escapeHtml(candidate.sender)}</strong><div class="muted">${escapeHtml(candidate.sender_domain)}</div></td>
      <td class="num">${candidate.unwanted_count}/${candidate.message_count}</td>
      <td class="num">${candidate.protected_count}</td>
      <td>${escapeHtml(candidate.categories)}</td>
      <td>${escapeHtml(candidate.actions)}</td>
      <td>${escapeHtml(candidate.languages)}</td>
      <td>${escapeHtml(candidate.latest_subject)}</td>
      <td>${escapeHtml(candidate.reason)}</td>
      <td><button class="secondary small preview-toggle" type="button" data-target="${rowId}">Preview</button></td>
    </tr>
    <tr id="${rowId}" class="preview-row" hidden><td colspan="11"><div class="preview-grid">${examples || "<p>No previews.</p>"}</div></td></tr>
  `;
}

function sourceMarkerHtml(source: string): string {
  const normalized = source.toLowerCase();
  if (normalized.includes("gmail")) return '<span class="source-dot gmail" title="Gmail" aria-label="Gmail"></span>';
  if (normalized.includes("fastmail")) return '<span class="source-dot fastmail" title="Fastmail" aria-label="Fastmail"></span>';
  return "";
}

function candidateTable(candidates: Candidate[]): string {
  if (!candidates.length) return "<p>No unsubscribe candidates found.</p>";
  return `
    <table class="candidate-table">
      <thead><tr><th></th><th>Status</th><th>Sender</th><th>Marketing</th><th>Protected</th><th>Categories</th><th>Actions</th><th>Lang</th><th>Latest subject</th><th>Reason</th><th>Preview</th></tr></thead>
      <tbody>${candidates.map(candidateRow).join("")}</tbody>
    </table>
  `;
}

function candidatePayload(): object {
  applyRequestHistory(scanState.candidates);
  const visible = scanState.candidates.filter((candidate) => !["unsubscribed", "kept"].includes(candidate.status));
  return {
    html: candidateTable(visible),
    selected_count: visible.filter((candidate) => candidate.selected).length,
    total_count: visible.length,
    hidden_unsubscribed_count: scanState.candidates.length - visible.length,
  };
}

function page(): string {
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Email Sort TS Unsubscribe Dashboard</title>
  <link rel="icon" type="image/svg+xml" href="${FAVICON_SVG}">
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 2rem; background: #0d1117; color: #e6edf3; }
    button { background: #238636; color: inherit; border: 0; border-radius: 6px; padding: .7rem 1rem; font-weight: 700; cursor: pointer; }
    button.secondary { background: #30363d; }
    button.small { padding: .35rem .55rem; font-size: .8rem; }
    progress { width: min(44rem, 100%); height: 1rem; accent-color: #238636; }
    .server-health { position: fixed; top: .65rem; left: .65rem; z-index: 20; display: flex; align-items: center; gap: .4rem; border: 1px solid #238636; border-radius: 999px; padding: .32rem .55rem; background: #0f2419; color: #aff5b4; box-shadow: 0 8px 24px rgba(0,0,0,.35); font-size: .78rem; line-height: 1; }
    .server-health.offline { border-color: #f85149; background: #2d1117; color: #ffdcd7; }
    .server-dot { width: .5rem; height: .5rem; border-radius: 999px; background: currentColor; }
    .toolbar { position: sticky; top: 0; display: flex; flex-wrap: wrap; align-items: center; gap: .6rem; background: rgba(13,17,23,.96); padding: 1rem 0; z-index: 1; }
    .status, .execute-panel, .table-loading { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 1rem; margin: 1rem 0; }
    .table-loading[hidden], .execute-panel[hidden], .preview-row[hidden] { display: none; }
    .execute-log { max-height: 18rem; overflow: auto; background: #0d1117; border: 1px solid #30363d; border-radius: 8px; padding: .75rem; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: .85rem; white-space: pre-wrap; }
    .candidate-table { width: 100%; border-collapse: collapse; font-size: .88rem; table-layout: fixed; }
    .candidate-table th, .candidate-table td { border-bottom: 1px solid #30363d; padding: .45rem .5rem; vertical-align: top; }
    .candidate-row:hover { background: #161b22; }
    .badge { border-radius: 999px; padding: .2rem .55rem; font-size: .8rem; text-transform: uppercase; background: #6e7681; }
    .recommended, .success, .unsubscribed { background: #1f6f43; }
    .review, .attempted-failed { background: #8a6a16; }
    .failed { background: #da3633; }
    .running { background: #1f6feb; }
    .source-dot { display: inline-block; width: .72rem; height: .72rem; border-radius: 999px; margin-right: .4rem; vertical-align: -.05rem; }
    .source-dot.gmail { background: #ea4335; }
    .source-dot.fastmail { background: #1f6feb; }
    .muted { color: #8b949e; }
    .error { color: #ff7b72; }
    .num { text-align: right; font-variant-numeric: tabular-nums; }
    .preview-row td { background: #161b22; padding: .8rem; }
    .preview-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(24rem, 1fr)); gap: .7rem; }
    .email-preview { border: 1px solid #30363d; border-radius: 8px; padding: .7rem; background: #0d1117; }
    .email-summary { border-left: 4px solid #238636; background: #161b22; padding: .75rem .9rem; margin: 0 0 1rem; color: #e6edf3; line-height: 1.45; }
    .email-summary.compact { border-left-width: 3px; padding: .45rem .6rem; margin: .55rem 0; font-size: .9rem; }
    .modal { position: fixed; inset: 3vh 3vw; z-index: 10; display: grid; grid-template-rows: auto 1fr; background: #0d1117; border: 1px solid #30363d; border-radius: 14px; box-shadow: 0 20px 80px rgba(0,0,0,.65); }
    .modal[hidden], .hover-preview[hidden] { display: none; }
    .modal-bar { display: flex; justify-content: space-between; align-items: center; gap: 1rem; padding: .8rem 1rem; border-bottom: 1px solid #30363d; background: #161b22; border-radius: 14px 14px 0 0; }
    .modal-content { overflow: auto; padding: 1.2rem min(5vw, 4rem); }
    .hover-preview { position: fixed; right: 2vw; top: 10vh; z-index: 9; width: min(46rem, 46vw); max-height: 78vh; overflow: auto; background: #0d1117; border: 1px solid #30363d; border-radius: 12px; box-shadow: 0 18px 60px rgba(0,0,0,.55); padding: 1rem; }
    .email-full-header h2 { margin: 0 0 .6rem; font-size: 1.35rem; }
    .email-full-meta { display: flex; flex-wrap: wrap; gap: .5rem 1rem; color: #8b949e; margin-bottom: 1rem; }
    .email-full-body { max-width: 72rem; font-size: 1rem; line-height: 1.55; }
  </style>
</head>
<body>
  <section id="server-health" class="server-health"><span class="server-dot"></span><span id="server-health-message">Server connected.</span></section>
  <header><h1>TypeScript Unsubscribe Dashboard</h1><button id="refresh" class="secondary" type="button">Refresh scan</button></header>
  <section class="status"><p id="scan-message">Starting candidate scan...</p><progress id="scan-progress"></progress><p id="scan-count" class="muted"></p></section>
  <section id="execute-panel" class="execute-panel" hidden><h2>Unsubscribe execution</h2><p id="execute-message">Waiting to start...</p><progress id="execute-progress"></progress><p id="execute-count" class="muted"></p><button id="copy-logs" class="secondary small" type="button">Copy logs</button><div id="execute-log" class="execute-log"></div></section>
  <form method="post" action="/execute">
    <div class="toolbar">
      <button id="execute-selected" type="submit">Execute checked unsubscribe jobs</button>
      <button id="keep-selected" class="secondary" type="button">Keep checked senders</button>
      <button id="select-recommended" class="secondary" type="button">Select recommended</button>
      <button id="select-all" class="secondary" type="button">Select all visible</button>
      <button id="select-none" class="secondary" type="button">Select none</button>
      <label><input id="show-browser" type="checkbox" checked> Show browser windows</label>
      <span id="candidate-summary">Loading candidates...</span>
    </div>
    <div id="table-loading" class="table-loading" role="status" hidden>Loading candidates...</div>
    <div id="candidate-list"></div>
  </form>
  <div id="email-modal" class="modal" hidden>
    <div class="modal-bar"><strong id="email-modal-title">Email preview</strong><button id="email-modal-close" class="secondary" type="button">Close</button></div>
    <div id="email-modal-content" class="modal-content"></div>
  </div>
  <aside id="hover-preview" class="hover-preview" hidden></aside>
<script>
const message = document.getElementById("scan-message");
const progress = document.getElementById("scan-progress");
const count = document.getElementById("scan-count");
const list = document.getElementById("candidate-list");
const summary = document.getElementById("candidate-summary");
const tableLoading = document.getElementById("table-loading");
const executePanel = document.getElementById("execute-panel");
const executeMessage = document.getElementById("execute-message");
const executeProgress = document.getElementById("execute-progress");
const executeCount = document.getElementById("execute-count");
const executeLog = document.getElementById("execute-log");
const copyLogs = document.getElementById("copy-logs");
const executeSelected = document.getElementById("execute-selected");
const keepSelected = document.getElementById("keep-selected");
const showBrowser = document.getElementById("show-browser");
const serverHealth = document.getElementById("server-health");
const serverHealthMessage = document.getElementById("server-health-message");
const emailModal = document.getElementById("email-modal");
const emailModalTitle = document.getElementById("email-modal-title");
const emailModalContent = document.getElementById("email-modal-content");
const emailModalClose = document.getElementById("email-modal-close");
const hoverPreview = document.getElementById("hover-preview");
const hoverCache = new Map();
let polling = null;
let executePolling = null;
let hoverTimer = null;
let hoveredRow = null;
function setServerHealth(online, text) {
  serverHealth.className = "server-health" + (online ? "" : " offline");
  serverHealthMessage.textContent = text || (online ? "Server connected." : "Server offline or restarting.");
}
async function fetchJson(url, options = {}, label = "request") {
  try {
    const response = await fetch(url, options);
    if (!response.ok) throw new Error("HTTP " + response.status);
    const data = await response.json();
    setServerHealth(true);
    return data;
  } catch (error) {
    setServerHealth(false, label + " failed: " + error.message + ". Server may be stopped or restarting.");
    throw error;
  }
}
async function startScan(force = false) {
  tableLoading.hidden = false;
  tableLoading.textContent = "Loading candidates...";
  await fetchJson("/api/scan" + (force ? "?force=1" : ""), {method: "POST"}, "Start scan").catch(() => null);
  if (polling) clearInterval(polling);
  polling = setInterval(pollStatus, 500);
  await pollStatus();
}
async function pollStatus() {
  const status = await fetchJson("/api/status", {}, "Scan status").catch(() => null);
  if (!status) return;
  message.textContent = status.error ? status.message + ": " + status.error : status.message;
  message.className = status.error ? "error" : "";
  if (status.total > 0) { progress.max = status.total; progress.value = status.processed; count.textContent = status.phase + ": " + status.processed + "/" + status.total; }
  if (status.state === "complete") { clearInterval(polling); polling = null; await loadCandidates(); tableLoading.hidden = true; }
}
async function loadCandidates() {
  const data = await fetchJson("/api/candidates", {}, "Load candidates").catch(() => null);
  if (!data) return;
  list.innerHTML = data.html || "<p>No unsubscribe candidates found.</p>";
  summary.textContent = data.selected_count + " preselected of " + data.total_count + " candidates";
}
function setChecks(mode) {
  for (const row of document.querySelectorAll(".candidate-row")) {
    const checkbox = row.querySelector('input[name="candidate"]');
    if (!checkbox) continue;
    checkbox.checked = mode === "all" || (mode === "recommended" && row.dataset.status === "recommended");
  }
}
async function startExecute(event) {
  event.preventDefault();
  const selected = [...document.querySelectorAll('input[name="candidate"]:checked')].map((item) => item.value);
  executePanel.hidden = false;
  executeLog.textContent = "";
  if (!selected.length) { executeMessage.textContent = "No candidates selected."; return; }
  for (const key of selected) markRowStatus(key, "queued", "queued");
  executeSelected.disabled = true;
  const body = new URLSearchParams();
  for (const key of selected) body.append("candidate", key);
  body.set("show_browser", showBrowser.checked ? "1" : "0");
  await fetchJson("/api/execute", {method: "POST", body}, "Start unsubscribe job").catch(() => null);
  if (executePolling) clearInterval(executePolling);
  executePolling = setInterval(pollExecute, 1000);
  await pollExecute();
}
async function keepChecked() {
  const selected = [...document.querySelectorAll('input[name="candidate"]:checked')].map((item) => item.value);
  if (!selected.length) {
    tableLoading.hidden = false;
    tableLoading.textContent = "No candidates selected to keep.";
    return;
  }
  const body = new URLSearchParams();
  for (const key of selected) body.append("candidate", key);
  keepSelected.disabled = true;
  const result = await fetchJson("/api/keep", {method: "POST", body}, "Keep selected senders").catch(() => null);
  if (result) {
    tableLoading.hidden = false;
    tableLoading.textContent = "Marked " + (result.kept || 0) + " sender(s) as keep; refreshing table.";
    await loadCandidates();
    tableLoading.hidden = true;
  }
  keepSelected.disabled = false;
}
async function pollExecute() {
  const status = await fetchJson("/api/execute/status", {}, "Execution status").catch(() => null);
  if (!status) return;
  executeMessage.textContent = status.error ? status.message + ": " + status.error : status.message;
  executeProgress.max = status.total || 1;
  executeProgress.value = status.processed || 0;
  executeCount.textContent = (status.processed || 0) + "/" + (status.total || 0);
  executeLog.textContent = (status.logs || []).join("\\n");
  executeLog.scrollTop = executeLog.scrollHeight;
  if (status.current_key) markRowStatus(status.current_key, "running", "running");
  for (const result of status.results || []) markRowStatus(result.key, result.status === "success" ? "success" : "failed", result.status, result.status === "success");
  if (["complete", "error", "paused"].includes(status.state)) { clearInterval(executePolling); executePolling = null; executeSelected.disabled = false; await loadCandidates(); }
}
function markRowStatus(key, className, label, disable = false) {
  const checkbox = document.querySelector('input[name="candidate"][value="' + CSS.escape(key) + '"]');
  if (!checkbox) return;
  const badge = checkbox.closest(".candidate-row")?.querySelector(".badge");
  if (!badge) return;
  badge.className = "badge " + className;
  badge.textContent = label || className;
  if (disable) checkbox.disabled = true;
}
async function loadEmailPreview(emailId) {
  if (!hoverCache.has(emailId)) {
    hoverCache.set(emailId, await fetchJson("/api/email?id=" + encodeURIComponent(emailId), {}, "Load email preview"));
  }
  return hoverCache.get(emailId);
}
async function showHoverPreview(emailId) {
  if (!emailId) return;
  hoverPreview.hidden = false;
  hoverPreview.innerHTML = '<p class="muted">Loading preview...</p>';
  const data = await loadEmailPreview(emailId).catch((error) => ({error: error.message}));
  hoverPreview.innerHTML = data.html || '<p class="error">' + (data.error || "Could not load email") + "</p>";
}
document.getElementById("refresh").addEventListener("click", () => startScan(true));
document.getElementById("select-recommended").addEventListener("click", () => setChecks("recommended"));
document.getElementById("select-all").addEventListener("click", () => setChecks("all"));
document.getElementById("select-none").addEventListener("click", () => setChecks("none"));
keepSelected.addEventListener("click", keepChecked);
copyLogs.addEventListener("click", async () => {
  await navigator.clipboard.writeText(executeLog.textContent || "");
  copyLogs.textContent = "Copied";
  window.setTimeout(() => { copyLogs.textContent = "Copy logs"; }, 1200);
});
document.querySelector('form[action="/execute"]').addEventListener("submit", startExecute);
list.addEventListener("mouseover", (event) => {
  const row = event.target.closest(".candidate-row");
  if (!row || row === hoveredRow || !row.dataset.firstEmailId) return;
  hoveredRow = row;
  clearTimeout(hoverTimer);
  hoverTimer = setTimeout(() => showHoverPreview(row.dataset.firstEmailId), 350);
});
list.addEventListener("mouseout", (event) => {
  const row = event.target.closest(".candidate-row");
  if (!row || row.contains(event.relatedTarget)) return;
  hoveredRow = null;
  clearTimeout(hoverTimer);
  hoverPreview.hidden = true;
});
list.addEventListener("click", (event) => {
  const moreButton = event.target.closest(".more-toggle");
  if (moreButton) {
    emailModal.hidden = false;
    emailModalTitle.textContent = "Loading email...";
    emailModalContent.innerHTML = '<p class="muted">Loading full email body...</p>';
    loadEmailPreview(moreButton.dataset.emailId)
      .then((data) => {
        emailModalTitle.textContent = data.subject || "Email preview";
        emailModalContent.innerHTML = data.html || '<p class="error">' + (data.error || "Could not load email") + "</p>";
      })
      .catch((error) => {
        emailModalTitle.textContent = "Email preview";
        emailModalContent.innerHTML = '<p class="error">' + error.message + "</p>";
      });
    return;
  }
  const button = event.target.closest(".preview-toggle");
  if (button) {
    const row = document.getElementById(button.dataset.target);
    if (row) { row.hidden = !row.hidden; button.textContent = row.hidden ? "Preview" : "Hide"; }
    return;
  }
  if (event.target.closest("button, a, input, label, .preview-row")) return;
  const checkbox = event.target.closest(".candidate-row")?.querySelector('input[name="candidate"]');
  if (!checkbox || checkbox.disabled) return;
  checkbox.checked = !checkbox.checked;
});
emailModalClose.addEventListener("click", () => { emailModal.hidden = true; });
document.addEventListener("keydown", (event) => { if (event.key === "Escape") emailModal.hidden = true; });
window.setInterval(() => fetchJson("/api/status", {}, "Server health check").catch(() => null), 5000);
startScan(false);
</script>
</body>
</html>`;
}

function sendJson(response: ServerResponse, value: unknown): void {
  const body = JSON.stringify(value);
  response.writeHead(200, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) });
  response.end(body);
}

function sendHtml(response: ServerResponse, html: string): void {
  response.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Content-Length": Buffer.byteLength(html) });
  response.end(html);
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  return Buffer.concat(chunks).toString("utf8");
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function createDashboardServer() {
  return createServer(async (request, response) => {
  const parsed = new URL(request.url ?? "/", `http://${HOST}:${PORT}`);
  try {
    if (request.method === "GET" && parsed.pathname === "/") return sendHtml(response, page());
    if (request.method === "GET" && parsed.pathname === "/api/status") return sendJson(response, publicScanState());
    if (request.method === "GET" && parsed.pathname === "/api/candidates") return sendJson(response, candidatePayload());
    if (request.method === "GET" && parsed.pathname === "/api/execute/status") return sendJson(response, publicExecuteState());
    if (request.method === "GET" && parsed.pathname === "/api/email") {
      const id = Number(parsed.searchParams.get("id") ?? "");
      if (!Number.isInteger(id)) {
        response.writeHead(400, { "Content-Type": "application/json" });
        return response.end(JSON.stringify({ error: "invalid email id" }));
      }
      return sendJson(response, emailPayload(id));
    }
    if (request.method === "POST" && parsed.pathname === "/api/scan") return sendJson(response, startScan(parsed.searchParams.get("force") === "1"));
    if (request.method === "POST" && parsed.pathname === "/api/execute") {
      const params = new URLSearchParams(await readBody(request));
      const selected = new Set(params.getAll("candidate"));
      return sendJson(response, startExecute(selected, params.get("show_browser") !== "0"));
    }
    if (request.method === "POST" && parsed.pathname === "/api/keep") {
      const params = new URLSearchParams(await readBody(request));
      return sendJson(response, keepCandidates(new Set(params.getAll("candidate"))));
    }
    response.writeHead(404);
    response.end("not found");
  } catch (error) {
    response.writeHead(500, { "Content-Type": "application/json" });
    response.end(JSON.stringify({ error: errorMessage(error) }));
  }
  });
}

if (!isMainThread && workerData?.task === "scan-candidates") {
  try {
    parentPort?.postMessage({ candidates: scanCandidates() });
  } catch (error) {
    parentPort?.postMessage({ error: errorMessage(error) });
  }
} else {
  const server = createDashboardServer();
  server.listen(PORT, HOST, () => {
    console.log(`TypeScript unsubscribe dashboard listening on http://${HOST}:${PORT}/`);
  });
}
