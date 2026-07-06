import { DatabaseSync } from "node:sqlite";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { randomBytes, timingSafeEqual } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import {
  applyRequestHistory,
  processCandidate as processAgentCandidate,
  recordKeep,
  recordRequest,
  unsubscribeCandidates as scanAgentCandidates,
} from "./unsubscribe-agent.js";

const EMAIL_TABLE = "emails";
const SCAN_ROW_LIMIT = null;
const SCAN_CANDIDATE_LIMIT = null;
const HOST = process.env.EMAIL_SORT_TS_HOST ?? "127.0.0.1";
const PORT = Number(process.env.EMAIL_SORT_TS_PORT ?? "8766");
const CSRF_TOKEN = randomBytes(32).toString("base64url");
const FAVICON_SVG =
  "data:image/svg+xml," +
  "%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E" +
  "%3Crect width='64' height='64' rx='14' fill='%230d1117'/%3E" +
  "%3Cpath d='M12 20h40v24H12z' fill='%23238636'/%3E" +
  "%3Cpath d='M12 20l20 15 20-15' fill='none' stroke='%23e6edf3' stroke-width='5' stroke-linejoin='round'/%3E" +
  "%3Ccircle cx='49' cy='17' r='8' fill='%23ff7b72'/%3E" +
  "%3C/svg%3E";
const DASHBOARD_FRONTEND_ITERATION = 3;
const SCAN_CACHE_VERSION = 4;
const REASON_PREVIEW_LENGTH = 180;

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

type PullState = {
  state: "idle" | "running" | "complete" | "error";
  provider: "fastmail" | null;
  message: string;
  logs: string[];
  started_at: string | null;
  finished_at: string | null;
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
let pullState: PullState = {
  state: "idle",
  provider: null,
  message: "No email pull running",
  logs: [],
  started_at: null,
  finished_at: null,
  error: null,
};
let executeOptions = { browserHeadless: false };
let scanRunning = false;
let executeRunning = false;
let pullProcess: ChildProcessWithoutNullStreams | null = null;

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

function keepCandidates(keys: Set<string>): object {
  const map = candidateMap();
  const kept: string[] = [];
  for (const key of keys) {
    const candidate = map.get(key);
    if (!candidate) continue;
    recordKeep(
      candidate,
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

function scanCandidates(): Candidate[] {
  return scanAgentCandidates({
    includeReview: true,
    limit: SCAN_CANDIDATE_LIMIT,
    rowLimit: SCAN_ROW_LIMIT,
    progressCallback: (phase, processed, total, message) => {
      scanState = { ...scanState, phase, processed, total, message };
    },
  }) as Candidate[];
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
  scanState = { ...scanState, state: "scanning", phase: "query", processed: 0, total: SCAN_ROW_LIMIT ?? 0, message: "Starting TypeScript candidate scan", error: null };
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

function invalidateScanCache(): void {
  try {
    if (existsSync(scanCachePath())) unlinkSync(scanCachePath());
  } catch {
    // Cache invalidation is best-effort; a forced rescan still refreshes in-memory state.
  }
  scanState = {
    state: "idle",
    phase: "idle",
    processed: 0,
    total: 0,
    message: "Email pull complete; refresh scan to load updated candidates",
    candidate_count: 0,
    selected_count: 0,
    error: null,
    candidates: [],
  };
}

function publicScanState(): ScanState & { dashboard_frontend_iteration: number } {
  return { ...scanState, candidates: [], dashboard_frontend_iteration: DASHBOARD_FRONTEND_ITERATION };
}

function publicExecuteState(): ExecuteState {
  return { ...executeState };
}

function publicPullState(): PullState {
  return { ...pullState };
}

function redactPullLog(line: string): string {
  return line
    .replace(/fmu1-[A-Za-z0-9-]+/g, "******")
    .replace(/Bearer\s+[A-Za-z0-9._~+/=-]+/gi, "Bearer ******");
}

function appendPullLog(message: string): void {
  const clean = redactPullLog(message.trim());
  if (!clean) return;
  console.log(`email-pull-fastmail: ${clean}`);
  pullState = { ...pullState, logs: [...pullState.logs, `[${new Date().toLocaleTimeString()}] ${clean}`].slice(-500) };
}

function appendPullChunk(chunk: Buffer): void {
  for (const line of chunk.toString("utf8").split(/\r?\n/)) appendPullLog(line);
}

function startFastmailPull(): PullState {
  if (pullProcess) return publicPullState();
  const started = new Date().toISOString();
  pullState = {
    state: "running",
    provider: "fastmail",
    message: "Pulling new Fastmail emails",
    logs: [`[${new Date().toLocaleTimeString()}] Starting Fastmail new-email pull via email-sort ingest fastmail --new-only`],
    started_at: started,
    finished_at: null,
    error: null,
  };
  pullProcess = spawn("uv", ["run", "email-sort", "ingest", "fastmail", "--new-only"], {
    cwd: process.cwd(),
    env: { ...process.env, NO_COLOR: "1", FORCE_COLOR: "0", PYTHONUNBUFFERED: "1" },
  });
  pullProcess.stdout.on("data", appendPullChunk);
  pullProcess.stderr.on("data", appendPullChunk);
  pullProcess.on("error", (error) => {
    appendPullLog(`Fastmail pull failed to start: ${errorMessage(error)}`);
    pullState = { ...pullState, state: "error", message: "Fastmail pull failed to start", error: errorMessage(error), finished_at: new Date().toISOString() };
    pullProcess = null;
  });
  pullProcess.on("close", (code, signal) => {
    const detail = signal ? `signal ${signal}` : `exit code ${code ?? "unknown"}`;
    if (code === 0) {
      appendPullLog(`Fastmail pull complete (${detail}).`);
      invalidateScanCache();
      pullState = { ...pullState, state: "complete", message: "Fastmail pull complete; refreshing candidates", error: null, finished_at: new Date().toISOString() };
    } else {
      appendPullLog(`Fastmail pull failed (${detail}).`);
      pullState = { ...pullState, state: "error", message: "Fastmail pull failed", error: detail, finished_at: new Date().toISOString() };
    }
    pullProcess = null;
  });
  return publicPullState();
}

function candidateMap(): Map<string, Candidate> {
  if (!scanState.candidates.length) scanState.candidates = scanCandidates();
  applyRequestHistory(scanState.candidates);
  return new Map(scanState.candidates.map((candidate) => [candidate.key, candidate]));
}

function appendExecuteLog(message: string): void {
  console.log(`unsubscribe-ts-dashboard: ${message}`);
  executeState = { ...executeState, logs: [...executeState.logs, `[${new Date().toLocaleTimeString()}] ${message}`].slice(-500) };
}

function startExecute(keys: Set<string>, showBrowser: boolean): ExecuteState {
  if (executeRunning) return publicExecuteState();
  executeOptions = { browserHeadless: !showBrowser };
  const requestedKeys = [...keys].filter(Boolean);
  if (!requestedKeys.length) {
    executeState = {
      state: "error",
      processed: 0,
      total: 0,
      message: "No unsubscribe candidates were submitted",
      logs: [`[${new Date().toLocaleTimeString()}] No candidate keys received by server.`],
      results: [],
      current_key: null,
      error: "No candidate keys received by server",
    };
    return publicExecuteState();
  }
  const map = candidateMap();
  let unknownKeys = requestedKeys.filter((key) => !map.has(key));
  if (unknownKeys.length) {
    const needed = new Set(unknownKeys);
    const fullScan = scanAgentCandidates({ includeReview: true, limit: null, rowLimit: null }) as Candidate[];
    applyRequestHistory(fullScan);
    const existing = new Set(scanState.candidates.map((candidate) => candidate.key));
    for (const candidate of fullScan) {
      if (!needed.has(candidate.key)) continue;
      map.set(candidate.key, candidate);
      if (!existing.has(candidate.key)) scanState.candidates.push(candidate);
    }
    unknownKeys = requestedKeys.filter((key) => !map.has(key));
  }
  const candidates = requestedKeys.map((key) => map.get(key)).filter((candidate): candidate is Candidate => Boolean(candidate));
  if (!candidates.length) {
    executeState = {
      state: "error",
      processed: 0,
      total: 0,
      message: "No submitted candidates matched the current scan",
      logs: [
        `[${new Date().toLocaleTimeString()}] Received ${requestedKeys.length} candidate key(s), but none matched the current scan.`,
        `[${new Date().toLocaleTimeString()}] First unknown key: ${unknownKeys[0] ?? "(none)"}`,
      ],
      results: [],
      current_key: null,
      error: "Refresh the scan and try again; selected rows came from stale or mismatched candidate data.",
    };
    return publicExecuteState();
  }
  executeRunning = true;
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
  if (unknownKeys.length) appendExecuteLog(`Skipped ${unknownKeys.length} submitted candidate key(s) that were not in the current scan.`);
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
        executeState = { ...executeState, processed: index, current_key: candidate.key, message: `Attempting unsubscribe for ${candidate.sender}` };
        const result = await processAgentCandidate(candidate, {
          actionCache,
          browserHeadless: executeOptions.browserHeadless,
          progressCallback: log,
        });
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

function previewText(value: string, maxLength = REASON_PREVIEW_LENGTH): string {
  const compact = value.replace(/\s+/g, " ").trim();
  if (compact.length <= maxLength) return compact;
  return `${compact.slice(0, maxLength).trimEnd()}...`;
}

function reasonHtml(candidate: Candidate): string {
  const reason = candidate.reason.trim();
  const shouldTruncate = reason.length > REASON_PREVIEW_LENGTH;
  if (!shouldTruncate) return escapeHtml(reason);
  const detailTitle = candidate.status.includes("failed") ? "Failed attempt detail" : "Reason detail";
  return `
    <span class="reason-summary">${escapeHtml(previewText(reason))}</span>
    <button class="secondary small reason-detail-toggle" type="button" data-title="${escapeHtml(detailTitle)}" data-detail="${escapeHtml(reason)}">More</button>
  `;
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
  const senderText = `${candidate.sender} ${candidate.sender_domain}`;
  const marketingRatio = candidate.message_count ? candidate.unwanted_count / candidate.message_count : 0;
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
    <tr class="candidate-row" data-selected-default="${candidate.selected}" data-status="${escapeHtml(candidate.status)}">
      <td><input type="checkbox" name="candidate" value="${escapeHtml(candidate.key)}"${checked}${disabled}></td>
      <td data-sort-value="${escapeHtml(candidate.status)}"><span class="badge ${escapeHtml(candidate.status)}">${escapeHtml(candidate.status)}</span></td>
      <td data-sort-value="${escapeHtml(senderText)}"><strong>${sourceMarkerHtml(candidate.sources)}${escapeHtml(candidate.sender)}</strong><div class="muted">${escapeHtml(candidate.sender_domain)}</div></td>
      <td class="num" data-sort-value="${marketingRatio}">${candidate.unwanted_count}/${candidate.message_count}</td>
      <td class="num" data-sort-value="${candidate.protected_count}">${candidate.protected_count}</td>
      <td data-sort-value="${escapeHtml(candidate.categories)}">${escapeHtml(candidate.categories)}</td>
      <td data-sort-value="${escapeHtml(candidate.actions)}">${escapeHtml(candidate.actions)}</td>
      <td data-sort-value="${escapeHtml(candidate.languages)}">${escapeHtml(candidate.languages)}</td>
      <td data-sort-value="${escapeHtml(candidate.latest_date)}">${escapeHtml(candidate.latest_date)}</td>
      <td data-sort-value="${escapeHtml(candidate.latest_subject)}">${escapeHtml(candidate.latest_subject)}</td>
      <td class="reason-cell" data-sort-value="${escapeHtml(candidate.reason)}">${reasonHtml(candidate)}</td>
      <td><button class="secondary small preview-toggle" type="button" data-target="${rowId}">Preview</button></td>
    </tr>
    <tr id="${rowId}" class="preview-row" hidden><td colspan="12"><div class="preview-grid">${examples || "<p>No previews.</p>"}</div></td></tr>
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
  const sorted = [...candidates].sort((a, b) => b.latest_date.localeCompare(a.latest_date));
  return `
    <table class="candidate-table">
      <thead><tr><th></th><th><button class="sort-header" type="button" data-sort-column="1" data-sort-type="text">Status</button></th><th><button class="sort-header" type="button" data-sort-column="2" data-sort-type="text">Sender</button></th><th><button class="sort-header" type="button" data-sort-column="3" data-sort-type="number">Marketing</button></th><th><button class="sort-header" type="button" data-sort-column="4" data-sort-type="number">Protected</button></th><th><button class="sort-header" type="button" data-sort-column="5" data-sort-type="text">Categories</button></th><th><button class="sort-header" type="button" data-sort-column="6" data-sort-type="text">Actions</button></th><th><button class="sort-header" type="button" data-sort-column="7" data-sort-type="text">Lang</button></th><th><button class="sort-header sorted desc" type="button" data-sort-column="8" data-sort-type="date" data-sort-direction="desc">Latest date</button></th><th><button class="sort-header" type="button" data-sort-column="9" data-sort-type="text">Latest subject</button></th><th><button class="sort-header" type="button" data-sort-column="10" data-sort-type="text">Reason</button></th><th>Preview</th></tr></thead>
      <tbody>${sorted.map(candidateRow).join("")}</tbody>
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
  <title>Email Unsubscribe Dashboard</title>
  <link rel="icon" type="image/svg+xml" href="${FAVICON_SVG}">
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 2rem; background: #0d1117; color: #e6edf3; }
    button { background: #238636; color: inherit; border: 0; border-radius: 6px; padding: .7rem 1rem; font-weight: 700; cursor: pointer; }
    button.secondary { background: #30363d; }
    button.small { padding: .35rem .55rem; font-size: .8rem; }
    button.icon-button { display: inline-grid; place-items: center; width: 1.75rem; height: 1.75rem; padding: 0; line-height: 1; }
    progress { width: min(18rem, 100%); height: .55rem; accent-color: #238636; }
    .status-tags { position: fixed; top: .65rem; right: .65rem; z-index: 20; display: flex; flex-direction: column; align-items: flex-end; gap: .4rem; }
    .status-tag { display: flex; align-items: center; gap: .4rem; border: 1px solid #238636; border-radius: 999px; padding: .32rem .55rem; background: #0f2419; color: #aff5b4; box-shadow: 0 8px 24px rgba(0,0,0,.35); font-size: .78rem; line-height: 1; }
    .status-tag.offline { border-color: #f85149; background: #2d1117; color: #ffdcd7; }
    .status-tag.stale { border-color: #d29922; background: #2b2105; color: #f2cc60; }
    .status-tag[hidden] { display: none; }
    .server-dot { width: .5rem; height: .5rem; border-radius: 999px; background: currentColor; }
    .toolbar { position: sticky; top: 0; display: flex; flex-wrap: wrap; align-items: center; gap: .6rem; background: rgba(13,17,23,.96); padding: .75rem 0; z-index: 1; }
    .filters { display: flex; flex-wrap: wrap; align-items: center; gap: .45rem; flex-basis: 100%; }
    .filters label { display: inline-flex; align-items: center; gap: .25rem; color: #8b949e; font-size: .85rem; }
    .filters select { max-width: 11rem; background: #0d1117; color: inherit; border: 1px solid #30363d; border-radius: 6px; padding: .28rem .45rem; }
    .status, .execute-panel, .pull-panel, .table-loading { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: .55rem .7rem; margin: .6rem 0; }
    .table-loading[hidden], .execute-panel[hidden], .pull-panel[hidden], .preview-row[hidden] { display: none; }
    .panel-header { display: flex; align-items: center; justify-content: space-between; gap: .75rem; margin-bottom: .45rem; }
    .panel-header.compact { margin-bottom: 0; }
    .panel-title { margin: 0; font-size: .9rem; line-height: 1.2; }
    .panel-actions { display: flex; align-items: center; gap: .35rem; }
    .panel-message { margin: 0; }
    .progress-line { display: grid; grid-template-columns: minmax(12rem, 1fr) minmax(8rem, 18rem) auto; align-items: center; gap: .7rem; }
    .copy-feedback { margin-left: .35rem; color: #aff5b4; font-weight: 700; }
    .copy-feedback[hidden] { display: none; }
    .copy-icon { position: relative; display: inline-block; width: .82rem; height: .92rem; border: 1.5px solid currentColor; border-radius: 2px; }
    .copy-icon::before { content: ""; position: absolute; left: -.32rem; top: -.26rem; width: .82rem; height: .92rem; border: 1.5px solid currentColor; border-radius: 2px; opacity: .7; }
    .execute-log { max-height: 18rem; overflow: auto; background: #0d1117; border: 1px solid #30363d; border-radius: 8px; padding: .75rem; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: .85rem; white-space: pre-wrap; }
    .candidate-table { width: 100%; border-collapse: collapse; font-size: .88rem; table-layout: fixed; }
    .candidate-table th, .candidate-table td { border-bottom: 1px solid #30363d; padding: .45rem .5rem; vertical-align: top; }
    .sort-header { display: inline-flex; align-items: center; gap: .25rem; padding: 0; border: 0; background: transparent; color: inherit; font: inherit; font-weight: 700; cursor: pointer; text-align: left; }
    .sort-header::after { content: "-"; color: #8b949e; font-size: .72rem; }
    .sort-header.sorted.asc::after { content: "^"; color: #aff5b4; }
    .sort-header.sorted.desc::after { content: "v"; color: #aff5b4; }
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
    .reason-cell { overflow-wrap: anywhere; }
    .reason-summary { display: block; max-height: 2.8em; overflow: hidden; line-height: 1.4; }
    .reason-detail-toggle { margin-top: .35rem; }
    .preview-row td { background: #161b22; padding: .8rem; }
    .preview-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(24rem, 1fr)); gap: .7rem; }
    .email-preview { border: 1px solid #30363d; border-radius: 8px; padding: .7rem; background: #0d1117; }
    .email-summary { border-left: 4px solid #238636; background: #161b22; padding: .75rem .9rem; margin: 0 0 1rem; color: #e6edf3; line-height: 1.45; }
    .email-summary.compact { border-left-width: 3px; padding: .45rem .6rem; margin: .55rem 0; font-size: .9rem; }
    .modal { position: fixed; inset: 3vh 3vw; z-index: 10; display: grid; grid-template-rows: auto 1fr; background: #0d1117; border: 1px solid #30363d; border-radius: 14px; box-shadow: 0 20px 80px rgba(0,0,0,.65); }
    .modal[hidden] { display: none; }
    .modal-bar { display: flex; justify-content: space-between; align-items: center; gap: 1rem; padding: .8rem 1rem; border-bottom: 1px solid #30363d; background: #161b22; border-radius: 14px 14px 0 0; }
    .modal-content { overflow: auto; padding: 1.2rem min(5vw, 4rem); }
    .email-full-header h2 { margin: 0 0 .6rem; font-size: 1.35rem; }
    .email-full-meta { display: flex; flex-wrap: wrap; gap: .5rem 1rem; color: #8b949e; margin-bottom: 1rem; }
    .email-full-body { max-width: 72rem; font-size: 1rem; line-height: 1.55; }
    .detail-text { white-space: pre-wrap; overflow-wrap: anywhere; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: .9rem; line-height: 1.45; }
  </style>
</head>
<body>
  <div class="status-tags">
    <section id="server-health" class="status-tag"><span class="server-dot"></span><span id="server-health-message">Server connected.</span></section>
    <section id="frontend-version" class="status-tag stale" hidden><span class="server-dot"></span><span id="frontend-version-message">Frontend stale.</span></section>
  </div>
  <header><h1>Email Unsubscribe Dashboard</h1><div><button id="pull-fastmail" class="secondary" type="button">Pull new Fastmail emails</button> <button id="refresh" class="secondary" type="button">Refresh scan</button></div></header>
  <section id="scan-panel" class="status">
    <div class="panel-header">
      <strong class="panel-title">Scan</strong>
      <button class="secondary small icon-button panel-dismiss" type="button" data-dismiss="scan-panel" aria-label="Dismiss scan status" title="Dismiss">x</button>
    </div>
    <div class="progress-line"><span id="scan-message">Starting candidate scan...</span><progress id="scan-progress"></progress><span id="scan-count" class="muted"></span></div>
  </section>
  <section id="pull-panel" class="pull-panel" hidden>
    <div class="panel-header">
      <h2 class="panel-title">Email pull</h2>
      <div class="panel-actions">
        <button id="copy-pull-logs" class="secondary small icon-button copy-log" type="button" aria-label="Copy email pull logs" title="Copy logs"><span class="copy-icon" aria-hidden="true"></span></button><span id="copy-pull-feedback" class="copy-feedback" hidden>Copied</span>
        <button class="secondary small icon-button panel-dismiss" type="button" data-dismiss="pull-panel" aria-label="Dismiss email pull panel" title="Dismiss">x</button>
      </div>
    </div>
    <p id="pull-message" class="panel-message">No email pull running</p>
    <div id="pull-log" class="execute-log"></div>
  </section>
  <section id="execute-panel" class="execute-panel" hidden>
    <div class="panel-header">
      <h2 class="panel-title">Unsubscribe execution</h2>
      <div class="panel-actions">
        <button id="copy-logs" class="secondary small icon-button copy-log" type="button" aria-label="Copy unsubscribe execution logs" title="Copy logs"><span class="copy-icon" aria-hidden="true"></span></button><span id="copy-logs-feedback" class="copy-feedback" hidden>Copied</span>
        <button class="secondary small icon-button panel-dismiss" type="button" data-dismiss="execute-panel" aria-label="Dismiss unsubscribe execution panel" title="Dismiss">x</button>
      </div>
    </div>
    <div class="progress-line"><span id="execute-message">Waiting to start...</span><progress id="execute-progress"></progress><span id="execute-count" class="muted"></span></div>
    <div id="execute-log" class="execute-log"></div>
  </section>
  <form method="post" action="/execute">
    <input type="hidden" name="csrf_token" value="${CSRF_TOKEN}">
    <div class="toolbar">
      <button id="execute-selected" type="submit">Execute checked unsubscribe jobs</button>
      <button id="keep-selected" class="secondary" type="button">Keep checked senders</button>
      <button id="select-recommended" class="secondary" type="button">Select recommended</button>
      <button id="select-all" class="secondary" type="button">Select all visible</button>
      <button id="select-none" class="secondary" type="button">Select none</button>
      <label><input id="show-browser" type="checkbox" checked> Show browser windows</label>
      <span id="candidate-summary">Loading candidates...</span>
      <div class="filters" aria-label="Candidate filters">
        <label>Status <select id="filter-status"><option value="">All</option></select></label>
        <label>Lang <select id="filter-lang"><option value="">All</option></select></label>
        <label>Categories <select id="filter-categories"><option value="">All</option></select></label>
        <label>Actions <select id="filter-actions"><option value="">All</option></select></label>
        <button id="clear-filters" class="secondary small" type="button">Clear filters</button>
      </div>
    </div>
    <section id="table-loading" class="table-loading" role="status" hidden>
      <div class="panel-header compact"><span id="table-loading-message">Loading candidates...</span><button class="secondary small icon-button panel-dismiss" type="button" data-dismiss="table-loading" aria-label="Dismiss table status" title="Dismiss">x</button></div>
    </section>
    <div id="candidate-list"></div>
  </form>
  <div id="email-modal" class="modal" hidden>
    <div class="modal-bar"><strong id="email-modal-title">Email preview</strong><button id="email-modal-close" class="secondary" type="button">Close</button></div>
    <div id="email-modal-content" class="modal-content"></div>
  </div>
<script>
const message = document.getElementById("scan-message");
const progress = document.getElementById("scan-progress");
const count = document.getElementById("scan-count");
const scanPanel = document.getElementById("scan-panel");
const list = document.getElementById("candidate-list");
const summary = document.getElementById("candidate-summary");
const filterStatus = document.getElementById("filter-status");
const filterLang = document.getElementById("filter-lang");
const filterCategories = document.getElementById("filter-categories");
const filterActions = document.getElementById("filter-actions");
const clearFilters = document.getElementById("clear-filters");
const tableLoading = document.getElementById("table-loading");
const tableLoadingMessage = document.getElementById("table-loading-message");
const executePanel = document.getElementById("execute-panel");
const executeMessage = document.getElementById("execute-message");
const executeProgress = document.getElementById("execute-progress");
const executeCount = document.getElementById("execute-count");
const executeLog = document.getElementById("execute-log");
const copyLogs = document.getElementById("copy-logs");
const copyLogsFeedback = document.getElementById("copy-logs-feedback");
const pullPanel = document.getElementById("pull-panel");
const pullMessage = document.getElementById("pull-message");
const pullLog = document.getElementById("pull-log");
const pullFastmail = document.getElementById("pull-fastmail");
const copyPullLogs = document.getElementById("copy-pull-logs");
const copyPullFeedback = document.getElementById("copy-pull-feedback");
const executeSelected = document.getElementById("execute-selected");
const keepSelected = document.getElementById("keep-selected");
const showBrowser = document.getElementById("show-browser");
const serverHealth = document.getElementById("server-health");
const serverHealthMessage = document.getElementById("server-health-message");
const frontendVersion = document.getElementById("frontend-version");
const frontendVersionMessage = document.getElementById("frontend-version-message");
const emailModal = document.getElementById("email-modal");
const emailModalTitle = document.getElementById("email-modal-title");
const emailModalContent = document.getElementById("email-modal-content");
const emailModalClose = document.getElementById("email-modal-close");
const emailCache = new Map();
const csrfToken = ${JSON.stringify(CSRF_TOKEN)};
const dashboardFrontendIteration = ${JSON.stringify(DASHBOARD_FRONTEND_ITERATION)};
let polling = null;
let executePolling = null;
let pullPolling = null;
let candidateCounts = { selected: 0, total: 0 };
function setServerHealth(online, text) {
  serverHealth.className = "status-tag" + (online ? "" : " offline");
  serverHealthMessage.textContent = text || (online ? "Server connected." : "Server offline or restarting.");
}
function setFrontendIteration(currentIteration) {
  if (typeof currentIteration !== "number") return;
  const stale = currentIteration !== dashboardFrontendIteration;
  frontendVersion.hidden = !stale;
  if (stale) frontendVersionMessage.textContent = "Frontend stale: page " + dashboardFrontendIteration + ", server " + currentIteration + ". Refresh.";
}
function setTableLoading(text) {
  tableLoading.hidden = false;
  tableLoadingMessage.textContent = text;
}
function dismissPanel(panelId) {
  const panel = document.getElementById(panelId);
  if (panel) panel.hidden = true;
}
async function copyLogText(feedback, source) {
  await navigator.clipboard.writeText(source.textContent || "");
  feedback.hidden = false;
  window.setTimeout(() => { feedback.hidden = true; }, 1200);
}
async function fetchJson(url, options = {}, label = "request") {
  let response = null;
  try {
    const headers = new Headers(options.headers || {});
    headers.set("X-CSRF-Token", csrfToken);
    response = await fetch(url, {...options, headers});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || data.message || ("HTTP " + response.status));
    setServerHealth(true);
    setFrontendIteration(data.dashboard_frontend_iteration);
    return data;
  } catch (error) {
    setServerHealth(Boolean(response), label + " failed: " + error.message + (response ? "" : ". Server may be stopped or restarting."));
    throw error;
  }
}
async function startScan(force = false) {
  scanPanel.hidden = false;
  setTableLoading("Loading candidates...");
  const body = new URLSearchParams();
  body.set("csrf_token", csrfToken);
  await fetchJson("/api/scan" + (force ? "?force=1" : ""), {method: "POST", body}, "Start scan").catch(() => null);
  if (polling) clearInterval(polling);
  polling = setInterval(pollStatus, 500);
  await pollStatus();
}
async function startFastmailPull() {
  pullPanel.hidden = false;
  pullLog.textContent = "";
  pullMessage.textContent = "Starting Fastmail pull...";
  pullFastmail.disabled = true;
  const body = new URLSearchParams();
  body.set("csrf_token", csrfToken);
  const started = await fetchJson("/api/pull/fastmail", {method: "POST", body}, "Start Fastmail pull").catch((error) => {
    pullMessage.textContent = "Could not start Fastmail pull: " + error.message;
    pullLog.textContent = error.message;
    pullFastmail.disabled = false;
    return null;
  });
  if (!started) return;
  if (pullPolling) clearInterval(pullPolling);
  pullPolling = setInterval(pollPull, 1000);
  await pollPull();
}
async function pollPull() {
  const status = await fetchJson("/api/pull/status", {}, "Fastmail pull status").catch(() => null);
  if (!status) return;
  pullMessage.textContent = status.error ? status.message + ": " + status.error : status.message;
  pullMessage.className = status.state === "error" ? "error" : "";
  pullLog.textContent = (status.logs || []).join("\\n");
  pullLog.scrollTop = pullLog.scrollHeight;
  pullFastmail.disabled = status.state === "running";
  if (["complete", "error"].includes(status.state) && pullPolling) {
    clearInterval(pullPolling);
    pullPolling = null;
    if (status.state === "complete") await startScan(true);
  }
}
async function pollStatus() {
  const status = await fetchJson("/api/status", {}, "Scan status").catch(() => null);
  if (!status) return;
  message.textContent = status.error ? status.message + ": " + status.error : status.message;
  message.className = status.error ? "error" : "";
  if (status.total > 0) { progress.max = status.total; progress.value = status.processed; count.textContent = status.phase + ": " + status.processed + "/" + status.total; }
  else { progress.removeAttribute("max"); count.textContent = status.phase; }
  if (status.state === "complete") { clearInterval(polling); polling = null; await loadCandidates(); tableLoading.hidden = true; }
}
async function loadCandidates() {
  const data = await fetchJson("/api/candidates", {}, "Load candidates").catch(() => null);
  if (!data) return;
  list.innerHTML = data.html || "<p>No unsubscribe candidates found.</p>";
  candidateCounts = { selected: data.selected_count || 0, total: data.total_count || 0 };
  initializeSortableTables();
  populateFilters();
  applyFilters();
}
function splitFilterValues(value) {
  return String(value || "").split(",").map((item) => item.trim()).filter(Boolean);
}
function rowValues(row, column) {
  return splitFilterValues(row.children[column]?.dataset.sortValue ?? row.children[column]?.textContent ?? "");
}
function collectFilterOptions(column) {
  const values = new Set();
  for (const row of list.querySelectorAll(".candidate-row")) {
    const rowValuesForColumn = column === "status" ? [row.dataset.status || ""] : rowValues(row, column);
    for (const value of rowValuesForColumn) if (value) values.add(value);
  }
  return [...values].sort((a, b) => a.localeCompare(b, undefined, {numeric: true, sensitivity: "base"}));
}
function fillFilterOptions(select, values) {
  const selected = select.value;
  select.textContent = "";
  const all = document.createElement("option");
  all.value = "";
  all.textContent = "All";
  select.append(all);
  for (const value of values) {
    const option = document.createElement("option");
    option.value = value;
    option.textContent = value;
    select.append(option);
  }
  select.value = values.includes(selected) ? selected : "";
}
function populateFilters() {
  fillFilterOptions(filterStatus, collectFilterOptions("status"));
  fillFilterOptions(filterLang, collectFilterOptions(7));
  fillFilterOptions(filterCategories, collectFilterOptions(5));
  fillFilterOptions(filterActions, collectFilterOptions(6));
}
function rowMatchesFilters(row) {
  if (filterStatus.value && row.dataset.status !== filterStatus.value) return false;
  if (filterLang.value && !rowValues(row, 7).includes(filterLang.value)) return false;
  if (filterCategories.value && !rowValues(row, 5).includes(filterCategories.value)) return false;
  if (filterActions.value && !rowValues(row, 6).includes(filterActions.value)) return false;
  return true;
}
function updateCandidateSummary(filteredCount) {
  const selectedVisible = [...list.querySelectorAll(".candidate-row")]
    .filter((row) => !row.hidden)
    .filter((row) => row.querySelector('input[name="candidate"]')?.checked).length;
  const filterText = filteredCount === candidateCounts.total ? "" : " (" + filteredCount + " shown)";
  summary.textContent = selectedVisible + " selected of " + candidateCounts.total + " candidates" + filterText;
}
function applyFilters() {
  let shown = 0;
  for (const row of list.querySelectorAll(".candidate-row")) {
    const matches = rowMatchesFilters(row);
    row.hidden = !matches;
    if (matches) shown += 1;
    const preview = row.nextElementSibling?.classList.contains("preview-row") ? row.nextElementSibling : null;
    if (preview && !matches) preview.hidden = true;
  }
  updateCandidateSummary(shown);
}
function sortValue(row, column, type) {
  const value = row.children[column]?.dataset.sortValue ?? row.children[column]?.textContent ?? "";
  if (type === "number") return Number(value) || 0;
  if (type === "date") return Date.parse(value) || 0;
  return value.trim().toLowerCase();
}
function compareSortValues(left, right, type) {
  if (type === "number" || type === "date") return left - right;
  return String(left).localeCompare(String(right), undefined, {numeric: true, sensitivity: "base"});
}
function sortCandidateTable(button) {
  const table = button.closest(".candidate-table");
  const tbody = table?.querySelector("tbody");
  if (!table || !tbody) return;
  const column = Number(button.dataset.sortColumn);
  const type = button.dataset.sortType || "text";
  const currentDirection = button.dataset.sortDirection;
  const direction = currentDirection === "asc" ? "desc" : "asc";
  for (const header of table.querySelectorAll(".sort-header")) {
    header.classList.remove("sorted", "asc", "desc");
    delete header.dataset.sortDirection;
  }
  button.dataset.sortDirection = direction;
  button.classList.add("sorted", direction);
  const pairs = [...tbody.querySelectorAll(".candidate-row")].map((row) => ({
    row,
    preview: row.nextElementSibling?.classList.contains("preview-row") ? row.nextElementSibling : null,
  }));
  pairs.sort((a, b) => {
    const compared = compareSortValues(sortValue(a.row, column, type), sortValue(b.row, column, type), type);
    return direction === "asc" ? compared : -compared;
  });
  for (const pair of pairs) {
    tbody.append(pair.row);
    if (pair.preview) tbody.append(pair.preview);
  }
}
function initializeSortableTables() {
  for (const button of list.querySelectorAll(".sort-header")) {
    button.addEventListener("click", () => sortCandidateTable(button));
  }
}
function setChecks(mode) {
  for (const row of document.querySelectorAll(".candidate-row")) {
    if (row.hidden && mode !== "none") continue;
    const checkbox = row.querySelector('input[name="candidate"]');
    if (!checkbox) continue;
    checkbox.checked = mode === "all" || (mode === "recommended" && row.dataset.status === "recommended");
  }
  applyFilters();
}
function selectedVisibleCandidateKeys() {
  return [...document.querySelectorAll(".candidate-row")]
    .filter((row) => !row.hidden)
    .map((row) => row.querySelector('input[name="candidate"]:checked')?.value)
    .filter(Boolean);
}
async function startExecute(event) {
  event.preventDefault();
  const selected = selectedVisibleCandidateKeys();
  executePanel.hidden = false;
  executeLog.textContent = "";
  if (!selected.length) { executeMessage.textContent = "No candidates selected."; return; }
  executeSelected.disabled = true;
  executeMessage.textContent = "Submitting " + selected.length + " selected candidate(s)...";
  executeCount.textContent = "0/" + selected.length;
  const body = new URLSearchParams();
  body.set("csrf_token", csrfToken);
  for (const key of selected) body.append("candidate", key);
  body.set("show_browser", showBrowser.checked ? "1" : "0");
  const started = await fetchJson("/api/execute", {method: "POST", body}, "Start unsubscribe job").catch((error) => {
    executeMessage.textContent = "Could not start unsubscribe job: " + error.message;
    executeLog.textContent = error.message;
    executeSelected.disabled = false;
    return null;
  });
  if (!started || started.state === "error") {
    if (started) {
      executeMessage.textContent = started.error ? started.message + ": " + started.error : started.message;
      executeLog.textContent = (started.logs || []).join("\\n");
    }
    executeSelected.disabled = false;
    return;
  }
  for (const key of selected) markRowStatus(key, "queued", "queued");
  if (executePolling) clearInterval(executePolling);
  executePolling = setInterval(pollExecute, 1000);
  await pollExecute();
}
async function keepChecked() {
  const selected = selectedVisibleCandidateKeys();
  if (!selected.length) {
    setTableLoading("No candidates selected to keep.");
    return;
  }
  const body = new URLSearchParams();
  body.set("csrf_token", csrfToken);
  for (const key of selected) body.append("candidate", key);
  keepSelected.disabled = true;
  const result = await fetchJson("/api/keep", {method: "POST", body}, "Keep selected senders").catch(() => null);
  if (result) {
    setTableLoading("Marked " + (result.kept || 0) + " sender(s) as keep; refreshing table.");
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
  if (!emailCache.has(emailId)) {
    emailCache.set(emailId, await fetchJson("/api/email?id=" + encodeURIComponent(emailId), {}, "Load email preview"));
  }
  return emailCache.get(emailId);
}
document.getElementById("refresh").addEventListener("click", () => startScan(true));
pullFastmail.addEventListener("click", startFastmailPull);
document.getElementById("select-recommended").addEventListener("click", () => setChecks("recommended"));
document.getElementById("select-all").addEventListener("click", () => setChecks("all"));
document.getElementById("select-none").addEventListener("click", () => setChecks("none"));
for (const control of [filterStatus, filterLang, filterCategories, filterActions]) {
  control.addEventListener("change", applyFilters);
}
clearFilters.addEventListener("click", () => {
  for (const control of [filterStatus, filterLang, filterCategories, filterActions]) control.value = "";
  applyFilters();
});
keepSelected.addEventListener("click", keepChecked);
copyLogs.addEventListener("click", () => copyLogText(copyLogsFeedback, executeLog));
copyPullLogs.addEventListener("click", () => copyLogText(copyPullFeedback, pullLog));
document.addEventListener("click", (event) => {
  const button = event.target.closest(".panel-dismiss");
  if (!button?.dataset.dismiss) return;
  dismissPanel(button.dataset.dismiss);
});
document.querySelector('form[action="/execute"]').addEventListener("submit", startExecute);
list.addEventListener("click", (event) => {
  const detailButton = event.target.closest(".reason-detail-toggle");
  if (detailButton) {
    emailModal.hidden = false;
    emailModalTitle.textContent = detailButton.dataset.title || "Detail";
    emailModalContent.textContent = "";
    const detail = document.createElement("pre");
    detail.className = "detail-text";
    detail.textContent = detailButton.dataset.detail || "";
    emailModalContent.append(detail);
    return;
  }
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
  applyFilters();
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

function allowedHost(request: IncomingMessage): boolean {
  const host = request.headers.host?.toLowerCase();
  const allowed = new Set([`127.0.0.1:${PORT}`, `localhost:${PORT}`, `[::1]:${PORT}`]);
  if (["127.0.0.1", "localhost", "::1", "[::1]"].includes(HOST.toLowerCase())) {
    allowed.add(`${HOST.toLowerCase().replace(/^::1$/, "[::1]")}:${PORT}`);
  }
  return Boolean(host && allowed.has(host));
}

function sameOrigin(request: IncomingMessage): boolean {
  const host = request.headers.host?.toLowerCase();
  const origin = request.headers.origin;
  if (origin && origin !== `http://${host}`) return false;
  const fetchSite = request.headers["sec-fetch-site"];
  if (fetchSite && !["same-origin", "none"].includes(String(fetchSite))) return false;
  return true;
}

function requestCsrfToken(request: IncomingMessage, params?: URLSearchParams): string | null {
  const headerToken = request.headers["x-csrf-token"];
  if (Array.isArray(headerToken)) return headerToken[0] ?? null;
  return headerToken ?? params?.get("csrf_token") ?? null;
}

function validCsrfToken(value: string | null | undefined): boolean {
  if (!value) return false;
  const actual = Buffer.from(value);
  const expected = Buffer.from(CSRF_TOKEN);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

function rejectForbidden(response: ServerResponse): void {
  response.writeHead(403, { "Content-Type": "application/json" });
  response.end(JSON.stringify({ error: "forbidden" }));
}

function authorizedApiRequest(request: IncomingMessage, params?: URLSearchParams): boolean {
  return allowedHost(request) && sameOrigin(request) && validCsrfToken(requestCsrfToken(request, params));
}

function authorizedPageRequest(request: IncomingMessage): boolean {
  return allowedHost(request) && sameOrigin(request);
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
    if (request.method === "GET" && parsed.pathname === "/") {
      if (!authorizedPageRequest(request)) return rejectForbidden(response);
      return sendHtml(response, page());
    }
    if (request.method === "GET" && parsed.pathname === "/api/status") return sendJson(response, publicScanState());
    if (request.method === "GET" && parsed.pathname === "/api/candidates") return sendJson(response, candidatePayload());
    if (request.method === "GET" && parsed.pathname === "/api/execute/status") return sendJson(response, publicExecuteState());
    if (request.method === "GET" && parsed.pathname === "/api/pull/status") return sendJson(response, publicPullState());
    if (request.method === "GET" && parsed.pathname === "/api/email") {
      const id = Number(parsed.searchParams.get("id") ?? "");
      if (!Number.isInteger(id)) {
        response.writeHead(400, { "Content-Type": "application/json" });
        return response.end(JSON.stringify({ error: "invalid email id" }));
      }
      return sendJson(response, emailPayload(id));
    }
    if (request.method === "POST" && parsed.pathname === "/api/scan") {
      const params = new URLSearchParams(await readBody(request));
      if (!authorizedApiRequest(request, params)) return rejectForbidden(response);
      return sendJson(response, startScan(parsed.searchParams.get("force") === "1"));
    }
    if (request.method === "POST" && parsed.pathname === "/api/pull/fastmail") {
      const params = new URLSearchParams(await readBody(request));
      if (!authorizedApiRequest(request, params)) return rejectForbidden(response);
      return sendJson(response, startFastmailPull());
    }
    if (request.method === "POST" && parsed.pathname === "/api/execute") {
      const params = new URLSearchParams(await readBody(request));
      if (!authorizedApiRequest(request, params)) return rejectForbidden(response);
      const selected = new Set(params.getAll("candidate"));
      return sendJson(response, startExecute(selected, params.get("show_browser") !== "0"));
    }
    if (request.method === "POST" && parsed.pathname === "/api/keep") {
      const params = new URLSearchParams(await readBody(request));
      if (!authorizedApiRequest(request, params)) return rejectForbidden(response);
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
