import { pathToFileURL } from "node:url";
import { createInterface } from "node:readline/promises";

import {
  ACTION_TIMEOUT_MS,
  MAX_ACTION_URLS_PER_METHOD,
  browserUnsubscribe,
  httpGet,
  logUrl,
  mailtoUnsubscribe,
  methodLabel,
  rfc8058Post,
  type ActionOutcome,
} from "./unsubscribe-actions.js";
import {
  EMAIL_TABLE,
  safeSender,
} from "./unsubscribe-config.js";
import {
  checkLocalSafetyLimit,
  latestRequests,
  logAttempt,
  openDb,
  recordKeep,
  recordRequest,
} from "./unsubscribe-db.js";
import type {
  ActionResult,
  Candidate,
  CandidateScanOptions,
  EmailRow,
  ExecuteResult,
  ProcessCandidateOptions,
  ProcessUnsubscribeListOptions,
  RequestRow,
} from "./unsubscribe-types.js";

export {
  browserUnsubscribe,
  hasSuccessText,
  httpGet,
  isUnsubscribeClickText,
  mailtoUnsubscribe,
  rfc8058Post,
  safeHttpsUrl,
} from "./unsubscribe-actions.js";
export { dbPath } from "./unsubscribe-config.js";
export {
  checkLocalSafetyLimit,
  ensureTables,
  latestRequests,
  logAttempt,
  openDb,
  recordKeep,
  recordRequest,
} from "./unsubscribe-db.js";
export type {
  ActionResult,
  Candidate,
  CandidateScanOptions,
  EmailRow,
  ExecuteResult,
  ProcessCandidateOptions,
  ProcessUnsubscribeListOptions,
  RequestRow,
} from "./unsubscribe-types.js";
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
