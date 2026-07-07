import { lookup } from "node:dns/promises";
import { mkdirSync } from "node:fs";
import { isIP } from "node:net";
import { platform } from "node:os";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { connect as tlsConnect, type TLSSocket } from "node:tls";
import { chromium, type Browser, type BrowserContext, type Locator, type Page } from "playwright";

import { configDir, readTomlSectionNumber, readTomlSectionString } from "./unsubscribe-config.js";
import type { ProgressCallback } from "./unsubscribe-types.js";

export const BROWSER_LAUNCH_ARGS = ["--no-first-run", "--no-default-browser-check"];
export const BROWSER_GOTO_TIMEOUT_MS = 45_000;
export const BROWSER_IDLE_TIMEOUT_MS = 8_000;
export const BROWSER_BODY_TIMEOUT_MS = 5_000;
export const BROWSER_CLICK_TIMEOUT_MS = 5_000;
export const BROWSER_CONTROL_SCAN_LIMIT = 100;
export const URL_SAFETY_TIMEOUT_MS = 10_000;
export const FETCH_ATTEMPT_TIMEOUT_MS = 20_000;
export const ACTION_TIMEOUT_MS = 120_000;
export const MAX_ACTION_URLS_PER_METHOD = 3;
export const MAX_REMOTE_RETRY_AFTER_MS = 60_000;
export const RESPONSE_TEXT_SNIPPET_LIMIT = 20_000;
export const FETCH_DEFAULT_HEADERS = {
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

export type ActionOutcome = {
  success: boolean;
  message: string;
  screenshotPath?: string | null;
  rateLimited?: boolean;
};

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

export function logUrl(url: string): string {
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

export function methodLabel(method: string): string {
  if (method === "rfc8058_post") return "RFC8058 one-click POST";
  if (method === "http_get") return "HTTP GET";
  if (method === "browser_agent") return "browser fallback";
  if (method === "mailto") return "mailto SMTP fallback";
  return method;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
