import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

export const EMAIL_TABLE = "emails";
export const LOCAL_MAX_PER_HOUR = 1_000_000;
export const LOCAL_MAX_PER_DAY = 1_000_000;

function defaultConfigDir(): string {
  if (process.platform === "win32") return join(process.env.APPDATA ?? homedir(), "email-sort");
  return join(homedir(), ".config", "email-sort");
}

export function configPath(): string {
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
  return path.replace(/^~(?=$|\/)/, homedir());
}

export function readTomlString(key: string): string | null {
  const match = readTomlText().match(new RegExp(`^\\s*${key}\\s*=\\s*["']([^"']+)["']`, "m"));
  return match?.[1] ?? null;
}

function tomlSection(section: string): string {
  const match = readTomlText().match(new RegExp(`\\[${section}\\]([\\s\\S]*?)(?:\\n\\[|$)`));
  return match?.[1] ?? "";
}

export function readTomlSectionString(section: string, key: string): string | null {
  const match = tomlSection(section).match(new RegExp(`^\\s*${key}\\s*=\\s*["']([^"']+)["']`, "m"));
  return match?.[1] ?? null;
}

export function readTomlSectionNumber(section: string, key: string, fallback: number): number {
  const match = tomlSection(section).match(new RegExp(`^\\s*${key}\\s*=\\s*([0-9]+)`, "m"));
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

export function configDir(): string {
  return dirname(configPath());
}

function safeSenderPatterns(): string[] {
  return readTomlSectionArray("unsubscribe", "safe_senders");
}

export function safeSender(sender: string): boolean {
  const lower = sender.toLowerCase();
  return safeSenderPatterns().some((pattern) => {
    try {
      return new RegExp(pattern, "i").test(lower);
    } catch {
      return lower.includes(pattern.toLowerCase());
    }
  });
}
