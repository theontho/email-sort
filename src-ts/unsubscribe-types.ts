export type ProgressCallback = (message: string) => void;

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
