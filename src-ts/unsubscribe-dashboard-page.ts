const FAVICON_SVG =
  "data:image/svg+xml," +
  "%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E" +
  "%3Crect width='64' height='64' rx='14' fill='%230d1117'/%3E" +
  "%3Cpath d='M12 20h40v24H12z' fill='%23238636'/%3E" +
  "%3Cpath d='M12 20l20 15 20-15' fill='none' stroke='%23e6edf3' stroke-width='5' stroke-linejoin='round'/%3E" +
  "%3Ccircle cx='49' cy='17' r='8' fill='%23ff7b72'/%3E" +
  "%3C/svg%3E";

export function page(csrfToken: string, dashboardFrontendIteration: number): string {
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
    <input type="hidden" name="csrf_token" value="${csrfToken}">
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
const csrfToken = ${JSON.stringify(csrfToken)};
const dashboardFrontendIteration = ${JSON.stringify(dashboardFrontendIteration)};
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
