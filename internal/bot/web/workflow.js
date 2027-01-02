import { renderMarkdown } from "/markdown.js";

const esc = (s) =>
  String(s ?? "").replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])
  );

function fmtElapsed(isoOrMs) {
  const start = typeof isoOrMs === "number" ? isoOrMs : (isoOrMs ? new Date(isoOrMs).getTime() : 0);
  if (!start || Number.isNaN(start)) return "00:00";
  const sec = Math.max(0, Math.floor((Date.now() - start) / 1000));
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
  return `${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
}

function fmtDurationMs(ms) {
  const n = Number(ms || 0);
  if (n <= 0) return "";
  if (n < 1000) return `${n}ms`;
  const sec = n / 1000;
  if (sec < 60) return `${sec.toFixed(1)}s`;
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  return `${m}m ${String(s).padStart(2, "0")}s`;
}

function fmtTime(iso) {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function fmtShortNum(n) {
  const v = Number(n || 0);
  if (v >= 1000000) return `${(v / 1000000).toFixed(1)}M`;
  if (v >= 1000) return `${(v / 1000).toFixed(1)}k`;
  return String(v);
}

function shortPath(p) {
  const s = String(p || "");
  if (!s) return "";
  const parts = s.split("/").filter(Boolean);
  return parts.length > 2 ? `…/${parts.slice(-2).join("/")}` : s;
}

function normalizeHeaderArgs(args) {
  if (!args) return [];
  if (Array.isArray(args)) {
    return args.map((a) => ({
      name: String(a.name || ""),
      type: a.type || "string",
      required: Boolean(a.required),
      default: a.default,
      description: a.description || "",
      enum: Array.isArray(a.enum) ? a.enum : [],
    })).filter((a) => a.name);
  }
  if (typeof args === "object") {
    return Object.entries(args)
      .map(([name, spec]) => ({
        name,
        type: spec?.type || "string",
        required: Boolean(spec?.required),
        default: spec?.default,
        description: spec?.description || "",
        enum: Array.isArray(spec?.enum) ? spec.enum : [],
      }))
      .sort((a, b) => a.name.localeCompare(b.name));
  }
  return [];
}

function isRunActive(run) {
  return Boolean(run && (run.live || run.outcome === "running"));
}

function outcomeBadgeClass(outcome) {
  switch (outcome) {
    case "running": return "wf-running";
    case "ok": return "ok";
    case "error":
    case "timeout":
    case "memory":
    case "stalled":
      return "err";
    case "cancelled":
    default:
      return "";
  }
}

function eventTypeBadgeClass(type) {
  switch (type) {
    case "phase": return "wf-ev-phase";
    case "error": return "wf-ev-error";
    case "agent_start":
    case "agent_progress":
    case "agent_end": return "wf-ev-agent";
    case "board_item": return "wf-ev-board";
    case "findings_reported":
    case "artifact": return "wf-ev-artifact";
    case "finish": return "wf-ev-finish";
    default: return "wf-ev-log";
  }
}

function encodeRelPath(relPath) {
  return String(relPath || "")
    .split("/")
    .filter((seg) => seg.length > 0)
    .map(encodeURIComponent)
    .join("/");
}

function buildSchedulePrompt(name, args, opts) {
  const parts = ["/workflow", "run", name];
  if (opts.work_dir) {
    const wd = String(opts.work_dir);
    parts.push("--workdir", /\s/.test(wd) ? `"${wd.replace(/"/g, '\\"')}"` : wd);
  }
  if (opts.dry_run) parts.push("--dry-run");
  if (opts.model) parts.push("--model", opts.model);
  if (opts.concurrency && opts.concurrency !== 4) parts.push("--concurrency", String(opts.concurrency));
  if (opts.timeout_seconds > 0) parts.push("--timeout", `${opts.timeout_seconds}s`);
  for (const [k, v] of Object.entries(args || {})) {
    const sv = String(v ?? "");
    if (!sv) continue;
    if (/\s/.test(sv)) {
      parts.push(`${k}="${sv.replace(/"/g, '\\"')}"`);
    } else {
      parts.push(`${k}=${sv}`);
    }
  }
  return parts.join(" ");
}

function isValidationOK(val) {
  if (!val) return true;
  if (typeof val.valid === "boolean") return val.valid;
  return !Array.isArray(val.errors) || val.errors.length === 0;
}

// Rebuilds a phase → agent step tree from the flat event stream, tracking parallel
// open agents by task_id so Promise.all fan-outs never clobber sibling step nodes.
function buildStepGraph(events, run) {
  const live = isRunActive(run);
  const groups = [];
  const byTask = new Map();
  const openAgents = new Map();
  let cur = null;
  let lastOpenNode = null;
  const ensureGroup = (name) => {
    if (!cur || cur.name !== name) {
      cur = { key: `g${groups.length}`, name, status: "done", startedAt: "", endedAt: "", agents: [], others: [] };
      groups.push(cur);
    }
  };
  for (const ev of events || []) {
    const type = ev.type || "log";
    if (type === "phase") {
      ensureGroup(ev.phase || ev.message || "phase");
      cur.startedAt = cur.startedAt || ev.ts || "";
      continue;
    }
    if (!cur) ensureGroup("启动");
    cur.endedAt = ev.ts || cur.endedAt;
    const d = ev.data || {};
    if (type === "agent_start") {
      const key = d.task_id || `${cur.key}:a${cur.agents.length}`;
      const node = {
        key,
        label: ev.message || d.actor || "agent",
        role: d.role || "",
        phase: cur.name,
        startedAt: ev.ts || "",
        endedAt: "",
        durationMs: 0,
        tokens: 0,
        toolCalls: 0,
        llmTurns: 0,
        schemaRetries: 0,
        error: "",
        budget: false,
        liveActivity: "",
        events: [],
      };
      cur.agents.push(node);
      if (d.task_id) byTask.set(d.task_id, node);
      openAgents.set(key, node);
      lastOpenNode = node;
      continue;
    }
    if (type === "agent_progress") {
      const node = (d.task_id && byTask.get(d.task_id)) || lastOpenNode;
      if (node) {
        node.liveActivity = ev.message || d.tool_name || d.phase || "";
        if (d.tool_status === "ok" || d.tool_status === "error") {
          node.events.push(ev);
        }
      }
      continue;
    }
    if (type === "agent_end") {
      const node = (d.task_id && byTask.get(d.task_id)) || lastOpenNode;
      if (node) {
        node.endedAt = ev.ts || "";
        node.durationMs = Number(d.duration_ms) || 0;
        node.tokens = Number(d.total_tokens) || 0;
        node.toolCalls = Number(d.tool_calls) || 0;
        node.llmTurns = Number(d.llm_turns) || 0;
        node.schemaRetries = Number(d.schema_retries) || 0;
        node.error = d.error || "";
        node.budget = Boolean(d.budget_exhausted);
        node.liveActivity = "";
        openAgents.delete(node.key);
      }
      lastOpenNode = openAgents.size ? Array.from(openAgents.values())[openAgents.size - 1] : null;
      continue;
    }
    if (type === "agent_heartbeat") {
      const node = (d.task_id && byTask.get(d.task_id)) || lastOpenNode;
      if (node && !node.liveActivity) {
        node.liveActivity = ev.message || "执行中…";
      }
      continue;
    }
    const targetNode = (d.task_id && byTask.get(d.task_id)) || (openAgents.size === 1 ? lastOpenNode : null);
    (targetNode ? targetNode.events : cur.others).push(ev);
  }
  let failed = null;
  groups.forEach((g, i) => {
    const last = i === groups.length - 1;
    for (const n of g.agents) {
      n.status = n.endedAt ? (n.error || n.budget ? "error" : "ok") : (live ? "running" : "cancelled");
      if (!failed && n.status === "error") failed = n;
    }
    g.tokens = g.agents.reduce((s, n) => s + n.tokens, 0);
    g.status = g.agents.some((n) => n.status === "running")
      ? "running"
      : last && !live && (run?.outcome === "error" || run?.outcome === "timeout" || run?.outcome === "stalled")
        ? "error"
        : last && !live && run?.outcome === "cancelled" ? "cancelled" : "done";
  });
  return { groups, failed };
}

// A run can only resume when the script declares an enum arg (from / resume*) whose
// values match the phase names it emits.
function findResumeArg(header, run) {
  const phase = String(run?.phase || "");
  if (!phase) return null;
  for (const spec of normalizeHeaderArgs(header?.args)) {
    if (!spec.enum.length || !/^(from|.*_from|resume.*|.*resume.*)$/.test(spec.name)) continue;
    const hit = spec.enum.find((v) => phase === v || phase.startsWith(`${v}:`) || phase.startsWith(`${v}-`));
    if (hit) return { name: spec.name, value: hit };
  }
  return null;
}

const STEP_ICON = { ok: "✓", error: "✗", running: "●", cancelled: "■" };
const STEP_STATUS_LABEL = { ok: "完成", error: "失败", running: "运行中", cancelled: "已中断", done: "完成" };

export class WorkflowPaneController {
  constructor(api, hooks = {}) {
    this.api = api;
    this.apiText = hooks.apiText || (async (path, opts) => {
      const data = await api(path, opts);
      return typeof data === "string" ? data : JSON.stringify(data, null, 2);
    });
    this.getWorkDir = hooks.getWorkDir || (() => "");
    this.getModels = hooks.getModels || (() => []);
    this.onSchedule = hooks.onSchedule || (() => {});
    this.onShow = hooks.onShow || (() => {});
    this.onStateChange = hooks.onStateChange || (() => {});

    this.workflows = [];
    this.resolvedWorkDir = "";
    this.runs = [];
    this.selectedName = "";
    this.scriptDetail = null;
    this.editorOpen = false;
    this.editorDraft = "";
    this.validationResult = null;
    this.editorStatus = "";

    this.selectedRunId = "";
    this.selectedRun = null;
    this.events = [];
    this.eventsTotal = 0;
    this.artifactPath = "";
    this.artifactContent = "";
    this.artifactKind = "";
    this.artifactLoading = false;
    this.artifactError = "";
    this.expandedSteps = new Set();
    this.expandedPhaseLogs = new Set();
    this.focusedStep = "";
    this.showRawEvents = false;
    this.retryNotice = "";

    this.activeTab = "scripts";
    this.elapsedTimer = null;
    this.authoring = false;
    this.authorAbort = null;
    this.runningSubmit = false;
    this.promoting = false;
    this.promoteStatus = "";
    this.promoteIsError = false;
    this.deletingScript = false;
    this.scriptNotice = "";
    this.scriptNoticeIsError = false;
    this.cleaningRuns = false;
    this.runsNotice = "";
    this.runsNoticeIsError = false;
    this.argValues = {};
    this.runOpts = {
      dry_run: false,
      model: "",
      concurrency: 4,
      timeout_seconds: "",
    };

    this.$ = (id) => document.getElementById(id);
    this.bind();
  }

  workDir() {
    return this.getWorkDir() || this.resolvedWorkDir || "";
  }

  qs(extra = {}) {
    const p = new URLSearchParams();
    const wd = this.getWorkDir();
    if (wd) p.set("work_dir", wd);
    for (const [k, v] of Object.entries(extra)) {
      if (v !== undefined && v !== null && v !== "") p.set(k, String(v));
    }
    const s = p.toString();
    return s ? `?${s}` : "";
  }

  bind() {
    this.$("closeWorkflowBtn")?.addEventListener("click", () => this.hide());
    this.$("wfNewAuthorBtn")?.addEventListener("click", () => this.openAuthorModal());
    document.querySelectorAll(".wf-tab").forEach((btn) => {
      btn.addEventListener("click", () => this.switchTab(btn.dataset.wfTab));
    });

    this.$("wfAuthorCancelBtn")?.addEventListener("click", () => this.closeAuthorModal());
    this.$("wfAuthorSubmitBtn")?.addEventListener("click", () => this.submitAuthor());
    this.$("wfAuthorModal")?.addEventListener("click", (e) => {
      if (e.target === this.$("wfAuthorModal") && !this.authoring) this.closeAuthorModal();
    });
    this.$("wfAuthorGoal")?.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
        e.preventDefault();
        this.submitAuthor();
      }
    });

    this.$("wfTabScripts")?.addEventListener("click", (e) => {
      if (e.target.closest("[data-wf-dismiss-retry]")) {
        this.retryNotice = "";
        this.renderScriptDetail();
        return;
      }
      if (e.target.closest("#wfRunBtn")) {
        this.runSelectedWorkflow();
        return;
      }
      if (e.target.closest("#wfScheduleBtn")) {
        this.scheduleSelectedWorkflow();
        return;
      }
      if (e.target.closest("#wfPromoteBtn")) {
        this.promoteSelectedWorkflow();
        return;
      }
      if (e.target.closest("#wfDeleteScriptBtn")) {
        this.deleteSelectedWorkflow();
        return;
      }
      if (e.target.closest("#wfToggleEditorBtn")) {
        this.editorOpen = !this.editorOpen;
        this.editorStatus = "";
        this.renderScriptDetail();
        return;
      }
      if (e.target.closest("#wfValidateBtn")) {
        this.validateEditor();
        return;
      }
      if (e.target.closest("#wfSaveBtn")) {
        this.saveEditor();
        return;
      }
      const card = e.target.closest("[data-wf-select]");
      if (card) {
        this.selectWorkflow(card.dataset.wfSelect, false);
        return;
      }
    });

    this.$("wfTabScripts")?.addEventListener("input", (e) => {
      const argEl = e.target.closest("[data-wf-arg]");
      if (argEl) {
        const key = argEl.dataset.wfArg;
        this.argValues[key] = argEl.type === "checkbox" ? String(argEl.checked) : argEl.value;
        return;
      }
      if (e.target.id === "wfEditorTextarea") {
        this.editorDraft = e.target.value;
      } else if (e.target.id === "wfOptConcurrency") {
        this.runOpts.concurrency = Number(e.target.value) || 4;
      } else if (e.target.id === "wfOptTimeout") {
        this.runOpts.timeout_seconds = e.target.value;
      }
    });

    this.$("wfTabScripts")?.addEventListener("change", (e) => {
      const argEl = e.target.closest("[data-wf-arg]");
      if (argEl) {
        const key = argEl.dataset.wfArg;
        this.argValues[key] = argEl.type === "checkbox" ? String(argEl.checked) : argEl.value;
        return;
      }
      if (e.target.id === "wfOptDryRun") {
        this.runOpts.dry_run = e.target.checked;
      } else if (e.target.id === "wfOptModel") {
        this.runOpts.model = e.target.value;
      }
    });

    this.$("wfTabRuns")?.addEventListener("click", (e) => {
      const stepToggle = e.target.closest("[data-wf-step-toggle]");
      if (stepToggle) {
        const k = stepToggle.dataset.wfStepToggle;
        if (this.expandedSteps.has(k)) this.expandedSteps.delete(k);
        else this.expandedSteps.add(k);
        this.renderRunDetail(true);
        return;
      }
      const phaseLogs = e.target.closest("[data-wf-phase-logs]");
      if (phaseLogs) {
        const k = phaseLogs.dataset.wfPhaseLogs;
        if (this.expandedPhaseLogs.has(k)) this.expandedPhaseLogs.delete(k);
        else this.expandedPhaseLogs.add(k);
        this.renderRunDetail(true);
        return;
      }
      const retryBtn = e.target.closest("[data-wf-retry]");
      if (retryBtn) {
        e.stopPropagation();
        this.retryRun(retryBtn.dataset.wfRetry === "resume");
        return;
      }
      if (e.target.closest("[data-wf-jump-step]")) {
        e.stopPropagation();
        this.jumpToFailedStep();
        return;
      }
      if (e.target.closest("[data-wf-toggle-raw]")) {
        this.showRawEvents = !this.showRawEvents;
        this.renderRunDetail(true);
        return;
      }
      const cancelBtn = e.target.closest("[data-wf-cancel-run]");
      if (cancelBtn) {
        e.stopPropagation();
        this.cancelRun(cancelBtn.dataset.wfCancelRun);
        return;
      }
      const deleteRunBtn = e.target.closest("[data-wf-delete-run]");
      if (deleteRunBtn) {
        e.stopPropagation();
        this.deleteRun(deleteRunBtn.dataset.wfDeleteRun, deleteRunBtn.dataset.wfDeleteShort || "");
        return;
      }
      const artBtn = e.target.closest("[data-wf-artifact]");
      if (artBtn) {
        this.viewArtifact(this.selectedRunId, artBtn.dataset.wfArtifact, artBtn.dataset.wfArtifactKind || "");
        return;
      }
      if (e.target.closest("#wfArtifactCloseBtn")) {
        this.artifactPath = "";
        this.artifactContent = "";
        this.artifactError = "";
        this.renderRunDetail();
        return;
      }
      if (e.target.closest("#wfArtifactExpandBtn")) {
        this.openArtifactInDrawer();
        return;
      }
      if (e.target.closest("#wfCleanRunsBtn")) {
        this.cleanOldRuns();
        return;
      }
      if (e.target.closest("#wfRefreshRunsBtn")) {
        this.refreshRuns();
        return;
      }
      const runCard = e.target.closest("[data-wf-run-id]");
      if (runCard) {
        this.selectRun(runCard.dataset.wfRunId, false);
        return;
      }
    });
  }

  show(tab = null) {
    this.onShow();
    this.$("workflowPane")?.classList.remove("hidden");
    this.updateWorkspaceLabel();
    if (tab) this.switchTab(tab);
    this.renderScripts();
    this.renderRuns();
    this.syncTicker();
    this.onStateChange();
  }

  hide() {
    this.$("workflowPane")?.classList.add("hidden");
    this.onStateChange();
  }

  isOpen() {
    return !this.$("workflowPane")?.classList.contains("hidden");
  }

  switchTab(tab) {
    this.activeTab = tab === "runs" ? "runs" : "scripts";
    document.querySelectorAll(".wf-tab").forEach((b) => {
      b.classList.toggle("active", b.dataset.wfTab === this.activeTab);
    });
    this.$("wfTabScripts")?.classList.toggle("active", this.activeTab === "scripts");
    this.$("wfTabRuns")?.classList.toggle("active", this.activeTab === "runs");
    if (this.activeTab === "scripts") this.renderScripts();
    else this.renderRuns();
  }

  activeRunCount() {
    return this.runs.filter(isRunActive).length;
  }

  updateWorkspaceLabel() {
    const el = this.$("wfWorkspaceLabel");
    if (!el) return;
    const wd = this.workDir();
    el.textContent = wd ? `📁 ${shortPath(wd)}` : "默认工作区";
    el.title = wd || "";
  }

  async refreshAll() {
    await Promise.all([this.refreshWorkflows(), this.refreshRuns()]);
    this.updateWorkspaceLabel();
    this.onStateChange();
  }

  async refreshWorkflows() {
    try {
      const data = await this.api(`/v1/workflows${this.qs()}`);
      this.workflows = Array.isArray(data.workflows) ? data.workflows : [];
      if (data.work_dir) this.resolvedWorkDir = data.work_dir;
      this.updateWorkspaceLabel();
      if (this.selectedName && !this.workflows.some((w) => w.name === this.selectedName)) {
        this.selectedName = "";
        this.scriptDetail = null;
      }
      if (!this.selectedName && this.workflows.length > 0 && this.isOpen()) {
        await this.selectWorkflow(this.workflows[0].name, false);
      } else {
        this.renderScripts();
      }
      this.onStateChange();
    } catch (err) {
      console.warn("load workflows failed", err);
      const list = this.$("wfScriptList");
      if (list) list.innerHTML = `<div class="alert-bar">加载工作流失败：${esc(err.message)}</div>`;
    }
  }

  async refreshRuns() {
    try {
      const data = await this.api(`/v1/workflows/runs${this.qs({ limit: 50 })}`);
      this.runs = Array.isArray(data.runs) ? data.runs : [];
      const countEl = this.$("wfRunCount");
      if (countEl) countEl.textContent = String(this.runs.length);
      if (this.selectedRunId) {
        const match = this.runs.find((r) => r.run_id === this.selectedRunId);
        if (match) this.selectedRun = match;
      }
      this.renderRunList();
      this.renderRunDetail(true);
      this.syncTicker();
      this.onStateChange();
    } catch (err) {
      console.warn("load workflow runs failed", err);
    }
  }

  async selectWorkflow(name, autoOpen = true) {
    if (!name) return;
    this.selectedName = name;
    this.runOpts.dry_run = false;
    this.retryNotice = "";
    this.validationResult = null;
    this.editorStatus = "";
    this.promoteStatus = "";
    this.promoteIsError = false;
    this.scriptNotice = "";
    this.scriptNoticeIsError = false;
    this.renderScriptList();
    const detailEl = this.$("wfScriptDetail");
    if (detailEl) detailEl.innerHTML = '<div class="muted xs" style="padding:10px">加载脚本中…</div>';
    if (autoOpen) this.show("scripts");
    try {
      const detail = await this.api(`/v1/workflows/script${this.qs({ name })}`);
      this.scriptDetail = detail;
      this.editorDraft = detail.source_code || "";
      this.validationResult = detail.validation || null;
      this.initArgValues(detail.header);
      this.renderScriptDetail();
    } catch (err) {
      if (detailEl) detailEl.innerHTML = `<div class="alert-bar">加载脚本失败：${esc(err.message)}</div>`;
    }
  }

  initArgValues(header) {
    const next = {};
    for (const spec of normalizeHeaderArgs(header?.args)) {
      if (spec.default !== undefined && spec.default !== null) {
        next[spec.name] = String(spec.default);
      } else if (spec.type === "boolean") {
        next[spec.name] = "false";
      } else {
        next[spec.name] = "";
      }
    }
    this.argValues = next;
  }

  collectArgsMap() {
    const out = {};
    const specs = normalizeHeaderArgs(this.scriptDetail?.header?.args);
    for (const spec of specs) {
      const raw = this.argValues[spec.name];
      if (raw === undefined || raw === "") continue;
      if (spec.type === "boolean" && raw === "false" && spec.default === undefined && !spec.required) continue;
      out[spec.name] = String(raw);
    }
    return out;
  }

  async runSelectedWorkflow() {
    if (!this.scriptDetail || this.runningSubmit) return;
    const args = this.collectArgsMap();
    const timeoutVal = String(this.runOpts.timeout_seconds || "").trim();
    const body = {
      work_dir: this.workDir(),
      name: this.scriptDetail.name,
      args,
      dry_run: Boolean(this.runOpts.dry_run),
      concurrency: Number(this.runOpts.concurrency) || 4,
      max_tokens_budget: 0,
      timeout_seconds: timeoutVal ? Math.max(0, Number(timeoutVal) || 0) : 0,
      model: this.runOpts.model || "",
    };
    this.runningSubmit = true;
    this.renderScriptDetail();
    try {
      const run = await this.api("/v1/workflows/run", {
        method: "POST",
        body: JSON.stringify(body),
      });
      this.upsertRun(run);
      this.onStateChange();
      this.retryNotice = "";
      this.switchTab("runs");
      await this.selectRun(run.run_id, false);
    } catch (err) {
      alert("启动工作流失败：" + err.message);
    } finally {
      this.runningSubmit = false;
      if (this.activeTab === "scripts") this.renderScriptDetail();
    }
  }

  scheduleSelectedWorkflow() {
    if (!this.scriptDetail) return;
    const args = this.collectArgsMap();
    const timeoutVal = Number(this.runOpts.timeout_seconds || 0) || 0;
    const prompt = buildSchedulePrompt(this.scriptDetail.name, args, {
      work_dir: this.workDir(),
      dry_run: this.runOpts.dry_run,
      model: this.runOpts.model,
      concurrency: Number(this.runOpts.concurrency) || 4,
      timeout_seconds: timeoutVal,
    });
    this.onSchedule(this.scriptDetail.name, prompt);
  }

  async validateEditor() {
    if (!this.scriptDetail) return;
    this.editorStatus = "校验中…";
    this.renderScriptDetail();
    try {
      const rep = await this.api("/v1/workflows/validate", {
        method: "POST",
        body: JSON.stringify({
          work_dir: this.workDir(),
          name: this.scriptDetail.name,
          source_code: this.editorDraft,
        }),
      });
      this.validationResult = rep;
      this.editorStatus = isValidationOK(rep) ? "✓ 校验通过" : "✗ 校验未通过";
    } catch (err) {
      this.validationResult = { valid: false, errors: [err.message] };
      this.editorStatus = "✗ 校验请求失败";
    }
    this.renderScriptDetail();
  }

  async promoteSelectedWorkflow() {
    if (!this.scriptDetail || this.promoting) return;
    const name = this.scriptDetail.name;
    const callPromote = (overwrite) =>
      this.api("/v1/workflows/promote", {
        method: "POST",
        body: JSON.stringify({
          work_dir: this.workDir(),
          name,
          target_name: "",
          overwrite,
          move: false,
        }),
      });

    this.promoting = true;
    this.promoteStatus = "";
    this.promoteIsError = false;
    this.renderScriptDetail();
    try {
      try {
        await callPromote(false);
      } catch (err) {
        const isConflict =
          err?.status === 409 ||
          err?.code === "already_exists" ||
          /global workflow already exists|already_exists|HTTP 409/i.test(String(err?.message || ""));
        if (!isConflict) throw err;
        if (!confirm("全局已存在同名工作流，是否覆盖？")) {
          return;
        }
        await callPromote(true);
      }
      this.promoteStatus = "已提升至全局（所有工作区共用）";
      this.promoteIsError = false;
      await this.refreshWorkflows();
    } catch (err) {
      this.promoteStatus = `提升失败：${err.message}`;
      this.promoteIsError = true;
    } finally {
      this.promoting = false;
      if (this.activeTab === "scripts") this.renderScriptDetail();
    }
  }

  async deleteSelectedWorkflow() {
    if (!this.scriptDetail || this.deletingScript) return;
    const name = this.scriptDetail.name;
    const scope = this.scriptDetail.source || "project";
    const scopeLabel = scope === "global" ? "全局" : "项目";
    if (!confirm(`确认删除${scopeLabel}工作流「${name}」？此操作不可恢复。`)) {
      return;
    }
    this.deletingScript = true;
    this.scriptNotice = "";
    this.scriptNoticeIsError = false;
    this.renderScriptDetail();
    try {
      await this.api(`/v1/workflows/script${this.qs({ name, scope })}`, {
        method: "DELETE",
      });
      this.selectedName = "";
      this.scriptDetail = null;
      this.editorOpen = false;
      this.editorDraft = "";
      this.validationResult = null;
      await this.refreshWorkflows();
      this.scriptNotice = `已删除工作流 ${name}`;
      this.scriptNoticeIsError = false;
      this.renderScriptList();
    } catch (err) {
      this.scriptNotice = `删除失败：${err.message}`;
      this.scriptNoticeIsError = true;
      this.renderScripts();
    } finally {
      this.deletingScript = false;
    }
  }

  async saveEditor() {
    if (!this.scriptDetail) return;
    this.editorStatus = "保存中…";
    this.renderScriptDetail();
    try {
      const detail = await this.api("/v1/workflows/script", {
        method: "PUT",
        body: JSON.stringify({
          work_dir: this.workDir(),
          scope: this.scriptDetail.source || "project",
          name: this.scriptDetail.name,
          source_code: this.editorDraft,
        }),
      });
      this.scriptDetail = detail;
      this.editorDraft = detail.source_code || this.editorDraft;
      this.validationResult = detail.validation || null;
      this.editorStatus = "✓ 已保存";
      await this.refreshWorkflows();
    } catch (err) {
      this.editorStatus = `✗ 保存失败：${err.message}`;
      this.renderScriptDetail();
    }
  }

  openAuthorModal() {
    const modal = this.$("wfAuthorModal");
    if (!modal) return;
    const modelSel = this.$("wfAuthorModel");
    if (modelSel) {
      const models = this.getModels() || [];
      modelSel.innerHTML = '<option value="">默认模型</option>' +
        models.map((m) => `<option value="${esc(m.name)}">${esc(m.name)}</option>`).join("");
    }
    this.$("wfAuthorError")?.classList.add("hidden");
    this.$("wfAuthorProgress")?.classList.add("hidden");
    modal.classList.remove("hidden");
    setTimeout(() => this.$("wfAuthorGoal")?.focus(), 20);
  }

  closeAuthorModal() {
    if (this.authoring && this.authorAbort) {
      this.authorAbort.abort();
      return;
    }
    this.$("wfAuthorModal")?.classList.add("hidden");
  }

  async submitAuthor() {
    if (this.authoring) return;
    const goal = (this.$("wfAuthorGoal")?.value || "").trim();
    const outputPath = (this.$("wfAuthorPath")?.value || "").trim();
    const model = (this.$("wfAuthorModel")?.value || "").trim();
    const errEl = this.$("wfAuthorError");
    const progEl = this.$("wfAuthorProgress");
    const submitBtn = this.$("wfAuthorSubmitBtn");
    const cancelBtn = this.$("wfAuthorCancelBtn");

    if (!goal) {
      if (errEl) {
        errEl.textContent = "请输入目标描述";
        errEl.classList.remove("hidden");
      }
      return;
    }

    const abortCtl = new AbortController();
    this.authorAbort = abortCtl;
    this.authoring = true;
    errEl?.classList.add("hidden");
    progEl?.classList.remove("hidden");
    if (submitBtn) submitBtn.disabled = true;
    const origCancelLabel = cancelBtn?.textContent || "取消";
    if (cancelBtn) cancelBtn.textContent = "停止生成";

    try {
      const body = { work_dir: this.workDir(), goal };
      if (outputPath) body.output_path = outputPath;
      if (model) body.model = model;
      const res = await this.api("/v1/workflows/author", {
        method: "POST",
        body: JSON.stringify(body),
        signal: abortCtl.signal,
      });
      if (this.$("wfAuthorGoal")) this.$("wfAuthorGoal").value = "";
      if (this.$("wfAuthorPath")) this.$("wfAuthorPath").value = "";
      this.authoring = false;
      this.authorAbort = null;
      this.closeAuthorModal();
      await this.refreshWorkflows();
      const outPath = res.output_path || "";
      const baseName = outPath.split("/").filter(Boolean).pop() || "";
      const cleanName = baseName.replace(/\.dwf\.js$/, "");
      const matched = this.workflows.find((w) =>
        w.path === outPath || w.name === cleanName || w.name === baseName
      );
      this.show("scripts");
      if (matched) {
        await this.selectWorkflow(matched.name, false);
        this.editorOpen = true;
      } else if (cleanName) {
        await this.selectWorkflow(cleanName, false);
        this.editorOpen = true;
      }
      this.runOpts.dry_run = true;
      if (res.response) {
        const firstLine = String(res.response).trim().split("\n")[0];
        this.scriptNotice = `已生成工作流${firstLine ? "：" + firstLine.slice(0, 120) : ""}（已默认勾选 Dry Run 供首轮验证）`;
        this.scriptNoticeIsError = false;
      }
      this.renderScripts();
    } catch (err) {
      if (errEl) {
        errEl.textContent = abortCtl.signal.aborted ? "已取消生成" : ("生成失败：" + err.message);
        errEl.classList.remove("hidden");
      }
    } finally {
      this.authoring = false;
      this.authorAbort = null;
      progEl?.classList.add("hidden");
      if (submitBtn) submitBtn.disabled = false;
      if (cancelBtn) cancelBtn.textContent = origCancelLabel;
    }
  }

  async selectRun(runId, autoOpen = true) {
    if (!runId) return;
    this.selectedRunId = runId;
    this.artifactPath = "";
    this.artifactContent = "";
    this.artifactError = "";
    this.events = [];
    this.eventsTotal = 0;
    const known = this.runs.find((r) => r.run_id === runId);
    if (known) this.selectedRun = known;
    if (autoOpen) this.show("runs");
    this.renderRuns();
    try {
      const pageLimit = 2000;
      const [run, evData] = await Promise.all([
        this.api(`/v1/workflows/runs/${encodeURIComponent(runId)}${this.qs()}`),
        this.api(`/v1/workflows/runs/${encodeURIComponent(runId)}/events${this.qs({ since: 0, limit: pageLimit })}`),
      ]);
      if (this.selectedRunId !== runId) return;
      this.selectedRun = run;
      this.upsertRun(run);
      let evs = Array.isArray(evData.events) ? evData.events : [];
      const total = Number(evData.total ?? evs.length);
      if (total > evs.length) {
        const tailSince = Math.max(evs.length, total - pageLimit);
        const tailData = await this.api(
          `/v1/workflows/runs/${encodeURIComponent(runId)}/events${this.qs({ since: tailSince, limit: pageLimit })}`
        );
        if (this.selectedRunId !== runId) return;
        if (Array.isArray(tailData.events) && tailData.events.length) {
          evs = evs.concat(tailData.events);
        }
      }
      this.events = evs;
      this.eventsTotal = total;
      this.renderRuns();
      this.syncTicker();
    } catch (err) {
      const det = this.$("wfRunDetail");
      if (det) det.innerHTML = `<div class="alert-bar">加载运行详情失败：${esc(err.message)}</div>`;
    }
  }

  // Re-launch from a finished run: prefill the Scripts form with that run's args
  // and options. resume=true additionally sets the script's resume arg (e.g. from).
  async retryRun(resume = false) {
    const run = this.selectedRun;
    const wf = this.workflows.find((w) => w.name === run?.name);
    if (!run || !wf) return;
    const req = run.request || {};
    const resumeArg = resume ? findResumeArg(wf.header, run) : null;
    this.show("scripts");
    await this.selectWorkflow(run.name, false);
    for (const [k, v] of Object.entries(req.args || {})) {
      if (v !== undefined && v !== null) this.argValues[k] = String(v);
    }
    if (resumeArg) this.argValues[resumeArg.name] = resumeArg.value;
    this.runOpts.dry_run = Boolean(req.dry_run);
    this.runOpts.model = req.model || "";
    if (req.concurrency) this.runOpts.concurrency = req.concurrency;
    this.runOpts.timeout_seconds = req.timeout_seconds ? String(req.timeout_seconds) : "";
    const shortId = run.short_id || run.run_id.slice(-6);
    this.retryNotice = `↻ 重跑自 #${shortId}：已预填上次参数与运行选项`
      + `${resumeArg ? `；${resumeArg.name}=${resumeArg.value}（从该阶段续跑，跳过的阶段读脚本缓存）` : "（从头执行）"}`
      + `${req.args ? "" : "；该运行未记录参数，按脚本默认值"}`
      + `${run.phase ? `。上次结束于 ${run.phase}` : ""}`;
    this.renderScriptDetail();
  }

  jumpToFailedStep() {
    const failed = buildStepGraph(this.events, this.selectedRun).failed;
    if (!failed) return;
    this.focusedStep = failed.key;
    this.expandedSteps.add(failed.key);
    this.renderRunDetail(true);
    this.$("wfRunDetail")?.querySelector(".wf-step-node.focused")?.scrollIntoView({ block: "center", behavior: "smooth" });
  }

  async cancelRun(runId) {
    if (!runId) return;
    try {
      await this.api(`/v1/workflows/runs/${encodeURIComponent(runId)}/cancel${this.qs()}`, {
        method: "POST",
      });
    } catch (err) {
      alert("停止运行失败：" + err.message);
    }
  }

  async deleteRun(runId, shortId = "") {
    if (!runId) return;
    const label = shortId || runId.slice(-6);
    if (!confirm(`确认删除运行记录 ${label} 及其所有产物？`)) {
      return;
    }
    this.runsNotice = "";
    this.runsNoticeIsError = false;
    try {
      await this.api(`/v1/workflows/runs/${encodeURIComponent(runId)}${this.qs()}`, {
        method: "DELETE",
      });
      if (this.selectedRunId === runId) {
        this.selectedRunId = "";
        this.selectedRun = null;
        this.events = [];
        this.eventsTotal = 0;
        this.artifactPath = "";
        this.artifactContent = "";
        this.artifactError = "";
      }
      this.runsNotice = `已删除运行记录 ${label}`;
      this.runsNoticeIsError = false;
      await this.refreshRuns();
    } catch (err) {
      this.runsNotice = `删除失败：${err.message}`;
      this.runsNoticeIsError = true;
      this.renderRunList();
    }
  }

  async cleanOldRuns() {
    if (this.cleaningRuns) return;
    const parseCleanResult = (res) => {
      const removedRuns = Array.isArray(res?.RemovedRuns)
        ? res.RemovedRuns
        : (Array.isArray(res?.removed_runs) ? res.removed_runs : []);
      const removedWorktrees = Array.isArray(res?.RemovedWorktrees)
        ? res.RemovedWorktrees
        : (Array.isArray(res?.removed_worktrees) ? res.removed_worktrees : []);
      const skipped = Array.isArray(res?.SkippedWorktrees)
        ? res.SkippedWorktrees
        : (Array.isArray(res?.skipped) ? res.skipped : []);
      return { removedRuns, removedWorktrees, skipped };
    };

    this.cleaningRuns = true;
    this.runsNotice = "";
    this.runsNoticeIsError = false;
    this.renderRunList();
    try {
      const previewRaw = await this.api("/v1/workflows/clean", {
        method: "POST",
        body: JSON.stringify({
          work_dir: this.workDir(),
          older_than_hours: 168,
          dry_run: true,
        }),
      });
      const preview = parseCleanResult(previewRaw);
      const total = preview.removedRuns.length + preview.removedWorktrees.length;
      if (total === 0) {
        this.runsNotice = "没有超过 7 天的旧运行记录可清理";
        this.runsNoticeIsError = false;
        return;
      }
      const parts = [];
      if (preview.removedRuns.length) parts.push(`${preview.removedRuns.length} 条旧运行记录`);
      if (preview.removedWorktrees.length) parts.push(`${preview.removedWorktrees.length} 个旧 worktree`);
      if (!confirm(`发现 ${parts.join("和 ")}（超过 7 天），确认清理？`)) {
        return;
      }
      const actualRaw = await this.api("/v1/workflows/clean", {
        method: "POST",
        body: JSON.stringify({
          work_dir: this.workDir(),
          older_than_hours: 168,
          dry_run: false,
        }),
      });
      const actual = parseCleanResult(actualRaw);
      const doneParts = [];
      if (actual.removedRuns.length) doneParts.push(`${actual.removedRuns.length} 条运行记录`);
      if (actual.removedWorktrees.length) doneParts.push(`${actual.removedWorktrees.length} 个 worktree`);
      if (actual.skipped.length) doneParts.push(`跳过 ${actual.skipped.length} 个`);
      this.runsNotice = doneParts.length ? `已清理 ${doneParts.join("，")}` : "清理完成";
      this.runsNoticeIsError = false;
      await this.refreshRuns();
      if (this.selectedRunId && !this.runs.some((r) => r.run_id === this.selectedRunId)) {
        this.selectedRunId = "";
        this.selectedRun = null;
        this.events = [];
        this.eventsTotal = 0;
        this.artifactPath = "";
        this.artifactContent = "";
        this.renderRunDetail(false);
      }
    } catch (err) {
      this.runsNotice = `清理失败：${err.message}`;
      this.runsNoticeIsError = true;
    } finally {
      this.cleaningRuns = false;
      if (this.activeTab === "runs") this.renderRunList();
    }
  }

  async viewArtifact(runId, relPath, kind = "") {
    if (!runId || !relPath) return;
    this.artifactPath = relPath;
    this.artifactKind = kind || (relPath.endsWith(".json") ? "json" : relPath.endsWith(".md") ? "markdown" : "text");
    this.artifactLoading = true;
    this.artifactError = "";
    this.artifactContent = "";
    this.renderRunDetail();
    try {
      const text = await this.apiText(
        `/v1/workflows/runs/${encodeURIComponent(runId)}/artifacts/${encodeRelPath(relPath)}${this.qs()}`
      );
      this.artifactContent = text;
    } catch (err) {
      this.artifactError = err.message;
    } finally {
      this.artifactLoading = false;
      this.renderRunDetail();
    }
  }

  openArtifactInDrawer() {
    if (!this.artifactPath) return;
    const titleEl = this.$("logDrawerTitle");
    const bodyEl = this.$("logDrawerBody");
    const drawer = this.$("logDrawer");
    if (!drawer || !bodyEl) return;
    if (titleEl) titleEl.textContent = `Artifact · ${this.artifactPath}`;
    bodyEl.innerHTML = this.renderArtifactContentHTML();
    drawer.classList.remove("hidden");
  }

  renderArtifactContentHTML() {
    if (this.artifactLoading) return '<div class="muted xs">加载产物中…</div>';
    if (this.artifactError) return `<div class="alert-bar">读取失败：${esc(this.artifactError)}</div>`;
    const isJSON = this.artifactKind === "json" || this.artifactPath.toLowerCase().endsWith(".json");
    if (isJSON) {
      let pretty = this.artifactContent;
      try {
        pretty = JSON.stringify(JSON.parse(this.artifactContent), null, 2);
      } catch {
        // Keep raw content if not valid JSON
      }
      return `<pre class="wf-artifact-pre">${esc(pretty)}</pre>`;
    }
    const isMD = this.artifactKind === "markdown" || /\.mdx?$/i.test(this.artifactPath);
    if (isMD) {
      return `<div class="wf-artifact-md">${renderMarkdown(this.artifactContent)}</div>`;
    }
    return `<pre class="wf-artifact-pre">${esc(this.artifactContent)}</pre>`;
  }

  upsertRun(run) {
    if (!run || !run.run_id) return;
    const idx = this.runs.findIndex((r) => r.run_id === run.run_id);
    if (idx >= 0) this.runs[idx] = { ...this.runs[idx], ...run };
    else this.runs.unshift(run);
    this.runs.sort((a, b) => new Date(b.started_at || 0).getTime() - new Date(a.started_at || 0).getTime());
    const countEl = this.$("wfRunCount");
    if (countEl) countEl.textContent = String(this.runs.length);
  }

  matchesActiveWorkDir(wd) {
    const active = this.workDir();
    return !active || !wd || active === wd;
  }

  evictOldestNonStructuralEvent() {
    const idx = this.events.findIndex((e) =>
      e.type === "agent_progress" ||
      e.type === "world_run_heartbeat" ||
      e.type === "agent_heartbeat" ||
      e.type === "log"
    );
    if (idx >= 0) this.events.splice(idx, 1);
    else this.events.shift();
  }

  applyRunStarted(run) {
    if (!run || !run.run_id) return;
    if (!this.matchesActiveWorkDir(run.work_dir) && this.selectedRunId !== run.run_id) return;
    this.upsertRun(run);
    if (this.selectedRunId === run.run_id) {
      this.selectedRun = run;
    }
    if (this.isOpen() && this.activeTab === "runs") this.renderRuns();
    this.syncTicker();
    this.onStateChange();
  }

  applyWorkflowEvent(payload) {
    if (payload?.author) {
      if (this.matchesActiveWorkDir(payload.work_dir)) {
        this.applyAuthorEvent(payload);
      }
      return;
    }
    if (!payload || !payload.run_id) return;
    if (!this.matchesActiveWorkDir(payload.work_dir) && this.selectedRunId !== payload.run_id) return;
    const isEphemeral = payload.event?.type === "agent_progress";
    const run = this.runs.find((r) => r.run_id === payload.run_id);
    if (run) {
      if (payload.phase) run.phase = payload.phase;
      if (typeof payload.total_tokens === "number") run.total_tokens = payload.total_tokens;
      if (typeof payload.agent_calls === "number") run.agent_calls = payload.agent_calls;
      if (typeof payload.world_calls === "number") run.world_calls = payload.world_calls;
      if (typeof payload.findings_recorded === "number") run.findings_recorded = payload.findings_recorded;
      if (!isEphemeral) run.event_count = (run.event_count || 0) + 1;
      if (payload.event?.type === "artifact") {
        this.refreshSingleRun(payload.run_id);
      }
    }
    if (this.selectedRunId === payload.run_id) {
      if (run) this.selectedRun = run;
      if (payload.event) {
        const d = payload.event.data || {};
        const isTransientProgress = isEphemeral && d.tool_status !== "ok" && d.tool_status !== "error";
        if (isTransientProgress && d.task_id) {
          const prevIdx = this.events.findLastIndex(
            (e) => e.type === "agent_progress" && e.data?.task_id === d.task_id && e.data?.tool_status !== "ok" && e.data?.tool_status !== "error"
          );
          if (prevIdx >= 0) this.events[prevIdx] = payload.event;
          else this.events.push(payload.event);
        } else {
          this.events.push(payload.event);
        }
        if (!isEphemeral) {
          this.eventsTotal = Math.max(this.eventsTotal + 1, this.events.length);
        }
        if (this.events.length > 2000) this.evictOldestNonStructuralEvent();
      }
      if (this.isOpen() && this.activeTab === "runs") {
        this.renderRunDetail(true);
      }
    } else if (this.isOpen() && this.activeTab === "runs") {
      this.renderRunList();
    }
    this.onStateChange();
  }

  applyAuthorEvent(payload) {
    if (!this.authoring) return;
    const el = this.$("wfAuthorProgress");
    if (!el) return;
    const label = el.querySelector(".xs");
    if (!label) return;
    const ev = payload.event || {};
    const te = ev.tool_event || {};
    const tool = te.name || "";
    let text = "";
    if (ev.type === "tool_call_start" && tool) {
      text = `正在勘探/编写：${tool}`;
    } else if (ev.type === "tool_call_end" && tool) {
      const ms = typeof te.duration_ms === "number" ? `（${(te.duration_ms / 1000).toFixed(1)}s）` : "";
      text = te.error ? `${tool} 失败：${te.error}` : `完成 ${tool}${ms}`;
    } else if (ev.type === "progress") {
      text = "模型思考中…";
    }
    if (text) label.textContent = text;
  }

  async refreshSingleRun(runId) {
    try {
      const run = await this.api(`/v1/workflows/runs/${encodeURIComponent(runId)}${this.qs()}`);
      this.upsertRun(run);
      if (this.selectedRunId === runId) {
        this.selectedRun = run;
        if (this.isOpen() && this.activeTab === "runs") this.renderRunDetail(true);
      }
    } catch {
      // Ignore transient refresh errors during active runs
    }
  }

  applyRunFinished(run) {
    if (!run || !run.run_id) return;
    if (!this.matchesActiveWorkDir(run.work_dir) && this.selectedRunId !== run.run_id) return;
    this.upsertRun({ ...run, live: false });
    if (this.selectedRunId === run.run_id) {
      this.selectedRun = { ...run, live: false };
    }
    if (this.isOpen() && this.activeTab === "runs") this.renderRuns();
    this.syncTicker();
    this.onStateChange();
  }

  syncTicker() {
    const hasLive = this.runs.some(isRunActive);
    if (hasLive && !this.elapsedTimer) {
      this.elapsedTimer = setInterval(() => {
        document.querySelectorAll("[data-wf-elapsed-from]").forEach((el) => {
          const val = el.dataset.wfElapsedFrom;
          if (val) el.textContent = fmtElapsed(val);
        });
      }, 1000);
    } else if (!hasLive && this.elapsedTimer) {
      clearInterval(this.elapsedTimer);
      this.elapsedTimer = null;
    }
  }

  renderRail(container) {
    if (!container) return;
    const wfHTML = this.workflows.length
      ? this.workflows.map((w) => {
          const active = this.selectedName === w.name && this.isOpen() && this.activeTab === "scripts" ? "active" : "";
          const badge = w.valid === false
            ? '<span class="badge err">无效</span>'
            : `<span class="badge">${esc(w.source || "project")}</span>`;
          return `<div class="rail-item ${active}" data-rail-wf="${esc(w.name)}">
            <div class="rail-item-top">
              <span class="rail-item-title">⚡ ${esc(w.name)}</span>
              ${badge}
            </div>
            ${w.description ? `<div class="rail-item-sub">${esc(w.description)}</div>` : ""}
          </div>`;
        }).join("")
      : '<div class="muted xs" style="padding:6px 10px">当前工作区暂无 .dwf.js 工作流</div>';

    const recentRuns = this.runs.slice(0, 8);
    const runsHTML = recentRuns.length
      ? recentRuns.map((r) => {
          const active = this.selectedRunId === r.run_id && this.isOpen() && this.activeTab === "runs" ? "active" : "";
          const runDot = isRunActive(r) ? '<span class="dot run"></span>' : "";
          const dur = isRunActive(r)
            ? `<span data-wf-elapsed-from="${esc(r.started_at)}">${esc(fmtElapsed(r.started_at))}</span>`
            : esc(fmtDurationMs(r.duration_ms));
          return `<div class="rail-item ${active}" data-rail-run="${esc(r.run_id)}">
            <div class="rail-item-top">
              ${runDot}
              <span class="rail-item-title">${esc(r.name)}</span>
              <span class="badge ${outcomeBadgeClass(r.outcome)}">${esc(r.outcome)}</span>
            </div>
            <div class="rail-item-sub">${esc(r.short_id || r.run_id.slice(-6))}${dur ? ` · ${dur}` : ""}${r.total_tokens ? ` · ${fmtShortNum(r.total_tokens)} tok` : ""}</div>
          </div>`;
        }).join("")
      : '<div class="muted xs" style="padding:6px 10px">暂无运行记录</div>';

    container.innerHTML = `<div class="rail-toolbar wf-rail-toolbar">
        <button id="newWorkflowBtn" class="btn primary sm" type="button">+ AI 生成</button>
        <button id="refreshWorkflowsBtn" class="btn sm" type="button">↻ 刷新</button>
      </div>
      <div class="wf-rail-section-label">脚本 (${this.workflows.length})</div>
      <div class="wf-rail-group">${wfHTML}</div>
      <div class="wf-rail-section-label">最近运行 (${this.runs.length})</div>
      <div class="wf-rail-group">${runsHTML}</div>`;

    container.querySelector("#newWorkflowBtn")?.addEventListener("click", () => this.openAuthorModal());
    container.querySelector("#refreshWorkflowsBtn")?.addEventListener("click", () => this.refreshAll());
    container.querySelectorAll("[data-rail-wf]").forEach((el) => {
      el.addEventListener("click", () => this.selectWorkflow(el.dataset.railWf, true));
    });
    container.querySelectorAll("[data-rail-run]").forEach((el) => {
      el.addEventListener("click", () => this.selectRun(el.dataset.railRun, true));
    });
  }

  renderScripts() {
    this.renderScriptList();
    this.renderScriptDetail();
  }

  renderScriptList() {
    const list = this.$("wfScriptList");
    if (!list) return;
    const noticeHTML = this.scriptNotice
      ? `<div class="${this.scriptNoticeIsError ? "alert-bar" : "wf-status-ok"} xs">${esc(this.scriptNotice)}</div>`
      : "";
    if (!this.workflows.length) {
      list.innerHTML = noticeHTML + `<div class="ov-card">
        <div class="muted xs" style="margin-bottom:8px">未发现 <code>.dwf.js</code> 工作流脚本。</div>
        <button class="btn primary sm" type="button" id="wfEmptyAuthorBtn">+ AI 生成第一个工作流</button>
      </div>`;
      list.querySelector("#wfEmptyAuthorBtn")?.addEventListener("click", () => this.openAuthorModal());
      return;
    }
    list.innerHTML = noticeHTML + this.workflows.map((w) => {
      const selected = w.name === this.selectedName ? "active" : "";
      const valBadge = w.valid === false
        ? `<span class="badge err" title="${esc(w.validation_error || "校验失败")}">invalid</span>`
        : '<span class="badge ok">valid</span>';
      const srcBadge = `<span class="badge ${w.source === "global" ? "driver-agy" : ""}">${esc(w.source || "project")}</span>`;
      return `<div class="wf-card ${selected}" data-wf-select="${esc(w.name)}">
        <div class="wf-card-top">
          <span class="wf-card-title">⚡ ${esc(w.name)}</span>
          <div class="wf-card-badges">${srcBadge}${valBadge}</div>
        </div>
        ${w.description ? `<div class="muted xs wf-card-desc">${esc(w.description)}</div>` : ""}
      </div>`;
    }).join("");
  }

  renderScriptDetail() {
    const box = this.$("wfScriptDetail");
    if (!box) return;
    const d = this.scriptDetail;
    if (!d) {
      box.innerHTML = this.workflows.length
        ? '<div class="muted xs" style="padding:8px">选择一个脚本查看参数并运行。</div>'
        : "";
      return;
    }
    const args = normalizeHeaderArgs(d.header?.args);
    const argsHTML = args.length
      ? `<div class="wf-args-grid">${args.map((a) => {
          const val = this.argValues[a.name] ?? "";
          const reqBadge = a.required ? '<span class="badge err">required</span>' : "";
          const typeBadge = `<span class="badge">${esc(a.type)}</span>`;
          let inputHTML = "";
          if (a.enum && a.enum.length > 0) {
            inputHTML = `<select data-wf-arg="${esc(a.name)}">
              ${a.required ? "" : '<option value="">(default)</option>'}
              ${a.enum.map((ev) => `<option value="${esc(ev)}" ${String(val) === String(ev) ? "selected" : ""}>${esc(ev)}</option>`).join("")}
            </select>`;
          } else if (a.type === "boolean") {
            inputHTML = `<label class="switch-label xs"><input type="checkbox" data-wf-arg="${esc(a.name)}" ${val === "true" ? "checked" : ""}> ${esc(a.name)}</label>`;
          } else if (a.type === "number") {
            inputHTML = `<input type="number" data-wf-arg="${esc(a.name)}" value="${esc(val)}" placeholder="${a.default !== undefined ? esc(a.default) : "数值"}">`;
          } else {
            inputHTML = `<input type="text" data-wf-arg="${esc(a.name)}" value="${esc(val)}" placeholder="${a.default !== undefined ? esc(a.default) : esc(a.description || "")}">`;
          }
          return `<label class="field wf-arg-field">
            <span class="wf-arg-head"><b>${esc(a.name)}</b> ${typeBadge} ${reqBadge}</span>
            ${inputHTML}
            ${a.description ? `<span class="muted xs">${esc(a.description)}</span>` : ""}
          </label>`;
        }).join("")}</div>`
      : '<div class="muted xs">此工作流无声明参数。</div>';

    const models = this.getModels() || [];
    const modelOpts = '<option value="">默认模型</option>' +
      models.map((m) => `<option value="${esc(m.name)}" ${this.runOpts.model === m.name ? "selected" : ""}>${esc(m.name)}</option>`).join("");

    let valHTML = "";
    if (this.validationResult) {
      const ok = isValidationOK(this.validationResult);
      const errs = Array.isArray(this.validationResult.errors) ? this.validationResult.errors : [];
      const warns = Array.isArray(this.validationResult.warnings) ? this.validationResult.warnings : [];
      const note = this.validationResult.typecheckNote || "";
      if (!ok || errs.length) {
        valHTML = `<div class="alert-bar">${errs.map((er) => `<div>• ${esc(er)}</div>`).join("") || "脚本校验未通过"}</div>`;
      } else if (warns.length || note) {
        valHTML = `<div class="alert-bar stall">${warns.map((w) => `<div>• ${esc(w)}</div>`).join("")}${note ? `<div>${esc(note)}</div>` : ""}</div>`;
      }
    }

    const editorHTML = this.editorOpen
      ? `<div class="wf-editor-box">
          <div class="wf-editor-toolbar">
            <span class="muted xs">${esc(shortPath(d.path || d.name))}</span>
            <div class="wf-editor-actions">
              ${this.editorStatus ? `<span class="xs muted">${esc(this.editorStatus)}</span>` : ""}
              <button id="wfValidateBtn" class="btn sm" type="button">校验</button>
              <button id="wfSaveBtn" class="btn primary sm" type="button">保存</button>
            </div>
          </div>
          <textarea id="wfEditorTextarea" class="wf-editor-textarea" spellcheck="false">${esc(this.editorDraft)}</textarea>
        </div>`
      : "";

    box.innerHTML = `<div class="ov-card wf-runner-card">
      <div class="wf-card-top">
        <b>⚡ ${esc(d.name)}</b>
        <span class="badge ${d.source === "global" ? "driver-agy" : ""}">${esc(d.source || "project")}</span>
      </div>
      ${d.description ? `<div class="muted xs">${esc(d.description)}</div>` : ""}
      ${valHTML}
      ${this.retryNotice ? `<div class="wf-retry-notice xs"><span>${esc(this.retryNotice)}</span><button class="btn ghost xs" type="button" data-wf-dismiss-retry="1" title="关闭">×</button></div>` : ""}
      <div class="wf-section-title">参数</div>
      ${argsHTML}
      <div class="wf-section-title">运行选项</div>
      <div class="wf-opts-row">
        <label class="switch-label xs"><input id="wfOptDryRun" type="checkbox" ${this.runOpts.dry_run ? "checked" : ""}> Dry Run</label>
        <label class="field xs"><span>Model</span><select id="wfOptModel">${modelOpts}</select></label>
        <label class="field xs"><span>Concurrency</span><input id="wfOptConcurrency" type="number" min="1" max="32" value="${esc(this.runOpts.concurrency)}"></label>
        <label class="field xs"><span>Timeout (s)</span><input id="wfOptTimeout" type="number" min="0" placeholder="无限制" value="${esc(this.runOpts.timeout_seconds)}"></label>
      </div>
      <div class="wf-runner-actions">
        <button id="wfRunBtn" class="btn primary sm" type="button" ${this.runningSubmit ? "disabled" : ""}>${this.runningSubmit ? "启动中…" : "▶ 运行"}</button>
        <button id="wfScheduleBtn" class="btn sm" type="button">⏰ 设为定时</button>
        ${(d.source || "project") === "project" ? `<button id="wfPromoteBtn" class="btn sm" type="button" ${this.promoting ? "disabled" : ""}>${this.promoting ? "提升中…" : "⬆ 提升为全局"}</button>` : ""}
        <button id="wfDeleteScriptBtn" class="btn danger sm" type="button" ${this.deletingScript ? "disabled" : ""}>${this.deletingScript ? "删除中…" : "🗑 删除脚本"}</button>
        <button id="wfToggleEditorBtn" class="btn ghost sm" type="button">${this.editorOpen ? "收起脚本" : "查看/编辑脚本"}</button>
      </div>
      ${this.promoteStatus ? `<div class="${this.promoteIsError ? "alert-bar" : "wf-status-ok"} xs">${esc(this.promoteStatus)}</div>` : ""}
      ${editorHTML}
    </div>`;
  }

  renderRuns() {
    this.renderRunList();
    this.renderRunDetail(false);
  }

  renderRunList() {
    const list = this.$("wfRunList");
    if (!list) return;
    const noticeHTML = this.runsNotice
      ? `<div class="${this.runsNoticeIsError ? "alert-bar" : "wf-status-ok"} xs">${esc(this.runsNotice)}</div>`
      : "";
    const header = `<div class="wf-list-toolbar">
      <span class="muted xs">共 ${this.runs.length} 条记录</span>
      <div class="wf-list-actions">
        <button id="wfCleanRunsBtn" class="btn ghost xs" type="button" ${this.cleaningRuns ? "disabled" : ""}>${this.cleaningRuns ? "检查中…" : "🧹 清理旧记录"}</button>
        <button id="wfRefreshRunsBtn" class="btn ghost xs" type="button">↻ 刷新</button>
      </div>
    </div>` + noticeHTML;
    if (!this.runs.length) {
      list.innerHTML = header + '<div class="muted xs" style="padding:8px">暂无运行记录。在 Scripts 标签中运行一个工作流吧。</div>';
      return;
    }
    list.innerHTML = header + this.runs.slice(0, 30).map((r) => {
      const selected = r.run_id === this.selectedRunId ? "active" : "";
      const active = isRunActive(r);
      const shortId = r.short_id || r.run_id.slice(-6);
      const timerHTML = active
        ? `<span class="ov-elapsed" data-wf-elapsed-from="${esc(r.started_at)}">${esc(fmtElapsed(r.started_at))}</span>`
        : `<span class="muted xs">${esc(fmtDurationMs(r.duration_ms))}</span>`;
      const actionBtn = active
        ? `<button class="btn danger xs" type="button" data-wf-cancel-run="${esc(r.run_id)}">停止</button>`
        : `<button class="btn danger xs" type="button" data-wf-delete-run="${esc(r.run_id)}" data-wf-delete-short="${esc(shortId)}">🗑 删除</button>`;
      return `<div class="wf-card ${selected}" data-wf-run-id="${esc(r.run_id)}">
        <div class="wf-card-top">
          <span class="wf-card-title">${active ? '<span class="dot run"></span>' : ""}${esc(r.name)}</span>
          <div class="wf-card-badges">
            ${r.trigger_source ? `<span class="badge">${esc(r.trigger_source)}</span>` : ""}
            <span class="badge ${outcomeBadgeClass(r.outcome)}">${esc(r.outcome)}</span>
            ${actionBtn}
          </div>
        </div>
        <div class="wf-run-meta muted xs">
          <span>${esc(shortId)}</span>
          ${timerHTML}
          <span>${fmtShortNum(r.total_tokens)} tok</span>
          <span>${r.agent_calls || 0} agents</span>
          <span>${r.world_calls || 0} world</span>
          ${r.findings_recorded ? `<span>${r.findings_recorded} findings</span>` : ""}
        </div>
      </div>`;
    }).join("");
  }

  renderRunDetail(preserveScroll = false) {
    const det = this.$("wfRunDetail");
    if (!det) return;
    const r = this.selectedRun || this.runs.find((x) => x.run_id === this.selectedRunId);
    if (!r) {
      det.innerHTML = this.runs.length
        ? '<div class="muted xs" style="padding:8px">点击上方运行记录查看实时日志与产物。</div>'
        : "";
      return;
    }

    const timelineEl = det.querySelector(".wf-timeline");
    const wasNearBottom = timelineEl
      ? timelineEl.scrollHeight - timelineEl.scrollTop - timelineEl.clientHeight < 60
      : true;

    const active = isRunActive(r);
    const timerHTML = active
      ? `<span class="ov-elapsed" data-wf-elapsed-from="${esc(r.started_at)}">${esc(fmtElapsed(r.started_at))}</span>`
      : `<span>${esc(fmtDurationMs(r.duration_ms) || "-")}</span>`;

    const artifacts = Array.isArray(r.artifacts) ? r.artifacts : [];
    const artifactsHTML = artifacts.length
      ? `<div class="wf-artifacts-list">${artifacts.map((a) => {
          const isSel = this.artifactPath === a.path;
          return `<button type="button" class="btn xs ${isSel ? "primary" : ""}" data-wf-artifact="${esc(a.path)}" data-wf-artifact-kind="${esc(a.kind || "")}">
            ${a.kind === "json" ? "🧾" : "📄"} ${esc(a.title || a.path)}${a.primary ? " ★" : ""}
          </button>`;
        }).join("")}</div>`
      : '<div class="muted xs">暂无产物</div>';

    const artifactPreviewHTML = this.artifactPath
      ? `<div class="wf-artifact-viewer">
          <div class="wf-editor-toolbar">
            <span class="xs"><b>${esc(this.artifactPath)}</b></span>
            <div class="wf-editor-actions">
              <button id="wfArtifactExpandBtn" class="btn ghost xs" type="button">展开</button>
              <button id="wfArtifactCloseBtn" class="btn ghost xs" type="button">×</button>
            </div>
          </div>
          <div class="wf-artifact-body">${this.renderArtifactContentHTML()}</div>
        </div>`
      : "";

    const graph = buildStepGraph(this.events, r);
    const wf = this.workflows.find((w) => w.name === r.name);
    const req = r.request || null;
    const resumeArg = wf ? findResumeArg(wf.header, r) : null;
    const failedRun = !active && ["error", "timeout", "stalled", "cancelled"].includes(r.outcome);
    const retryBtns = !active && wf
      ? `<button class="btn sm" type="button" data-wf-retry="rerun" title="带上次的参数与运行选项重新启动">↻ 重跑</button>`
        + (resumeArg ? `<button class="btn primary sm" type="button" data-wf-retry="resume" title="${esc(resumeArg.name)}=${esc(resumeArg.value)}">⤿ 从 ${esc(resumeArg.value)} 续跑</button>` : "")
      : "";
    const argsChips = req && Object.keys(req.args || {}).length
      ? Object.entries(req.args).map(([k, v]) => {
          const sv = String(v ?? "");
          return `<span class="wf-arg-chip" title="${esc(k)}=${esc(sv)}"><b>${esc(k)}</b>=${esc(sv.length > 24 ? `${sv.slice(0, 24)}…` : sv)}</span>`;
        }).join("")
      : "";
    const failureHTML = failedRun
      ? `<div class="wf-failure-box">
          <div class="wf-failure-head">
            <b>${r.outcome === "cancelled" ? "运行已停止" : "运行失败"}</b>
            <div class="wf-editor-actions">
              ${graph.failed ? `<button class="btn ghost sm" type="button" data-wf-jump-step="1">定位失败步骤</button>` : ""}
              ${retryBtns}
            </div>
          </div>
          <div class="muted xs wf-failure-meta">
            ${r.phase ? `结束阶段 <code>${esc(r.phase)}</code>` : ""}
            ${graph.failed ? ` · 失败步骤 <b>${esc(graph.failed.label)}</b>${graph.failed.role ? `（${esc(graph.failed.role)}）` : ""}` : ""}
            · 已耗时 ${esc(fmtDurationMs(r.duration_ms) || "-")} · 已消耗 ${fmtShortNum(r.total_tokens)} tok
          </div>
          ${r.error ? `<pre class="wf-failure-err">${esc(r.error)}</pre>` : ""}
          ${wf && !req ? '<div class="muted xs">该运行未记录参数，重跑将按脚本默认值预填。</div>' : ""}
          ${!wf ? `<div class="muted xs">未找到脚本「${esc(r.name)}」，无法从这里重跑。</div>` : ""}
        </div>`
      : "";

    const evLine = (ev) => `<div class="wf-event-row">
          <span class="wf-ev-time muted">${esc(fmtTime(ev.ts))}</span>
          <span class="badge ${eventTypeBadgeClass(ev.type)}">${esc(ev.type || "log")}</span>
          <span class="wf-ev-msg">${esc(ev.message || (ev.data ? JSON.stringify(ev.data) : ""))}</span>
        </div>`;
    const eventsHTML = this.events.length
      ? this.events.map(evLine).join("")
      : '<div class="muted xs" style="padding:8px">暂无事件</div>';

    const stepsHTML = graph.groups.length
      ? `<div class="wf-steps">${graph.groups.map((g) => {
          const others = g.others.filter((ev) => ev.type !== "world_run_heartbeat" && ev.type !== "agent_heartbeat");
          const logsOpen = this.expandedPhaseLogs.has(g.key);
          const nodesHTML = g.agents.map((n) => {
            const open = this.expandedSteps.has(n.key) || n.key === this.focusedStep;
            const meta = [
              n.status === "running" && n.liveActivity ? n.liveActivity : "",
              n.endedAt ? fmtDurationMs(n.durationMs) : "",
              n.tokens ? `${fmtShortNum(n.tokens)} tok` : "",
              n.toolCalls ? `${n.toolCalls} tools` : "",
              n.llmTurns ? `${n.llmTurns} 轮` : "",
            ].filter(Boolean).join(" · ");
            return `<div class="wf-step-node ${n.status}${n.key === this.focusedStep ? " focused" : ""}" data-wf-step="${esc(n.key)}">
              <button class="wf-step-node-head" type="button" data-wf-step-toggle="${esc(n.key)}" title="${esc(n.key)}">
                <span class="wf-step-icon">${STEP_ICON[n.status]}</span>
                <span class="wf-step-label">${esc(n.label)}</span>
                ${n.role ? `<span class="badge">${esc(n.role)}</span>` : ""}
                <span class="muted xs wf-step-meta">${esc(meta)}</span>
              </button>
              ${open ? `<div class="wf-step-detail">
                ${n.error ? `<pre class="wf-failure-err">${esc(n.error)}</pre>` : ""}
                ${n.budget ? '<div class="alert-bar">token 预算耗尽</div>' : ""}
                <div class="muted xs">开始 ${esc(fmtTime(n.startedAt))}${n.endedAt ? ` · 结束 ${esc(fmtTime(n.endedAt))}` : ""}${n.schemaRetries ? ` · schema 重试 ${n.schemaRetries}` : ""}</div>
                ${n.events.length ? `<div class="wf-step-events">${n.events.slice(-40).map(evLine).join("")}</div>` : '<div class="muted xs">无明细事件</div>'}
              </div>` : ""}
            </div>`;
          }).join("");
          const othersHTML = others.length
            ? `<button class="btn ghost xs wf-step-others-toggle" type="button" data-wf-phase-logs="${esc(g.key)}">${logsOpen ? "▾" : "▸"} ${others.length} 条事件（world / log / artifact…）</button>`
              + (logsOpen ? `<div class="wf-step-events">${others.slice(0, 80).map(evLine).join("")}${others.length > 80 ? `<div class="muted xs">…还有 ${others.length - 80} 条，见原始时间线</div>` : ""}</div>` : "")
            : "";
          const gMeta = [
            g.agents.length ? `${g.agents.length} agent` : "",
            g.tokens ? `${fmtShortNum(g.tokens)} tok` : "",
            g.startedAt && g.endedAt ? fmtDurationMs(new Date(g.endedAt) - new Date(g.startedAt)) : "",
          ].filter(Boolean).join(" · ");
          return `<section class="wf-step-phase ${g.status}" data-wf-phase="${esc(g.name)}">
            <header class="wf-step-phase-head">
              <span class="wf-step-dot"></span><b>${esc(g.name)}</b>
              <span class="muted xs wf-step-meta">${esc(gMeta)}</span>
              <span class="badge wf-step-status-${g.status}">${STEP_STATUS_LABEL[g.status] || esc(g.status)}</span>
            </header>
            <div class="wf-step-body">${nodesHTML}${othersHTML}${!nodesHTML && !othersHTML ? '<div class="muted xs">无事件</div>' : ""}</div>
          </section>`;
        }).join("")}</div>`
      : '<div class="muted xs" style="padding:8px">暂无事件</div>';

    det.innerHTML = `<div class="ov-card wf-run-detail-card">
      <div class="wf-card-top">
        <b>${esc(r.name)} <span class="muted xs">#${esc(r.short_id || r.run_id.slice(-6))}</span></b>
        <div class="wf-card-badges">
          ${r.trigger_source ? `<span class="badge">${esc(r.trigger_source)}</span>` : ""}
          <span class="badge ${outcomeBadgeClass(r.outcome)}">${esc(r.outcome)}</span>
          ${failedRun ? "" : retryBtns}
        </div>
      </div>
      <div class="ov-stats wf-run-stats">
        <div class="ov-stat"><b class="wf-stat-val">${timerHTML}</b><span class="muted xs">耗时</span></div>
        <div class="ov-stat"><b>${fmtShortNum(r.total_tokens)}</b><span class="muted xs">Tokens</span></div>
        <div class="ov-stat"><b>${r.agent_calls || 0}</b><span class="muted xs">Agents</span></div>
        <div class="ov-stat"><b>${r.world_calls || 0}</b><span class="muted xs">World</span></div>
        ${r.findings_recorded ? `<div class="ov-stat"><b>${r.findings_recorded}</b><span class="muted xs">Findings</span></div>` : ""}
      </div>
      ${argsChips ? `<div class="wf-run-args"><span class="muted xs">参数</span>${argsChips}</div>` : ""}
      ${active && r.phase ? `<div class="muted xs">当前阶段：<code>${esc(r.phase)}</code></div>` : ""}
      ${failureHTML}
      <div class="wf-section-title">步骤</div>
      ${stepsHTML}
      <div class="wf-section-title">产物 (${artifacts.length})</div>
      ${artifactsHTML}
      ${artifactPreviewHTML}
      <button class="btn ghost xs" type="button" data-wf-toggle-raw="1">${this.showRawEvents ? "▾" : "▸"} 原始事件时间线 (${this.eventsTotal || this.events.length})</button>
      ${this.showRawEvents ? `<div class="wf-timeline">${eventsHTML}</div>` : ""}
    </div>`;

    const nextTimeline = det.querySelector(".wf-timeline");
    if (nextTimeline && (!preserveScroll || wasNearBottom)) {
      nextTimeline.scrollTop = nextTimeline.scrollHeight;
    }
  }
}
