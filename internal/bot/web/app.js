import { SwarmPaneController } from "/swarm.js";
import { WorkflowPaneController } from "/workflow.js";
import { FindingsPaneController } from "/findings.js";
import { renderMarkdown } from "/markdown.js";

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

const hashParams = new URLSearchParams(location.hash.replace(/^#/, ""));
if (hashParams.get("token")) {
  localStorage.setItem("deepai-deck-token", hashParams.get("token"));
  history.replaceState(null, "", location.pathname);
}
const getToken = () => localStorage.getItem("deepai-deck-token") || "";
const setToken = (t) => localStorage.setItem("deepai-deck-token", t);

const savedTheme = localStorage.getItem("deepai-deck-theme") || "dark";
document.documentElement.dataset.theme = savedTheme;

async function api(path, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  const tok = getToken();
  if (tok) headers["Authorization"] = "Bearer " + tok;
  if (opts.body && !(opts.body instanceof FormData) && !headers["Content-Type"]) {
    headers["Content-Type"] = "application/json";
  }
  const resp = await fetch(path, { ...opts, headers });
  if (resp.status === 401) {
    $("authModal").classList.remove("hidden");
    throw new Error("unauthorized");
  }
  if (resp.status === 204) return null;
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) throw new Error(data.error?.message || data.message || `HTTP ${resp.status}`);
  return data;
}

async function apiText(path, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  const tok = getToken();
  if (tok) headers["Authorization"] = "Bearer " + tok;
  const resp = await fetch(path, { ...opts, headers });
  if (resp.status === 401) {
    $("authModal").classList.remove("hidden");
    throw new Error("unauthorized");
  }
  const text = await resp.text();
  if (!resp.ok) throw new Error(text || `HTTP ${resp.status}`);
  return text;
}

const state = {
  info: null,
  workspaces: [],
  activeWorkspace: "",
  bots: [],
  currentBot: localStorage.getItem("deepai-deck-bot") || "default",
  sessions: [],
  swarms: [],
  swarmConfig: null,
  schedules: [],
  activeSession: null,
  activeTurnRunning: false,
  streamingEl: null,
  streamingText: "",
  toolCards: new Map(),
  turnStartedAt: 0,
  turnToolCount: 0,
  turnPhaseText: "",
  statusTimer: null,
  replayTurnID: "",
  replayMaxSeq: 0,
  subscribeSince: null,
  pendingAttachments: [],
  swarmMode: false,
  ws: null,
  wsSubscribed: null,
  wsGlobalSubscribed: false,
  lastSeq: 0,
};

const swarmPane = new SwarmPaneController(api);
const workflowPane = new WorkflowPaneController(api, {
  apiText,
  getWorkDir: () => state.activeWorkspace || state.activeSession?.work_dir || state.workspaces[0] || "",
  getModels: () => state.info?.models || [],
  onSchedule: (name, promptText) => {
    $("schName").value = `Workflow: ${name}`;
    $("schPrompt").value = promptText;
    $("schType").value = "cron";
    $("schExpr").value = "0 9 * * *";
    $("scheduleModal").classList.remove("hidden");
  },
  onShow: () => {
    swarmPane.hide();
    findingsPane.hide();
  },
  onStateChange: () => updateWorkflowIndicators(),
});
const findingsPane = new FindingsPaneController(api, {
  getWorkDir: () => state.activeWorkspace || state.activeSession?.work_dir || state.workspaces[0] || "",
  getActiveSession: () => state.activeSession,
  onOpenSwarm: async (sessionID, swarmID) => {
    findingsPane.hide();
    workflowPane.hide();
    if (sessionID) await openSession(sessionID);
    await swarmPane.load(swarmID, true);
  },
  onShow: () => {
    swarmPane.hide();
    workflowPane.hide();
  },
  onStateChange: () => updateFindingsIndicators(),
});

function updateFindingsIndicators() {
  const dir = state.activeWorkspace || "";
  const count = findingsPane.openCountForDir(dir);
  const total = findingsPane.openCountForDir("");
  const wsBadge = $("wsFindingsBadge");
  const wsCount = $("wsFindingsCount");
  if (wsBadge && wsCount) {
    wsCount.textContent = String(count);
    wsBadge.classList.toggle("hidden", findingsPane.disabled || count === 0);
  }
  const hdrBadge = $("headerFindingsBadge");
  if (hdrBadge) {
    hdrBadge.textContent = String(total);
    hdrBadge.classList.toggle("hidden", findingsPane.disabled || total === 0);
  }
}

function updateWorkflowIndicators() {
  const activeCount = workflowPane.activeRunCount();
  const badge = $("wfCountBadge");
  if (badge) {
    badge.textContent = String(activeCount);
    badge.classList.toggle("hidden", activeCount === 0);
  }
  const dot = $("headerWfDot");
  if (dot) {
    dot.classList.toggle("hidden", activeCount === 0);
    dot.classList.toggle("run", activeCount > 0);
  }
  workflowPane.renderRail($("railWorkflows"));
}

// Streaming deltas arrive far faster than paint; re-parsing the whole reply on
// every delta is O(n²). Coalesce to one markdown render per animation frame and
// only auto-scroll when the reader is already near the bottom.
let pendingStream = null;

function flushStreamRender() {
  const p = pendingStream;
  pendingStream = null;
  if (!p) return;
  const log = $("chatLog");
  const nearBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 80;
  const body = p.el.querySelector(".msg-body");
  if (body) body.innerHTML = renderMarkdown(p.text);
  if (nearBottom) log.scrollTop = log.scrollHeight;
}

function scheduleStreamRender(el, text) {
  if (pendingStream && pendingStream.el !== el) flushStreamRender();
  const idle = !pendingStream;
  pendingStream = { el, text };
  if (idle) requestAnimationFrame(flushStreamRender);
}

function appendMessageEl(role, content, meta = {}) {
  const hero = $("chatLog").querySelector(".empty-hero");
  if (hero) hero.remove();
  const raw = String(content ?? "");
  const isWake = meta.source === "swarm" || /^<swarm_(wakeup|monitor|error)\b/.test(raw.trim());
  const row = document.createElement("div");
  if (isWake) {
    row.className = "msg-row swarm-wake";
    const summaryLabel = raw.includes("<swarm_error")
      ? "⚠️ Swarm 成员报错通知（展开详情）"
      : raw.includes("<swarm_monitor")
        ? "⏱ Swarm 停滞监控提醒（展开详情）"
        : "🐝 Swarm 唤醒协调器（展开详情）";
    row.innerHTML = `<details class="tool-card swarm-wake-card"><summary>${esc(summaryLabel)}</summary><pre>${esc(raw)}</pre></details>`;
    $("chatLog").appendChild(row);
    $("chatLog").scrollTop = $("chatLog").scrollHeight;
    return row;
  }
  row.className = "msg-row " + role;
  const label = role === "human" ? "你" : "DeepAI";
  const pinBtn = role === "ai"
    ? `<button type="button" class="btn ghost xs msg-pin-btn" title="记入项目问题池">📌</button>`
    : "";
  row.innerHTML = `<div class="msg-role"><span>${esc(label)}</span>${pinBtn}</div>
    <div class="msg-bubble"><div class="msg-body">${renderMarkdown(raw)}</div></div>`;
  if (role === "ai") {
    row.querySelector(".msg-pin-btn")?.addEventListener("click", () => {
      const snippet = (row.querySelector(".msg-body")?.innerText || raw || "").trim();
      findingsPane.openAddModal({
        note: snippet,
        workDir: state.activeSession?.work_dir || state.activeWorkspace || state.workspaces[0] || "",
        sessionId: state.activeSession?.id || "",
      });
    });
  }
  $("chatLog").appendChild(row);
  $("chatLog").scrollTop = $("chatLog").scrollHeight;
  return row;
}

function summarizeToolArgs(args) {
  if (!args || typeof args !== "object") return "";
  for (const k of ["command", "path", "pattern", "action", "name", "title", "text"]) {
    const v = args[k];
    if (typeof v === "string" && v.trim()) {
      const flat = v.replace(/\s+/g, " ").trim();
      return flat.length > 64 ? flat.slice(0, 64) + "…" : flat;
    }
  }
  return "";
}

function appendAlertBanner(text) {
  const hero = $("chatLog").querySelector(".empty-hero");
  if (hero) hero.remove();
  const el = document.createElement("div");
  el.className = "alert-bar";
  el.style.maxWidth = "820px";
  el.style.width = "100%";
  el.style.margin = "0 auto";
  el.textContent = text;
  $("chatLog").appendChild(el);
  $("chatLog").scrollTop = $("chatLog").scrollHeight;
}

function upsertToolCard(tool, fallbackStatus) {
  const id = tool.id || "";
  const name = tool.name || tool.tool_name || "tool";
  const status = tool.status || fallbackStatus || "";
  const argInline = summarizeToolArgs(tool.arguments);
  const dur = tool.duration_ms ? `${(tool.duration_ms / 1000).toFixed(tool.duration_ms < 1000 ? 2 : 1)}s` : "";
  const dot = status === "failed" ? "bad" : status === "running" ? "run" : "ok";
  const bodyParts = [];
  if (tool.arguments && Object.keys(tool.arguments).length) {
    bodyParts.push(JSON.stringify(tool.arguments, null, 2));
  }
  const output = tool.result_preview || tool.result || tool.content || tool.error || "";
  if (output) bodyParts.push(typeof output === "string" ? output : JSON.stringify(output, null, 2));

  let card = id ? state.toolCards.get(id) : null;
  if (!card) {
    const hero = $("chatLog").querySelector(".empty-hero");
    if (hero) hero.remove();
    card = document.createElement("details");
    card.dataset.toolName = name;
    if (id) state.toolCards.set(id, card);
    $("chatLog").appendChild(card);
  }
  card.className = "tool-card" + (status === "running" ? " running" : "");
  card.innerHTML = `<summary>
      <span class="dot ${dot}"></span>
      <b>${esc(name)}</b>
      ${argInline ? `<span class="tool-arg-inline">${esc(argInline)}</span>` : ""}
      <span class="muted xs">${esc(status)}</span>
      ${dur ? `<span class="tool-dur muted xs">${esc(dur)}</span>` : ""}
    </summary>
    <pre>${esc(bodyParts.join("\n---\n"))}</pre>`;
  $("chatLog").scrollTop = $("chatLog").scrollHeight;
  return card;
}

function appendToolCard(name, argsText, resultText, status) {
  return upsertToolCard({ name, status, result_preview: resultText || argsText || "" }, status);
}

function formatElapsed(ms) {
  const sec = Math.max(0, Math.floor(ms / 1000));
  const m = Math.floor(sec / 60);
  const s = sec % 60;
  return m > 0 ? `${m}m ${String(s).padStart(2, "0")}s` : `${s}s`;
}

function updateStatusBar() {
  const bar = $("turnStatusBar");
  const textEl = $("turnStatusText");
  const metaEl = $("turnStatusMeta");
  const openBtn = $("turnSwarmOpenBtn");
  const hasSwarm = Boolean(state.activeSession?.swarm_id && swarmPane.snapshot?.id === state.activeSession.swarm_id);
  const sw = hasSwarm ? swarmPane.workingSummary() : { status: "idle", working: 0, waiting: 0, errors: 0, activeText: "", errorText: "" };

  bar.classList.remove("warn");
  if (state.activeTurnRunning) {
    bar.classList.remove("hidden");
    textEl.textContent = state.turnPhaseText || "正在处理…";
    const metaParts = [];
    if (state.turnStartedAt) metaParts.push(formatElapsed(Date.now() - state.turnStartedAt));
    if (state.turnToolCount > 0) metaParts.push(`${state.turnToolCount} 工具`);
    if (sw.working > 0) metaParts.push(`${sw.working} 运行中`);
    if (sw.errors > 0) metaParts.push(`${sw.errors} 报错`);
    metaEl.textContent = metaParts.join(" · ");
    openBtn.classList.toggle("hidden", !hasSwarm);
    return;
  }
  if (sw.working > 0) {
    bar.classList.remove("hidden");
    textEl.textContent = `🐝 Swarm 执行中：${sw.activeText || (sw.working + " 个成员")}`;
    metaEl.textContent = `${sw.working} working · ${sw.waiting} idle${sw.errors > 0 ? ` · ${sw.errors} error` : ""}`;
    openBtn.classList.remove("hidden");
    return;
  }
  if (sw.errors > 0 && sw.status === "active") {
    bar.classList.remove("hidden");
    bar.classList.add("warn");
    textEl.textContent = `⚠️ Swarm 有 ${sw.errors} 个成员报错：${sw.errorText}`;
    metaEl.textContent = `${sw.errors} error`;
    openBtn.classList.remove("hidden");
    return;
  }
  bar.classList.add("hidden");
  openBtn.classList.add("hidden");
}

function startTurnProgress(phaseText) {
  if (!state.turnStartedAt) state.turnStartedAt = Date.now();
  if (phaseText) state.turnPhaseText = phaseText;
  if (!state.statusTimer) {
    state.statusTimer = setInterval(updateStatusBar, 1000);
  }
  updateStatusBar();
}

function stopTurnProgress() {
  state.turnStartedAt = 0;
  state.turnToolCount = 0;
  state.turnPhaseText = "";
  if (state.statusTimer) {
    clearInterval(state.statusTimer);
    state.statusTimer = null;
  }
  updateStatusBar();
}

function setRunningUI(running) {
  state.activeTurnRunning = running;
  $("steerBtn").classList.toggle("hidden", !running);
  $("queueBtn").classList.toggle("hidden", !running);
  $("stopBtn").classList.toggle("hidden", !running);
  $("sendBtn").classList.toggle("hidden", running);
  if (running) startTurnProgress(state.turnPhaseText || "正在发送…");
  else stopTurnProgress();
}

function setSwarmMode(on) {
  state.swarmMode = Boolean(on);
  const btn = $("swarmModeBtn");
  btn.classList.toggle("active", state.swarmMode);
  btn.textContent = state.swarmMode ? "🐝 Swarm 已开启" : "🐝 /swarm";
  $("composerInput").placeholder = state.swarmMode
    ? "描述要并行协作的任务，自动附加 /swarm 协调指令…（Enter 发送）"
    : "输入消息…（Enter 发送，Shift+Enter 换行）";
  if (state.swarmMode) {
    if (state.swarmConfig?.coordinator_model) {
      const mSel = $("modelSelect");
      if ([...mSel.options].some((o) => o.value === state.swarmConfig.coordinator_model)) {
        mSel.value = state.swarmConfig.coordinator_model;
      }
    }
    swarmPane.show();
    workflowPane.hide();
    findingsPane.hide();
    if (state.activeSession?.swarm_id) swarmPane.load(state.activeSession.swarm_id, true);
    else swarmPane.renderEmpty();
  }
}

function renderQueue(queue = []) {
  const strip = $("queueStrip");
  if (!queue.length) {
    strip.classList.add("hidden");
    strip.innerHTML = "";
    return;
  }
  strip.classList.remove("hidden");
  strip.innerHTML = queue.map((q) => `<span class="queue-chip">⏳ ${esc(q.content.slice(0, 48))} <button class="btn ghost xs" data-rm-q="${esc(q.id)}">×</button></span>`).join("");
  strip.querySelectorAll("[data-rm-q]").forEach((b) => {
    b.addEventListener("click", async () => {
      if (!state.activeSession) return;
      await api(`/v1/sessions/${encodeURIComponent(state.activeSession.id)}/queue/${encodeURIComponent(b.dataset.rmQ)}`, { method: "DELETE" });
    });
  });
}

function renderAttachments() {
  const el = $("attachmentChips");
  if (!state.pendingAttachments.length) {
    el.classList.add("hidden");
    el.innerHTML = "";
    return;
  }
  el.classList.remove("hidden");
  el.innerHTML = state.pendingAttachments.map((a, i) => `<span class="queue-chip">📎 ${esc(a.name)} <button class="btn ghost xs" data-rm-att="${i}">×</button></span>`).join("");
  el.querySelectorAll("[data-rm-att]").forEach((b) => {
    b.addEventListener("click", () => {
      state.pendingAttachments.splice(Number(b.dataset.rmAtt), 1);
      renderAttachments();
    });
  });
}

function renderRailChats() {
  const box = $("railChats");
  if (!state.sessions.length) {
    box.innerHTML = '<div class="muted xs" style="padding:10px">暂无对话</div>';
    return;
  }
  box.innerHTML = state.sessions.map((s) => {
    const active = state.activeSession?.id === s.id ? "active" : "";
    const wdShort = s.work_dir ? s.work_dir.split("/").filter(Boolean).pop() : "";
    const swarmBadge = s.swarm_id ? '<span class="badge warn">🐝</span>' : "";
    const runDot = s.status === "running" ? '<span class="dot run"></span>' : "";
    return `<div class="rail-item ${active}" data-sid="${esc(s.id)}">
      <div class="rail-item-top">${runDot}<span class="rail-item-title">${esc(s.title || "未命名对话")}</span>${swarmBadge}</div>
      <div class="rail-item-sub">${esc(wdShort)} · ${s.msg_count || 0} 条</div>
    </div>`;
  }).join("");
  box.querySelectorAll("[data-sid]").forEach((el) => {
    el.addEventListener("click", () => openSession(el.dataset.sid));
  });
}

function renderRailSwarms() {
  const box = $("railSwarms");
  const badge = $("swarmCountBadge");
  const activeCount = state.swarms.filter((sw) => sw.status === "active").length;
  badge.textContent = String(activeCount);
  badge.classList.toggle("hidden", activeCount === 0);
  if (!state.swarms.length) {
    box.innerHTML = '<div class="muted xs" style="padding:10px">暂无蜂群</div>';
    return;
  }
  box.innerHTML = state.swarms.map((sw) => `<div class="rail-item" data-swarm-id="${esc(sw.id)}" data-coord="${esc(sw.coordinator_session_id)}">
    <div class="rail-item-top">
      <span class="rail-item-title">🐝 ${esc(sw.title || sw.id)}</span>
      <span class="badge ${sw.status === "completed" ? "ok" : "warn"}">${esc(sw.status)}</span>
    </div>
    <div class="rail-item-sub">#${sw.head_seq} · ${sw.working} run · ${sw.waiting} idle${sw.errors > 0 ? ` · <span style="color:var(--err)">${sw.errors} err</span>` : ""}</div>
  </div>`).join("");
  box.querySelectorAll("[data-swarm-id]").forEach((el) => {
    el.addEventListener("click", async () => {
      if (el.dataset.coord) await openSession(el.dataset.coord);
      workflowPane.hide();
      await swarmPane.load(el.dataset.swarmId, true);
    });
  });
}

function renderRailSchedules() {
  const box = $("scheduleItems");
  if (!state.schedules.length) {
    box.innerHTML = '<div class="muted xs" style="padding:10px">暂无定时任务</div>';
    return;
  }
  box.innerHTML = state.schedules.map((sch) => `<div class="rail-item">
    <div class="rail-item-top">
      <span class="rail-item-title">${esc(sch.name)}</span>
      <span class="badge ${sch.state === "active" ? "ok" : ""}">${esc(sch.state)}</span>
    </div>
    <div class="rail-item-sub">${esc(sch.trigger?.type || "")} · <button class="btn ghost xs" data-run-sch="${esc(sch.id)}">立即运行</button></div>
  </div>`).join("");
  box.querySelectorAll("[data-run-sch]").forEach((b) => {
    b.addEventListener("click", async (e) => {
      e.stopPropagation();
      await api(`/v1/schedules/${encodeURIComponent(b.dataset.runSch)}/run`, { method: "POST" });
      await refreshSchedules();
    });
  });
}

async function refreshBootstrap() {
  const [info, wsData, botsData] = await Promise.all([
    api("/v1/info"),
    api("/v1/workspaces"),
    api("/v1/bots"),
  ]);
  state.info = info;
  state.workspaces = wsData.workspaces || [];
  if (!state.activeWorkspace) state.activeWorkspace = "";

  const wsSel = $("workspaceSelect");
  wsSel.innerHTML = '<option value="">全部工作区</option>' + state.workspaces.map((d) => {
    const short = d.split("/").filter(Boolean).pop() || d;
    return `<option value="${esc(d)}">📁 ${esc(short)}</option>`;
  }).join("");
  wsSel.value = state.activeWorkspace;

  const botSel = $("botSelect");
  state.bots = botsData.bots || [];
  botSel.innerHTML = state.bots.map((b) => `<option value="${esc(b.id)}">${esc(b.name || b.id)}</option>`).join("");
  if (state.bots.some((b) => b.id === state.currentBot)) botSel.value = state.currentBot;

  const mSel = $("modelSelect");
  mSel.innerHTML = (info.models || []).map((m) => `<option value="${esc(m.name)}">${esc(m.name)}</option>`).join("");
  if (info.default_model) mSel.value = info.default_model;

  await Promise.all([refreshSessions(), refreshSwarms(), refreshSchedules(), refreshSwarmConfig(), findingsPane.refreshProjects()]);
}

async function refreshSwarmConfig() {
  try {
    const data = await api("/v1/swarms/config");
    state.swarmConfig = data.config || {};
    swarmPane.defaultConfig = state.swarmConfig;
    return data;
  } catch {
    return null;
  }
}

async function openSwarmConfigModal() {
  const data = (await refreshSwarmConfig()) || {
    config: state.swarmConfig || {},
    native_models: (state.info?.models || []).map((m) => m.name),
    cli_drivers: state.info?.swarm_drivers || ["deepai"],
  };
  const cfg = data.config || {};
  const models = data.native_models || [];
  const drivers = data.cli_drivers || ["deepai"];
  const allDrivers = [...new Set(["", ...drivers, cfg.coding?.driver || "", cfg.review?.driver || ""])];

  $("cfgCoordModel").innerHTML = '<option value="">跟随会话所选模型</option>' +
    models.map((m) => `<option value="${esc(m)}">${esc(m)}</option>`).join("");
  $("cfgCoordModel").value = cfg.coordinator_model || "";

  $("nativeModelList").innerHTML = models.map((m) => `<option value="${esc(m)}"></option>`).join("");

  const drvOpts = allDrivers.map((d) => `<option value="${esc(d)}">${d ? esc(d) : "未指定（由协调器决定）"}</option>`).join("");
  $("cfgCodingDriver").innerHTML = drvOpts;
  $("cfgReviewDriver").innerHTML = drvOpts;
  $("cfgCodingDriver").value = cfg.coding?.driver || "";
  $("cfgCodingModel").value = cfg.coding?.model || "";
  $("cfgCodingWs").value = cfg.coding?.workspace || "";
  $("cfgReviewDriver").value = cfg.review?.driver || "";
  $("cfgReviewModel").value = cfg.review?.model || "";
  $("swarmConfigModal").classList.remove("hidden");
}

async function refreshSessions() {
  const q = state.activeWorkspace ? `?work_dir=${encodeURIComponent(state.activeWorkspace)}` : "";
  const data = await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions${q}`);
  state.sessions = data.sessions || [];
  renderRailChats();
}

async function refreshSwarms() {
  const data = await api("/v1/swarms");
  state.swarms = data.swarms || [];
  renderRailSwarms();
}

async function refreshSchedules() {
  try {
    const data = await api("/v1/schedules");
    state.schedules = data.schedules || [];
    renderRailSchedules();
  } catch {
    state.schedules = [];
  }
}

async function openSession(id) {
  const data = await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions/${encodeURIComponent(id)}`);
  state.activeSession = data.session;
  state.lastSeq = data.session.last_seq || 0;
  state.streamingEl = null;
  state.streamingText = "";
  state.toolCards.clear();

  $("sessionTitle").textContent = data.session.title || "未命名对话";
  $("sessionMeta").textContent = data.session.work_dir || "";
  if (data.session.model) $("modelSelect").value = data.session.model;
  renderQueue(data.session.queue || []);

  const log = $("chatLog");
  log.innerHTML = "";
  const msgs = data.messages || [];
  if (!msgs.length) {
    log.innerHTML = '<div class="empty-hero"><div class="hero-mark">◈</div><h2>准备就绪</h2><p class="muted xs">输入消息开始对话，或启用 <b>🐝 /swarm</b> 并行编排。</p></div>';
  } else {
    for (const m of msgs) {
      if (m.role === "human" || (m.role === "ai" && m.content)) {
        appendMessageEl(m.role, m.content, m.metadata || {});
      }
      if (m.role === "tool" && m.tool_result) {
        appendToolCard(m.tool_result.tool_name, "", m.tool_result.content || m.tool_result.error, m.tool_result.status);
      }
    }
  }

  const running = data.session.status === "running";
  if (running) {
    state.replayTurnID = data.session.turn_id || "";
    state.replayMaxSeq = data.session.last_seq || 0;
    // 回放缓冲里旧回合可能已被消出，从 0 回放会触发 gap → 重载死循环；只回放当前回合
    state.subscribeSince = data.session.turn_seq > 1 ? data.session.turn_seq - 1 : 0;
    state.turnPhaseText = "正在同步运行状态…";
    state.turnStartedAt = Date.now();
    state.turnToolCount = 0;
    setRunningUI(true);
    renderRailChats();
    subscribeWS(id, true);
  } else {
    state.replayTurnID = "";
    state.replayMaxSeq = 0;
    state.subscribeSince = state.lastSeq;
    setRunningUI(false);
    renderRailChats();
    subscribeWS(id, false);
  }

  const swID = data.session.swarm_id;
  $("headerSwarmDot").classList.toggle("hidden", !swID);
  if (swID) {
    workflowPane.hide();
    await swarmPane.load(swID, true);
  } else {
    swarmPane.snapshot = null;
    swarmPane.renderEmpty();
  }
}

async function createSession() {
  const body = { model: $("modelSelect").value || undefined };
  if (state.activeWorkspace) body.work_dir = state.activeWorkspace;
  const info = await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions`, {
    method: "POST",
    body: JSON.stringify(body),
  });
  await refreshSessions();
  await openSession(info.id);
  return info;
}

async function sendMessage(mode = "reject") {
  let content = $("composerInput").value.trim();
  if (!content && !state.pendingAttachments.length) return;
  if (!state.activeSession) {
    await createSession();
  }
  if (state.swarmMode && !content.startsWith("/swarm")) {
    content = "/swarm " + content;
  }
  const attIDs = state.pendingAttachments.map((a) => a.id);
  $("composerInput").value = "";
  $("composerInput").style.height = "auto";
  state.pendingAttachments = [];
  renderAttachments();
  if (mode === "reject") {
    appendMessageEl("human", content);
    state.replayTurnID = "";
    state.replayMaxSeq = 0;
    state.turnStartedAt = Date.now();
    state.turnToolCount = 0;
    state.turnPhaseText = content.toLowerCase().startsWith("/swarm") ? "正在初始化蜂群协调器…" : "正在思考…";
    setRunningUI(true);
  }
  try {
    await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions/${encodeURIComponent(state.activeSession.id)}/messages`, {
      method: "POST",
      body: JSON.stringify({ content, model: $("modelSelect").value || undefined, mode, attachment_ids: attIDs }),
    });
  } catch (err) {
    if (mode === "reject") setRunningUI(false);
    appendMessageEl("ai", "发送失败：" + err.message);
  }
}

// ---- 完成通知：页内 toast；窗口不在前台时追加系统通知 + 标题角标 ----
const toasts = new Map();
const notifiedSwarms = new Set();
let unreadCount = 0;
const baseTitle = document.title;
const flatten = (s, max) => {
  const t = String(s || "").replace(/\s+/g, " ").trim();
  return t.length > max ? t.slice(0, max) + "…" : t;
};

function notify({ kind = "ok", title, body = "", key = "", onclick = null }) {
  if (key && toasts.has(key)) {
    clearTimeout(toasts.get(key).timer);
    toasts.get(key).el.remove();
    toasts.delete(key);
  }
  const el = document.createElement("div");
  el.className = `toast toast-${kind}`;
  el.innerHTML = `<div class="toast-title">${esc(title)}</div>${body ? `<div class="toast-body">${esc(body)}</div>` : ""}<button class="toast-close" type="button" aria-label="关闭">×</button>`;
  const dismiss = () => {
    clearTimeout(timer);
    el.remove();
    if (key) toasts.delete(key);
  };
  const timer = setTimeout(dismiss, kind === "err" ? 12000 : 8000);
  if (key) toasts.set(key, { el, timer });
  el.querySelector(".toast-close").addEventListener("click", (ev) => { ev.stopPropagation(); dismiss(); });
  el.addEventListener("click", () => { dismiss(); if (onclick) onclick(); });
  $("toastStack").appendChild(el);

  if (!pageInBackground()) return;
  unreadCount++;
  document.title = `(${unreadCount}) ${baseTitle}`;
  if (!("Notification" in window) || Notification.permission !== "granted") return;
  try {
    const n = new Notification(title, { body, tag: key || undefined, requireInteraction: kind === "err" });
    n.onclick = () => { window.focus(); n.close(); if (onclick) onclick(); };
  } catch {}
}

// 被其它窗口遮住时 hidden 仍为 false，所以用 hasFocus 判断“不在前台”
const pageInBackground = () => document.hidden || !document.hasFocus();

// daemon 系统通知（浏览器可全关）；点击切换，长按/右键不再区分
const daemonNotify = { enabled: false, loaded: false };

function syncNotifyBtn() {
  const btn = $("notifyToggleBtn");
  if (!btn) return;
  const st = "Notification" in window ? Notification.permission : "unsupported";
  const browser = st === "granted" ? "浏览器通知已开启" : st === "denied" ? "浏览器通知已被拒绝" : "浏览器通知待授权";
  const server = daemonNotify.loaded
    ? (daemonNotify.enabled ? "daemon 系统通知已开启" : "daemon 系统通知已关闭")
    : "daemon 系统通知不可用（--ephemeral）";
  btn.textContent = daemonNotify.enabled ? "🔔" : st === "granted" ? "🔔" : "🔕";
  btn.classList.toggle("active", daemonNotify.enabled || st === "granted");
  btn.title = `${server} · ${browser}。点击切换 daemon 系统通知并授权浏览器通知`;
}

async function refreshDaemonNotify() {
  try {
    const d = await api("/v1/notify");
    daemonNotify.enabled = !!d.enabled;
    daemonNotify.loaded = true;
  } catch {
    daemonNotify.loaded = false;
  }
  syncNotifyBtn();
}

async function toggleNotify() {
  await requestNotifyPermission();
  if (!daemonNotify.loaded) { syncNotifyBtn(); return; }
  const next = !daemonNotify.enabled;
  try {
    const d = await api("/v1/notify", { method: "PUT", body: JSON.stringify({ enabled: next }) });
    daemonNotify.enabled = !!d.enabled;
  } catch (err) {
    alert("切换系统通知失败: " + err.message);
  }
  syncNotifyBtn();
}

async function requestNotifyPermission() {
  if (!("Notification" in window) || Notification.permission !== "default") { syncNotifyBtn(); return; }
  try { await Notification.requestPermission(); } catch {}
  syncNotifyBtn();
}

const resetUnread = () => {
  unreadCount = 0;
  document.title = baseTitle;
};
document.addEventListener("visibilitychange", () => { if (!document.hidden) resetUnread(); });
window.addEventListener("focus", resetUnread);
for (const ev of ["pointerdown", "keydown"]) {
  document.addEventListener(ev, () => {
    if ("Notification" in window && Notification.permission === "default") requestNotifyPermission();
  }, { capture: true });
}
syncNotifyBtn();

const TURN_END_LABEL = { completed: "对话完成", failed: "对话失败", timed_out: "对话超时", cancelled: "对话已取消" };
const RUN_END_LABEL = { completed: "定时任务完成", failed: "定时任务失败", timed_out: "定时任务超时", cancelled: "定时任务已取消" };
const WF_END_LABEL = { ok: "工作流完成", error: "工作流失败", timeout: "工作流超时", stalled: "工作流停滞", memory: "工作流内存超限", cancelled: "工作流已取消" };
const endKind = (st, okVal = "completed", warnVal = "cancelled") => (st === okVal ? "ok" : st === warnVal ? "warn" : "err");

function notifyTurnEnd(e) {
  const sess = e.session_id === state.activeSession?.id
    ? state.activeSession
    : state.sessions.find((s) => s.id === e.session_id);
  const isCoord = state.swarms.some((sw) => sw.coordinator_session_id === e.session_id);
  if (sess?.swarm_id || isCoord) return;
  if (!pageInBackground() && sess && sess === state.activeSession) return;
  const st = e.turn?.status || "completed";
  notify({
    kind: endKind(st),
    title: `${TURN_END_LABEL[st] || "对话结束"}：${sess?.title || "未命名对话"}`,
    body: flatten(e.turn?.error || e.turn?.final_output, 160),
    key: `turn:${e.turn_id || `${e.session_id}:${e.seq}`}`,
    onclick: () => openSession(e.session_id),
  });
}

function notifyScheduleRun(e) {
  const run = e.run || {};
  if (!RUN_END_LABEL[run.status]) return;
  const sch = state.schedules.find((s) => s.id === run.schedule_id);
  notify({
    kind: endKind(run.status),
    title: `${RUN_END_LABEL[run.status]}：${sch?.name || run.schedule_id}`,
    body: flatten(run.error || run.output, 160),
    key: run.turn_id ? `turn:${run.turn_id}` : `run:${run.id}`,
    onclick: () => { selectRailTab("schedules"); if (run.session_id) openSession(run.session_id); },
  });
}

function notifyWorkflowRun(wf) {
  if (!wf?.run_id || !WF_END_LABEL[wf.outcome]) return;
  if (!pageInBackground() && workflowPane.isOpen() && workflowPane.activeTab === "runs") return;
  notify({
    kind: endKind(wf.outcome, "ok"),
    title: `${WF_END_LABEL[wf.outcome]}：${wf.name || wf.short_id || wf.run_id}`,
    body: flatten(wf.error, 160),
    onclick: () => { selectRailTab("workflows"); workflowPane.show("runs"); workflowPane.selectRun(wf.run_id, false); },
  });
}

function notifySwarmEnd(s, coordSessionID) {
  if (!s?.id || notifiedSwarms.has(s.id)) return;
  notifiedSwarms.add(s.id);
  if (!pageInBackground() && swarmPane.isOpen() && swarmPane.snapshot?.id === s.id) return;
  const errs = (s.members || []).filter((m) => !m.killed && m.status === "error").length;
  notify({
    kind: errs ? "warn" : "ok",
    title: `蜂群完成：${s.title || s.id}`,
    body: errs ? `${errs} 个成员出错` : "",
    onclick: async () => {
      if (coordSessionID) await openSession(coordSessionID);
      workflowPane.hide();
      await swarmPane.load(s.id, true);
    },
  });
}

function notifySwarmAlert(a, coordSessionID) {
  if (!a?.text) return;
  const swarmID = a.swarm_id || swarmPane.snapshot?.id;
  notify({
    kind: a.kind === "stall" ? "warn" : "err",
    title: `蜂群告警：${a.kind || "alert"}${a.member ? ` @${a.member}` : ""}`,
    body: flatten(a.text, 200),
    onclick: async () => {
      if (coordSessionID) await openSession(coordSessionID);
      if (swarmID) { workflowPane.hide(); await swarmPane.load(swarmID, true); }
    },
  });
}

function selectRailTab(tab) {
  document.querySelectorAll(".rail-tab").forEach((b) => b.classList.toggle("active", b.dataset.railTab === tab));
  $("railChats").classList.toggle("hidden", tab !== "chats");
  $("railSwarms").classList.toggle("hidden", tab !== "swarms");
  $("railWorkflows").classList.toggle("hidden", tab !== "workflows");
  $("railSchedules").classList.toggle("hidden", tab !== "schedules");
  if (tab === "workflows") workflowPane.refreshAll();
}

function connectWS() {
  if (state.ws) try { state.ws.close(); } catch {}
  state.wsSubscribed = null;
  state.wsGlobalSubscribed = false;
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const q = getToken() ? `?token=${encodeURIComponent(getToken())}` : "";
  const isReconnect = Boolean(state.wsHadOpen);
  const ws = new WebSocket(`${proto}//${location.host}/v1/ws${q}`);
  state.ws = ws;
  ws.onopen = () => {
    state.wsHadOpen = true;
    $("connDot").className = "dot connected";
    $("connLabel").textContent = "live";
    ws.send(JSON.stringify({ op: "subscribe", session_id: "*", since: -1 }));
    state.wsGlobalSubscribed = true;
    if (state.activeSession) subscribeWS(state.activeSession.id, true);
    if (isReconnect && (workflowPane.isOpen() || workflowPane.activeRunCount() > 0)) {
      workflowPane.refreshRuns().then(() => {
        if (workflowPane.selectedRunId) workflowPane.selectRun(workflowPane.selectedRunId, false);
      });
    }
  };
  ws.onclose = () => {
    state.wsSubscribed = null;
    state.wsGlobalSubscribed = false;
    $("connDot").className = "dot bad";
    $("connLabel").textContent = "reconnecting";
    setTimeout(connectWS, 2500);
  };
  ws.onmessage = (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }
    if (msg.kind === "event" && msg.event) {
      handleEvent(msg.event, msg.sub || "");
    } else if (msg.type) {
      handleEvent(msg, "");
    }
  };
}

function subscribeWS(sessionID, force = false) {
  if (!state.ws || state.ws.readyState !== 1) return;
  if (!force && state.wsSubscribed === sessionID) return;
  if (state.wsSubscribed && state.wsSubscribed !== sessionID) {
    state.ws.send(JSON.stringify({ op: "unsubscribe", session_id: state.wsSubscribed }));
  }
  const since = state.subscribeSince !== null ? state.subscribeSince : state.lastSeq;
  state.subscribeSince = null;
  state.wsSubscribed = sessionID;
  state.ws.send(JSON.stringify({ op: "subscribe", bot_id: state.currentBot, session_id: sessionID, since }));
}

function handleEvent(e, sub = "") {
  if (!e || !e.type) return;
  if (e.type === "swarm_updated" || e.type === "swarm_message" || e.type === "swarm_alert") {
    if (sub && sub !== "*" && state.wsGlobalSubscribed) return;
    const matchesActiveSession = Boolean(state.activeSession && e.session_id === state.activeSession.id);
    const matchesOpenSwarm = Boolean(swarmPane.snapshot?.id && (e.swarm?.id === swarmPane.snapshot.id || e.swarm?.swarm_id === swarmPane.snapshot.id));
    if (e.type === "swarm_updated") {
      if (matchesActiveSession || matchesOpenSwarm) {
        swarmPane.applyUpdated(e.swarm);
        if (swarmPane.isOpen()) workflowPane.hide();
      }
      notifySwarmEnd(e.swarm, e.session_id);
      refreshSwarms();
      if (matchesActiveSession && e.swarm?.id) {
        state.activeSession.swarm_id = e.swarm.id;
        $("headerSwarmDot").classList.remove("hidden");
      }
      updateStatusBar();
    } else if (e.type === "swarm_message") {
      swarmPane.applyMessage(e.swarm);
    } else {
      if (matchesOpenSwarm || (matchesActiveSession && !swarmPane.snapshot?.id)) {
        swarmPane.applyAlert(e.swarm);
      }
      notifySwarmAlert(e.swarm, e.session_id);
    }
    return;
  }
  if (e.type === "workflow_run_started" || e.type === "workflow_event" || e.type === "workflow_run_finished") {
    if (sub && sub !== "*" && state.wsGlobalSubscribed) return;
    if (e.type === "workflow_run_started") {
      workflowPane.applyRunStarted(e.workflow);
    } else if (e.type === "workflow_event") {
      workflowPane.applyWorkflowEvent(e.workflow);
    } else {
      workflowPane.applyRunFinished(e.workflow);
      notifyWorkflowRun(e.workflow);
    }
    return;
  }
  if (e.type === "session_created" || e.type === "session_deleted") {
    refreshSessions();
    return;
  }
  if (e.type.startsWith("schedule_")) {
    refreshSchedules();
    if (e.type === "schedule_run_finished") notifyScheduleRun(e);
    return;
  }
  if (e.type === "turn_end") notifyTurnEnd(e);
  if (!state.activeSession || e.session_id !== state.activeSession.id) return;
  if (state.replayTurnID && e.seq > 0 && e.seq <= state.replayMaxSeq && e.turn_id && e.turn_id !== state.replayTurnID) {
    return;
  }
  if (e.seq > state.lastSeq) state.lastSeq = e.seq;

  switch (e.type) {
    case "gap":
      // 当前回合本身已超出回放缓冲时，再 openSession 只会再次 gap；改为仅接实时事件
      if (state.replayTurnID) {
        state.replayTurnID = "";
        state.replayMaxSeq = 0;
        state.subscribeSince = state.lastSeq;
        subscribeWS(state.activeSession.id, true);
      } else {
        openSession(state.activeSession.id);
      }
      break;
    case "turn_start":
      state.streamingText = "";
      state.streamingEl = null;
      state.turnToolCount = 0;
      if (!state.turnStartedAt || !state.replayTurnID) {
        state.turnStartedAt = e.time ? new Date(e.time).getTime() : Date.now();
      }
      state.turnPhaseText = "正在思考…";
      setRunningUI(true);
      break;
    case "progress":
      state.turnPhaseText = "正在深度思考…";
      updateStatusBar();
      break;
    case "text_delta":
      state.turnPhaseText = "正在生成回复…";
      if (!state.streamingEl) {
        state.streamingEl = appendMessageEl("ai", "");
      }
      state.streamingText += e.text || "";
      scheduleStreamRender(state.streamingEl, state.streamingText);
      updateStatusBar();
      break;
    case "tool_call_start":
      if (e.tool) {
        state.streamingEl = null;
        state.streamingText = "";
        state.turnToolCount++;
        upsertToolCard(e.tool, "running");
        const argSummary = summarizeToolArgs(e.tool.arguments);
        state.turnPhaseText = `正在执行 ${e.tool.name}${argSummary ? ": " + argSummary : ""}`;
        updateStatusBar();
      }
      break;
    case "tool_call_end":
      if (e.tool) {
        upsertToolCard(e.tool, e.tool.status);
        state.turnPhaseText = `工具 ${e.tool.name} 完成，继续分析…`;
        updateStatusBar();
      }
      break;
    case "compact":
      state.turnPhaseText = "正在压缩上下文…";
      updateStatusBar();
      break;
    case "error":
      appendAlertBanner(e.error?.message || "执行出错");
      break;
    case "question":
      if (e.question) {
        const card = document.createElement("div");
        card.className = "question-card";
        card.innerHTML = `<div><b>需要你确认：</b>${esc(e.question.text)}</div>
          <div class="question-options">${(e.question.options || []).map((o) => `<button class="btn sm" data-ans="${esc(o)}">${esc(o)}</button>`).join("")}</div>`;
        card.querySelectorAll("[data-ans]").forEach((b) => {
          b.addEventListener("click", async () => {
            await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions/${encodeURIComponent(state.activeSession.id)}/answer`, {
              method: "POST",
              body: JSON.stringify({ question_id: e.question.id, answer: b.dataset.ans }),
            });
            card.remove();
          });
        });
        $("chatLog").appendChild(card);
        $("chatLog").scrollTop = $("chatLog").scrollHeight;
      }
      break;
    case "artifact":
      if (e.artifact) {
        const a = document.createElement("div");
        a.className = "tool-card";
        a.innerHTML = `📄 <a href="${esc(e.artifact.download_path)}" target="_blank">${esc(e.artifact.name)}</a>`;
        $("chatLog").appendChild(a);
      }
      break;
    case "turn_end":
      state.replayTurnID = "";
      state.replayMaxSeq = 0;
      if (e.turn?.final_output && !state.streamingEl) {
        appendMessageEl("ai", e.turn.final_output);
      } else if (e.turn?.status === "failed" && e.turn?.error) {
        appendAlertBanner("回合失败：" + e.turn.error);
      }
      state.streamingEl = null;
      state.streamingText = "";
      setRunningUI(false);
      refreshSessions();
      findingsPane.refreshProjects();
      break;
    case "queue_enqueued":
    case "queue_dequeued":
    case "queue_removed":
    case "queue_cleared":
      openSessionQuietQueue();
      break;
  }
}

async function openSessionQuietQueue() {
  if (!state.activeSession) return;
  const data = await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions/${encodeURIComponent(state.activeSession.id)}/queue`);
  renderQueue(data.queue || []);
}

async function uploadFiles(files) {
  if (!files.length) return;
  if (!state.activeSession) await createSession();
  for (const f of files) {
    const fd = new FormData();
    fd.append("file", f);
    try {
      const att = await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions/${encodeURIComponent(state.activeSession.id)}/attachments`, {
        method: "POST",
        body: fd,
      });
      state.pendingAttachments.push(att);
    } catch (err) {
      alert("上传失败: " + err.message);
    }
  }
  renderAttachments();
}

function bindComposerFiles() {
  $("fileInput").addEventListener("change", async (e) => {
    await uploadFiles(Array.from(e.target.files || []));
    e.target.value = "";
  });

  const input = $("composerInput");
  input.addEventListener("paste", (e) => {
    const files = Array.from(e.clipboardData?.items || [])
      .filter((it) => it.kind === "file")
      .map((it) => it.getAsFile())
      .filter(Boolean);
    if (!files.length) return;
    e.preventDefault();
    uploadFiles(files);
  });

  input.addEventListener("dragover", (e) => {
    if (e.dataTransfer?.types.includes("Files")) e.preventDefault();
  });
  input.addEventListener("drop", (e) => {
    if (!e.dataTransfer?.files.length) return;
    e.preventDefault();
    uploadFiles(Array.from(e.dataTransfer.files));
  });
}

function bindUI() {
  bindComposerFiles();
  $("tokenSaveBtn").addEventListener("click", () => {
    setToken($("tokenInput").value.trim());
    $("authModal").classList.add("hidden");
    boot();
  });
  $("logoutBtn").addEventListener("click", () => {
    $("tokenInput").value = getToken();
    $("authModal").classList.remove("hidden");
  });
  $("themeToggleBtn").addEventListener("click", () => {
    const next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    localStorage.setItem("deepai-deck-theme", next);
  });
  $("notifyToggleBtn").addEventListener("click", toggleNotify);
  $("mobileNavBtn").addEventListener("click", () => $("navRail").classList.toggle("open"));

  document.querySelectorAll(".rail-tab").forEach((btn) => {
    btn.addEventListener("click", () => selectRailTab(btn.dataset.railTab));
  });

  $("workspaceSelect").addEventListener("change", (e) => {
    state.activeWorkspace = e.target.value;
    refreshSessions();
    workflowPane.refreshAll();
    updateFindingsIndicators();
    if (findingsPane.isOpen()) findingsPane.show(state.activeWorkspace);
  });
  $("wsFindingsBadge")?.addEventListener("click", () => {
    findingsPane.show(state.activeWorkspace || "");
  });
  $("addWorkspaceBtn").addEventListener("click", async () => {
    const path = prompt("输入要添加的项目目录路径（如 ~/github.com/user/repo）：");
    if (!path) return;
    try {
      const res = await api("/v1/workspaces", { method: "POST", body: JSON.stringify({ path }) });
      state.activeWorkspace = res?.path || path;
      await refreshBootstrap();
    } catch (err) {
      alert("添加工作区失败: " + err.message);
    }
  });
  $("botSelect").addEventListener("change", async (e) => {
    state.currentBot = e.target.value;
    localStorage.setItem("deepai-deck-bot", state.currentBot);
    state.activeSession = null;
    await refreshSessions();
  });
  $("newChatBtn").addEventListener("click", () => createSession());
  $("toggleSwarmBtn").addEventListener("click", () => {
    if (swarmPane.isOpen()) swarmPane.hide();
    else {
      workflowPane.hide();
      findingsPane.hide();
      swarmPane.show();
      if (state.activeSession?.swarm_id) swarmPane.load(state.activeSession.swarm_id, true);
      else swarmPane.renderEmpty();
    }
  });
  $("toggleWorkflowBtn").addEventListener("click", () => {
    if (workflowPane.isOpen()) workflowPane.hide();
    else {
      swarmPane.hide();
      findingsPane.hide();
      workflowPane.show();
      workflowPane.refreshAll();
    }
  });
  $("toggleFindingsBtn")?.addEventListener("click", () => {
    if (findingsPane.isOpen()) findingsPane.hide();
    else findingsPane.show(state.activeWorkspace || "");
  });
  $("swarmModeBtn").addEventListener("click", () => setSwarmMode(!state.swarmMode));
  $("swarmConfigBtn").addEventListener("click", () => openSwarmConfigModal());
  $("cfgCancelBtn").addEventListener("click", () => $("swarmConfigModal").classList.add("hidden"));
  $("cfgSaveBtn").addEventListener("click", async () => {
    const body = {
      coordinator_model: $("cfgCoordModel").value.trim(),
      coding: {
        driver: $("cfgCodingDriver").value.trim(),
        model: $("cfgCodingModel").value.trim(),
        workspace: $("cfgCodingWs").value.trim(),
      },
      review: {
        driver: $("cfgReviewDriver").value.trim(),
        model: $("cfgReviewModel").value.trim(),
        permission: "readonly",
      },
    };
    try {
      const saved = await api("/v1/swarms/config", { method: "PUT", body: JSON.stringify(body) });
      state.swarmConfig = saved.config || {};
      swarmPane.defaultConfig = state.swarmConfig;
      $("swarmConfigModal").classList.add("hidden");
      if (state.swarmMode && state.swarmConfig.coordinator_model) {
        $("modelSelect").value = state.swarmConfig.coordinator_model;
      }
      if (!state.activeSession?.swarm_id) swarmPane.renderEmpty();
    } catch (err) {
      alert("保存失败: " + err.message);
    }
  });
  window.addEventListener("open-swarm-config", () => openSwarmConfigModal());
  $("turnSwarmOpenBtn").addEventListener("click", () => {
    workflowPane.hide();
    swarmPane.show();
  });
  swarmPane.onChange = () => updateStatusBar();
  window.addEventListener("enable-swarm-mode", () => {
    setSwarmMode(true);
    $("composerInput").focus();
  });

  $("composerInput").addEventListener("input", (e) => {
    e.target.style.height = "auto";
    e.target.style.height = Math.min(e.target.scrollHeight, 200) + "px";
  });
  $("composerInput").addEventListener("keydown", (e) => {
    // keyCode 229: 部分浏览器/输入法在合成结束的回车上 isComposing 为 false
    if (e.isComposing || e.keyCode === 229) return;
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      sendMessage(state.activeTurnRunning ? "steer" : "reject");
    }
  });
  $("sendBtn").addEventListener("click", () => sendMessage("reject"));
  $("steerBtn").addEventListener("click", () => sendMessage("steer"));
  $("queueBtn").addEventListener("click", () => sendMessage("queue"));
  $("stopBtn").addEventListener("click", async () => {
    if (!state.activeSession) return;
    await api(`/v1/bots/${encodeURIComponent(state.currentBot)}/sessions/${encodeURIComponent(state.activeSession.id)}/cancel`, { method: "POST" });
  });

  document.addEventListener("click", (e) => {
    const btn = e.target.closest?.("[data-copy-code]");
    if (!btn) return;
    const pre = btn.parentElement.querySelector("pre code");
    if (pre) navigator.clipboard.writeText(pre.textContent || "");
    btn.textContent = "Copied";
    setTimeout(() => (btn.textContent = "Copy"), 1200);
  });

  $("newScheduleBtn").addEventListener("click", () => {
    $("schName").value = "";
    $("schPrompt").value = "";
    $("schType").value = "once";
    $("schExpr").value = "1h";
    $("scheduleModal").classList.remove("hidden");
  });
  $("schCancelBtn").addEventListener("click", () => $("scheduleModal").classList.add("hidden"));
  $("schCreateBtn").addEventListener("click", async () => {
    const name = $("schName").value.trim();
    const promptText = $("schPrompt").value.trim();
    const type = $("schType").value;
    const expr = $("schExpr").value.trim();
    if (!name || !promptText) return;
    const trigger = type === "once" ? { type: "once", in: expr } : type === "interval" ? { type: "interval", every: expr } : { type: "cron", expr };
    try {
      await api("/v1/schedules", { method: "POST", body: JSON.stringify({ name, prompt: promptText, trigger }) });
      $("scheduleModal").classList.add("hidden");
      await refreshSchedules();
    } catch (err) {
      alert("创建失败: " + err.message);
    }
  });
}

async function boot() {
  try {
    await refreshBootstrap();
    await refreshDaemonNotify();
    workflowPane.refreshAll();
    connectWS();
  } catch (err) {
    console.warn("boot failed:", err);
  }
}

bindUI();
boot();
