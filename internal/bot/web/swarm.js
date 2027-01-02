import { renderMentionGraph } from "/graph.js";

const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

function fmtElapsed(isoOrMs) {
  const start = typeof isoOrMs === "number" ? isoOrMs : (isoOrMs ? new Date(isoOrMs).getTime() : 0);
  if (!start || Number.isNaN(start)) return "";
  const sec = Math.max(0, Math.floor((Date.now() - start) / 1000));
  const m = Math.floor(sec / 60);
  const s = sec % 60;
  return `${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
}

function shortErr(raw, max = 140) {
  const flat = String(raw || "").replace(/\s+/g, " ").trim();
  return flat.length > max ? flat.slice(0, max) + "…" : flat;
}

function renderAlertItem(a) {
  const cls = a.kind === "stall" ? "stall" : "";
  const text = String(a.text || "");
  if (text.length <= 220) {
    return `<div class="alert-bar ${cls}"><b>${esc(a.kind)}</b>: ${esc(text)}</div>`;
  }
  return `<details class="alert-bar ${cls}"><summary><b>${esc(a.kind)}</b>: ${esc(shortErr(text, 160))}</summary><pre class="alert-pre">${esc(text)}</pre></details>`;
}

function formatBoardText(text) {
  const blocks = [];
  let src = String(text ?? "").replace(/```([a-zA-Z0-9_-]*)\n([\s\S]*?)```/g, (_, lang, code) => {
    const idx = blocks.push({ lang, code }) - 1;
    return `\x00CODE${idx}\x00`;
  });
  let out = esc(src);
  out = out.replace(/^#{1,3}\s+(.+)$/gm, "<h4>$1</h4>");
  out = out.replace(/`([^`\n]+)`/g, "<code>$1</code>");
  out = out.replace(/\*\*([^*\n]+)\*\*/g, "<b>$1</b>");
  out = out.replace(/(^|[\s(])(@#?[a-zA-Z0-9_-]+)/g, (_, p, tok) => `${p}<span class="mention-pill">${tok}</span>`);
  out = out.replace(/(^|[^&\w])#([1-9][0-9]*)\b/g, (_, p, n) => `${p}<button type="button" class="seq-pill" data-jump-seq="${n}">#${n}</button>`);
  out = out.replace(/\x00CODE(\d+)\x00/g, (_, i) => `<pre><code>${esc(blocks[Number(i)].code)}</code></pre>`);
  return out;
}

function driverBadge(m) {
  const d = m.driver || "deepai";
  const cls = d === "claude" ? "driver-claude" : d === "agy" ? "driver-agy" : d === "codex" ? "driver-codex" : "";
  const label = m.model ? `${d}:${m.model}` : d;
  return `<span class="badge ${cls}">${esc(label)}</span>`;
}

export class SwarmPaneController {
  constructor(api) {
    this.api = api;
    this.snapshot = null;
    this.activeTab = "overview";
    this.replayTimer = null;
    this.replayCount = null;
    this.elapsedTimer = null;
    this.logPollTimer = null;
    this.logMember = "";
    this.onChange = null;
    this.defaultConfig = null;
    this.$ = (id) => document.getElementById(id);
    this.bind();
  }

  bind() {
    document.querySelectorAll(".swarm-tab").forEach((btn) => {
      btn.addEventListener("click", () => this.switchTab(btn.dataset.swarmTab));
    });
    this.$("closeSwarmBtn").addEventListener("click", () => this.hide());
    this.$("boardChannelFilter").addEventListener("change", () => this.renderBoard());
    this.$("boardMemberFilter").addEventListener("change", () => this.renderBoard());
    this.$("boardPostBtn").addEventListener("click", () => this.sendBoardPost());
    this.$("boardPostInput").addEventListener("keydown", (e) => {
      if (e.isComposing || e.keyCode === 229) return;
      if (e.key === "Enter" && !e.shiftKey) {
        e.preventDefault();
        this.sendBoardPost();
      }
    });
    this.$("boardFeed").addEventListener("click", (e) => {
      const btn = e.target.closest("[data-jump-seq]");
      if (btn) this.jumpToSeq(Number(btn.dataset.jumpSeq));
    });
    this.$("swarmKillAllBtn").addEventListener("click", async () => {
      if (!this.snapshot) return;
      if (!confirm("终止该 Swarm 的全部 Worker？（未合并 Worktree 将先提示）")) return;
      try {
        await this.api(`/v1/swarms/${encodeURIComponent(this.snapshot.id)}/kill`, {
          method: "POST",
          body: JSON.stringify({ all: true }),
        });
        await this.load(this.snapshot.id);
      } catch (err) {
        alert("停止失败: " + err.message);
      }
    });
    this.$("diffRefreshBtn").addEventListener("click", () => this.loadDiff());
    this.$("diffMemberSelect").addEventListener("change", () => this.loadDiff());
    this.$("logDrawerClose").addEventListener("click", () => this.closeTranscript());
    this.$("logDrawer").addEventListener("click", (e) => {
      if (e.target === this.$("logDrawer")) this.closeTranscript();
    });
    this.$("swarmTabOverview").addEventListener("click", (e) => {
      const logBtn = e.target.closest("[data-log-member]");
      if (logBtn) this.openTranscript(logBtn.dataset.logMember);
    });
    this.$("graphSlider").addEventListener("input", (e) => {
      this.stopReplay();
      const total = this.nonControlMessages().length;
      const v = Number(e.target.value);
      this.replayCount = v >= total ? null : v;
      this.renderGraph();
    });
    this.$("graphPlayBtn").addEventListener("click", () => this.toggleReplay());
  }

  nonControlMessages() {
    return (this.snapshot?.messages || []).filter((m) => !m.control);
  }

  show() {
    this.$("swarmPane").classList.remove("hidden");
  }

  hide() {
    this.$("swarmPane").classList.add("hidden");
    this.stopReplay();
  }

  isOpen() {
    return !this.$("swarmPane").classList.contains("hidden");
  }

  switchTab(tab) {
    this.activeTab = tab;
    document.querySelectorAll(".swarm-tab").forEach((b) => b.classList.toggle("active", b.dataset.swarmTab === tab));
    document.querySelectorAll(".swarm-tab-panel").forEach((p) => p.classList.remove("active"));
    const map = {
      overview: "swarmTabOverview",
      board: "swarmTabBoard",
      members: "swarmTabMembers",
      graph: "swarmTabGraph",
      diffs: "swarmTabDiffs",
    };
    const panel = this.$(map[tab]);
    if (panel) panel.classList.add("active");
    if (tab === "graph") this.renderGraph();
    if (tab === "diffs") this.loadDiff();
    if (tab === "board") this.renderBoard();
  }

  async load(swarmID, autoOpen = false) {
    if (!swarmID) {
      this.snapshot = null;
      this.renderEmpty();
      return;
    }
    try {
      const snap = await this.api(`/v1/swarms/${encodeURIComponent(swarmID)}`);
      this.snapshot = snap;
      this.render();
      if (autoOpen) this.show();
    } catch (err) {
      console.warn("load swarm failed", err);
    }
  }

  applyUpdated(snap) {
    if (!snap || !snap.id) return;
    if (!this.snapshot || this.snapshot.id !== snap.id) {
      this.snapshot = snap;
      this.show();
    } else {
      this.snapshot = snap;
    }
    this.render();
  }

  applyMessage(payload) {
    if (!this.snapshot || !payload || payload.swarm_id !== this.snapshot.id || !payload.message) return;
    const msg = payload.message;
    if (!this.snapshot.messages) this.snapshot.messages = [];
    if (!this.snapshot.messages.some((m) => m.seq === msg.seq)) {
      this.snapshot.messages.push(msg);
      this.snapshot.head_seq = Math.max(this.snapshot.head_seq || 0, msg.seq);
    }
    this.$("swarmBoardCount").textContent = String(this.snapshot.messages.length);
    if (this.activeTab === "board") this.renderBoard();
    if (this.activeTab === "graph") this.renderGraph();
  }

  applyAlert(alert) {
    if (!this.snapshot || !alert || (alert.swarm_id && alert.swarm_id !== this.snapshot.id)) return;
    if (!this.snapshot.alerts) this.snapshot.alerts = [];
    this.snapshot.alerts.unshift(alert);
    if (this.snapshot.alerts.length > 20) this.snapshot.alerts.length = 20;
    this.renderOverview();
  }

  syncTicker() {
    const hasWorking = (this.snapshot?.members || []).some((m) => !m.killed && m.status === "working");
    if (hasWorking && !this.elapsedTimer) {
      this.elapsedTimer = setInterval(() => {
        document.querySelectorAll("[data-elapsed-from]").forEach((el) => {
          const val = el.dataset.elapsedFrom;
          if (val) el.textContent = fmtElapsed(val);
        });
      }, 1000);
    } else if (!hasWorking && this.elapsedTimer) {
      clearInterval(this.elapsedTimer);
      this.elapsedTimer = null;
    }
  }

  workingSummary() {
    const s = this.snapshot;
    if (!s) return { status: "idle", working: 0, waiting: 0, errors: 0, activeText: "", errorText: "" };
    const members = (s.members || []).filter((m) => !m.killed);
    const workers = members.filter((m) => m.name !== "coordinator");
    const active = members.filter((m) => m.status === "working");
    const errs = workers.filter((m) => m.status === "error");
    const waiting = workers.filter((m) => m.status === "waiting" || m.status === "stopped").length;
    const activeText = active.length
      ? active.map((m) => {
          const el = m.turn_started_at ? fmtElapsed(m.turn_started_at) : "";
          const parts = [el, m.activity].filter(Boolean).join(" · ");
          return parts ? `${m.name} (${parts})` : m.name;
        }).join(" | ")
      : "";
    const errorText = errs.length
      ? errs.map((m) => `${m.name}: ${shortErr(m.last_error, 80)}`).join(" · ")
      : "";
    return { status: s.status || "active", working: active.length, waiting, errors: errs.length, activeText, errorText };
  }

  renderEmpty() {
    this.$("swarmTitle").textContent = "Swarm";
    this.$("swarmStatusPill").textContent = "idle";
    this.$("swarmMetaLine").textContent = "当前会话未启动蜂群";
    this.$("swarmBoardCount").textContent = "0";
    this.$("swarmMemberCount").textContent = "0";
    const cfg = this.defaultConfig || {};
    const fmtRole = (r) => r?.driver ? `${r.driver}${r.model ? ":" + r.model : ""}` : (r?.model || "未设置");
    const cfgLine = (cfg.coordinator_model || cfg.coding?.driver || cfg.review?.driver)
      ? `<div class="muted xs" style="margin-bottom:8px">主: <code>${esc(cfg.coordinator_model || "会话默认")}</code> · Coding: <code>${esc(fmtRole(cfg.coding))}</code> · Review: <code>${esc(fmtRole(cfg.review))}</code></div>`
      : "";
    this.$("swarmTabOverview").innerHTML = `<div class="ov-card">
      <div class="muted xs" style="margin-bottom:8px">使用 <b>🐝 /swarm</b> 或输入 <code>/swarm ...</code> 启动异构蜂群。</div>
      ${cfgLine}
      <div style="display:flex;gap:6px;flex-wrap:wrap">
        <button class="btn primary sm" id="emptyEnableSwarmBtn" type="button">🐝 开启 Swarm 协作模式</button>
        <button class="btn sm" id="emptySwarmCfgBtn" type="button">⚙ 角色模型</button>
      </div>
    </div>`;
    this.$("emptyEnableSwarmBtn")?.addEventListener("click", () => {
      window.dispatchEvent(new CustomEvent("enable-swarm-mode"));
    });
    this.$("emptySwarmCfgBtn")?.addEventListener("click", () => {
      window.dispatchEvent(new CustomEvent("open-swarm-config"));
    });
    this.$("boardFeed").innerHTML = "";
    this.$("membersList").innerHTML = "";
    this.$("swarmKillAllBtn").classList.add("hidden");
    this.syncTicker();
    if (this.onChange) this.onChange();
  }

  render() {
    const s = this.snapshot;
    if (!s) return this.renderEmpty();
    this.$("swarmTitle").textContent = s.title || s.id;
    const pill = this.$("swarmStatusPill");
    pill.textContent = s.status || "active";
    pill.className = "badge " + (s.status === "completed" ? "ok" : "warn");
    const members = s.members || [];
    const workers = members.filter((m) => m.name !== "coordinator");
    const working = workers.filter((m) => !m.killed && m.status === "working").length;
    const errCount = workers.filter((m) => !m.killed && m.status === "error").length;
    const waiting = workers.filter((m) => !m.killed && (m.status === "waiting" || m.status === "stopped")).length;
    const killed = workers.filter((m) => m.killed).length;
    const metaParts = [`#${s.head_seq || 0}`, `${working} working`];
    if (errCount > 0) metaParts.push(`${errCount} error`);
    metaParts.push(`${waiting} idle`);
    if (killed > 0) metaParts.push(`${killed} killed`);
    this.$("swarmMetaLine").textContent = metaParts.join(" · ");
    this.$("swarmBoardCount").textContent = String((s.messages || []).length);
    this.$("swarmMemberCount").textContent = String(members.length);
    this.$("swarmKillAllBtn").classList.toggle("hidden", s.status === "completed" || workers.every((m) => m.killed));

    const chSel = this.$("boardChannelFilter");
    const curCh = chSel.value;
    const chNames = Object.keys(s.channels || { main: {} }).sort();
    chSel.innerHTML = '<option value="">All channels</option>' + chNames.map((c) => `<option value="${esc(c)}">#${esc(c)}</option>`).join("");
    if (chNames.includes(curCh)) chSel.value = curCh;

    const mSel = this.$("boardMemberFilter");
    const curM = mSel.value;
    mSel.innerHTML = '<option value="">All members</option>' + members.map((m) => `<option value="${esc(m.name)}">${esc(m.name)}</option>`).join("");
    if (members.some((m) => m.name === curM)) mSel.value = curM;

    const dSel = this.$("diffMemberSelect");
    const curD = dSel.value;
    const wtMembers = members.filter((m) => m.branch || m.workspace_mode === "share" || m.workspace_mode === "branch");
    dSel.innerHTML = wtMembers.length
      ? wtMembers.map((m) => `<option value="${esc(m.name)}">${esc(m.name)} (${esc(m.branch || m.workspace_mode)})</option>`).join("")
      : '<option value="">无独立 worktree 成员</option>';
    if (wtMembers.some((m) => m.name === curD)) dSel.value = curD;

    this.renderOverview();
    this.renderBoard();
    this.renderMembers();
    if (this.activeTab === "graph") this.renderGraph();
    this.syncTicker();
    if (this.onChange) this.onChange();
  }

  renderOverview() {
    const s = this.snapshot;
    if (!s) return;
    const members = s.members || [];
    const workers = members.filter((m) => m.name !== "coordinator");
    const working = workers.filter((m) => !m.killed && m.status === "working").length;
    const errCount = workers.filter((m) => !m.killed && m.status === "error").length;
    const waiting = workers.filter((m) => !m.killed && (m.status === "waiting" || m.status === "stopped")).length;
    let html = `<div class="ov-stats">
      <div class="ov-stat ${working > 0 ? "has-work" : ""}"><b>${working}</b><span class="muted xs">Working</span></div>
      <div class="ov-stat"><b>${waiting}</b><span class="muted xs">Idle / Done</span></div>
      <div class="ov-stat ${errCount > 0 ? "has-err" : ""}"><b>${errCount}</b><span class="muted xs">Errors</span></div>
      <div class="ov-stat"><b>${s.head_seq || 0}</b><span class="muted xs">Posts</span></div>
    </div>`;

    if (members.length) {
      html += '<div class="ov-roster">';
      for (const m of members) {
        const rightMeta = m.status === "working" && m.turn_started_at
          ? `<span class="ov-elapsed" data-elapsed-from="${esc(m.turn_started_at)}">${esc(fmtElapsed(m.turn_started_at))}</span>`
          : `<span class="muted xs">${m.posts || 0} post</span>`;
        let detail = "";
        if (m.status === "working") {
          detail = `<div class="member-activity">⚡ ${esc(m.activity || "running...")}</div>`;
        } else if (m.status === "error" || m.last_error) {
          detail = `<div class="ov-member-err">❌ ${esc(shortErr(m.last_error || "failed", 140))}</div>`;
        } else if (m.posts > 0 && m.last_post_seq > 0) {
          detail = `<div class="ov-member-ok">✓ 已提交 #${m.last_post_seq}</div>`;
        }
        html += `<div class="ov-member-row status-${esc(m.status)}">
          <div class="ov-member-top">
            <span class="dot ${esc(m.status)}"></span>
            <span class="ov-member-name">${esc(m.name)}</span>
            ${driverBadge(m)}
            <span class="ov-member-right">${rightMeta} <button class="btn ghost xs" data-log-member="${esc(m.name)}">Log</button></span>
          </div>
          ${detail}
        </div>`;
      }
      html += "</div>";
    }

    for (const a of s.alerts || []) {
      html += renderAlertItem(a);
    }
    if (s.plan?.goal?.title) {
      html += `<div class="ov-card"><b>${esc(s.plan.goal.title)}</b><div class="muted xs">${esc(s.plan.goal.line || "")}</div></div>`;
      const tasks = Object.entries(s.plan.tasks || {});
      if (tasks.length) {
        html += '<div class="ov-card"><div class="ov-plan-tasks">' +
          tasks.map(([k, v]) => `<div class="ov-task-item"><span class="badge">${esc(k)}</span><span class="xs">${esc(v)}</span></div>`).join("") +
          "</div></div>";
      }
      for (const th of s.plan.threads || []) {
        const owners = (th.tasks || []).map((t) => `<span class="badge">${esc(t)}</span>`).join(" ");
        html += `<div class="ov-card"><div style="display:flex;justify-content:space-between;gap:6px"><b>${esc(th.title || th.id)}</b><div>${owners}</div></div>${th.goal ? `<div class="muted xs">${esc(th.goal)}</div>` : ""}</div>`;
      }
    }
    this.$("swarmTabOverview").innerHTML = html;
  }

  renderBoard() {
    const s = this.snapshot;
    if (!s) return;
    const chFilter = this.$("boardChannelFilter").value;
    const mFilter = this.$("boardMemberFilter").value;
    const feed = this.$("boardFeed");
    const msgs = (s.messages || []).filter((m) => {
      if (chFilter && (m.channel || "main") !== chFilter) return false;
      if (mFilter && m.agent !== mFilter && !(m.mentions || []).includes(mFilter)) return false;
      return true;
    });
    if (!msgs.length) {
      feed.innerHTML = '<div class="muted xs" style="padding:12px">暂无消息</div>';
      return;
    }
    feed.innerHTML = msgs.map((m) => {
      const ch = m.channel && m.channel !== "main" ? `<span class="badge">#${esc(m.channel)}</span>` : "";
      const time = m.time ? new Date(m.time).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : "";
      return `<div class="board-post" data-seq="${m.seq}">
        <div class="board-post-head">
          <span class="sender">${esc(m.agent)}</span>${ch}
          <span class="muted">${esc(time)}</span>
          <span class="seq">#${m.seq}</span>
        </div>
        <div class="board-post-text">${formatBoardText(m.text)}</div>
      </div>`;
    }).join("");
    if (this.$("boardFollowToggle").checked) {
      feed.scrollTop = feed.scrollHeight;
    }
  }

  jumpToSeq(seq) {
    this.switchTab("board");
    const el = this.$("boardFeed").querySelector(`[data-seq="${seq}"]`);
    if (!el) return;
    el.scrollIntoView({ behavior: "smooth", block: "center" });
    el.classList.add("flash");
    setTimeout(() => el.classList.remove("flash"), 1400);
  }

  renderMembers() {
    const s = this.snapshot;
    if (!s) return;
    const list = this.$("membersList");
    list.innerHTML = (s.members || []).map((m) => {
      const permBadge = m.permission === "readonly" ? '<span class="badge ok">readonly</span>' : "";
      const wtBadge = m.branch ? `<span class="badge">${esc(m.branch)}</span>` : "";
      const brief = m.brief ? `<div class="muted xs" style="margin-top:4px">${esc(shortErr(m.brief, 160))}</div>` : "";
      const act = m.status === "working" && m.activity ? `<div class="member-activity">⚡ ${esc(m.activity)}</div>` : "";
      const err = m.last_error ? `<div class="alert-bar">${esc(m.last_error)}</div>` : "";
      const killBtn = m.name !== "coordinator" && !m.killed
        ? `<button class="btn danger xs" data-kill-member="${esc(m.name)}">Kill</button>` : "";
      return `<div class="member-card">
        <div class="member-top">
          <span class="dot ${esc(m.status)}"></span>
          <span class="member-name">${esc(m.name)}</span>
          ${driverBadge(m)}
          ${permBadge}
          <div class="member-actions">
            <button class="btn xs" data-log-member="${esc(m.name)}">Log</button>
            ${killBtn}
          </div>
        </div>
        <div class="member-meta">
          <span>${esc(m.status)}</span>
          <span>${esc(m.role)}</span>
          <span>steps: ${m.steps || 0}</span>
          <span>posts: ${m.posts || 0}</span>
          <span>unread: ${m.unread || 0}</span>
          ${wtBadge}
        </div>
        ${brief}
        ${act}
        ${err}
      </div>`;
    }).join("");

    list.querySelectorAll("[data-log-member]").forEach((btn) => {
      btn.addEventListener("click", () => this.openTranscript(btn.dataset.logMember));
    });
    list.querySelectorAll("[data-kill-member]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const name = btn.dataset.killMember;
        try {
          await this.api(`/v1/swarms/${encodeURIComponent(this.snapshot.id)}/kill`, {
            method: "POST",
            body: JSON.stringify({ name }),
          });
          await this.load(this.snapshot.id);
        } catch (err) {
          if (confirm(`${err.message}\n是否强制删除该 Worker 及其 Worktree？`)) {
            await this.api(`/v1/swarms/${encodeURIComponent(this.snapshot.id)}/kill`, {
              method: "POST",
              body: JSON.stringify({ name, force: true }),
            });
            await this.load(this.snapshot.id);
          }
        }
      });
    });
  }

  closeTranscript() {
    this.$("logDrawer").classList.add("hidden");
    this.logMember = "";
    if (this.logPollTimer) {
      clearInterval(this.logPollTimer);
      this.logPollTimer = null;
    }
  }

  async fetchTranscript(memberName) {
    if (!this.snapshot) return;
    const body = this.$("logDrawerBody");
    const nearBottom = body.scrollHeight - body.scrollTop - body.clientHeight < 60;
    try {
      const data = await this.api(`/v1/swarms/${encodeURIComponent(this.snapshot.id)}/members/${encodeURIComponent(memberName)}/transcript`);
      const entries = data.entries || [];
      body.innerHTML = entries.length
        ? entries.map((e) => `<div class="log-entry">
            <div class="muted xs"><b>${esc(e.kind)}</b> · ${esc(e.driver || "")} · ${e.time ? new Date(e.time).toLocaleTimeString() : ""}</div>
            <pre>${esc(e.text)}</pre>
          </div>`).join("")
        : '<div class="muted xs">暂无执行日志</div>';
      if (nearBottom) body.scrollTop = body.scrollHeight;
    } catch (err) {
      body.innerHTML = `<div class="alert-bar">${esc(err.message)}</div>`;
    }
  }

  async openTranscript(memberName) {
    if (!this.snapshot) return;
    this.closeTranscript();
    this.logMember = memberName;
    this.$("logDrawerTitle").textContent = `${memberName} 日志`;
    this.$("logDrawerBody").innerHTML = '<div class="muted xs">加载中…</div>';
    this.$("logDrawer").classList.remove("hidden");
    await this.fetchTranscript(memberName);
    this.logPollTimer = setInterval(() => {
      if (!this.logMember || this.$("logDrawer").classList.contains("hidden")) {
        this.closeTranscript();
        return;
      }
      const m = (this.snapshot?.members || []).find((x) => x.name === this.logMember);
      if (m && m.status === "working") {
        this.fetchTranscript(this.logMember);
      }
    }, 2000);
  }

  renderGraph() {
    const msgs = this.nonControlMessages();
    const slider = this.$("graphSlider");
    slider.max = String(msgs.length);
    if (this.replayCount === null) {
      slider.value = String(msgs.length);
      this.$("graphStepLabel").textContent = "Live";
    } else {
      slider.value = String(this.replayCount);
      this.$("graphStepLabel").textContent = `${this.replayCount}/${msgs.length}`;
    }
    renderMentionGraph(this.$("graphCanvasWrap"), this.snapshot, this.replayCount);
  }

  toggleReplay() {
    if (this.replayTimer) {
      this.stopReplay();
      return;
    }
    const msgs = this.nonControlMessages();
    if (!msgs.length) return;
    this.replayCount = 0;
    this.$("graphPlayBtn").textContent = "⏸ Pause";
    this.renderGraph();
    this.replayTimer = setInterval(() => {
      if (this.replayCount >= msgs.length) {
        this.stopReplay();
        this.replayCount = null;
        this.renderGraph();
        return;
      }
      this.replayCount++;
      this.renderGraph();
    }, 900);
  }

  stopReplay() {
    if (this.replayTimer) {
      clearInterval(this.replayTimer);
      this.replayTimer = null;
    }
    this.$("graphPlayBtn").textContent = "▶ Replay";
  }

  async loadDiff() {
    if (!this.snapshot) return;
    const member = this.$("diffMemberSelect").value;
    const out = this.$("diffOutput");
    if (!member) {
      out.innerHTML = '<div class="muted xs">当前 Swarm 没有独立 worktree 分支的成员。</div>';
      return;
    }
    out.innerHTML = '<div class="muted xs">正在计算 diff…</div>';
    try {
      const rep = await this.api(`/v1/swarms/${encodeURIComponent(this.snapshot.id)}/members/${encodeURIComponent(member)}/diff`);
      const coloredDiff = (rep.diff || "(无差异)").split("\n").map((line) => {
        const s = esc(line);
        if (line.startsWith("+") && !line.startsWith("+++")) return `<span class="diff-add">${s}</span>`;
        if (line.startsWith("-") && !line.startsWith("---")) return `<span class="diff-del">${s}</span>`;
        if (line.startsWith("@@")) return `<span class="diff-hunk">${s}</span>`;
        return s;
      }).join("\n");
      out.innerHTML = `<div class="ov-card xs">
        <div><b>${esc(rep.branch || rep.member)}</b> · ${rep.dirty ? '<span class="badge warn">dirty</span>' : '<span class="badge ok">clean</span>'}</div>
        <div class="muted">${esc(rep.status || "")}</div>
        ${rep.commits ? `<pre>${esc(rep.commits)}</pre>` : ""}
      </div>
      <pre>${coloredDiff}</pre>`;
    } catch (err) {
      out.innerHTML = `<div class="alert-bar">${esc(err.message)}</div>`;
    }
  }

  async sendBoardPost() {
    if (!this.snapshot) return;
    const input = this.$("boardPostInput");
    const text = input.value.trim();
    if (!text) return;
    const channel = this.$("boardChannelFilter").value || "main";
    input.value = "";
    try {
      await this.api(`/v1/swarms/${encodeURIComponent(this.snapshot.id)}/messages`, {
        method: "POST",
        body: JSON.stringify({ text, channel }),
      });
    } catch (err) {
      alert("发送失败: " + err.message);
    }
  }
}
