const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

function shortDir(dir) {
  const parts = String(dir || "").split("/").filter(Boolean);
  return parts.length ? parts[parts.length - 1] : dir || "";
}

function defaultSkillSlug(f) {
  const base = String(f?.id || "finding").toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^[^a-z0-9]+/, "");
  return (base || "project-finding").slice(0, 48);
}

function fmtTime(iso) {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleString("zh-CN", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit" });
}

function safeHref(raw) {
  try {
    const u = new URL(String(raw || ""));
    return u.protocol === "https:" || u.protocol === "http:" ? u.href : "";
  } catch {
    return "";
  }
}

const utf8Encoder = new TextEncoder();

function utf8ByteLen(s) {
  return utf8Encoder.encode(String(s || "")).byteLength;
}

function truncateUTF8Bytes(s, maxBytes) {
  const str = String(s || "");
  if (utf8ByteLen(str) <= maxBytes) return str;
  let bytes = 0;
  let out = "";
  for (const ch of str) {
    const n = utf8Encoder.encode(ch).byteLength;
    if (bytes + n > maxBytes) break;
    bytes += n;
    out += ch;
  }
  return out;
}

export class FindingsPaneController {
  constructor(api, opts = {}) {
    this.api = api;
    this.getWorkDir = opts.getWorkDir || (() => "");
    this.getActiveSession = opts.getActiveSession || (() => null);
    this.onOpenSwarm = opts.onOpenSwarm || (() => {});
    this.onShow = opts.onShow || (() => {});
    this.onStateChange = opts.onStateChange || (() => {});

    this.projects = [];
    this.findings = [];
    this.triageRuns = [];
    this.clusters = [];
    this.triagePreview = null;
    this.filterWorkDir = "";
    this.filterStatus = "open";
    this.activeTab = "list";
    this.pendingAction = null; // { mode: "issue"|"skill", id, finding }
    this.disabled = false;

    this.$ = (id) => document.getElementById(id);
    this.bind();
  }

  bind() {
    const pane = this.$("findingsPane");
    if (!pane) return;

    pane.querySelectorAll(".findings-tab").forEach((btn) => {
      btn.addEventListener("click", () => this.switchTab(btn.dataset.findingsTab));
    });
    this.$("closeFindingsBtn")?.addEventListener("click", () => this.hide());
    this.$("findingsProjectSelect")?.addEventListener("change", (e) => {
      this.filterWorkDir = e.target.value;
      this.triagePreview = null;
      this.refresh();
    });
    this.$("findingsStatusSelect")?.addEventListener("change", (e) => {
      this.filterStatus = e.target.value;
      this.refresh();
    });
    this.$("findingsRefreshBtn")?.addEventListener("click", () => this.refresh());
    this.$("findingsQuickAddBtn")?.addEventListener("click", () => this.submitQuickAdd());
    this.$("findingsQuickAddInput")?.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
        e.preventDefault();
        this.submitQuickAdd();
      }
    });
    this.$("findingsTriageDryRunBtn")?.addEventListener("click", () => this.runTriage(true));
    this.$("findingsTriageRunBtn")?.addEventListener("click", () => this.runTriage(false));

    this.$("findingsList")?.addEventListener("click", (e) => {
      const btn = e.target.closest("[data-fnd-act]");
      if (!btn) return;
      const act = btn.dataset.fndAct;
      const id = btn.dataset.fndId;
      const f = this.findings.find((item) => item.id === id);
      if (!f) return;
      this.handleCardAction(act, f);
    });

    this.$("fndAddCancelBtn")?.addEventListener("click", () => this.$("findingAddModal")?.classList.add("hidden"));
    this.$("fndAddSubmitBtn")?.addEventListener("click", () => this.submitAddModal());
    this.$("fndActionCancelBtn")?.addEventListener("click", () => {
      this.pendingAction = null;
      this.$("findingActionModal")?.classList.add("hidden");
    });
    this.$("fndActionSubmitBtn")?.addEventListener("click", () => this.submitActionModal());
    this.$("fndActionSkillName")?.addEventListener("change", () => {
      if (this.pendingAction?.mode === "skill") this.previewSkill(this.pendingAction.finding, this.$("fndActionSkillName").value.trim(), true);
    });
  }

  isOpen() {
    const pane = this.$("findingsPane");
    return Boolean(pane && !pane.classList.contains("hidden"));
  }

  show(workDir) {
    const pane = this.$("findingsPane");
    if (!pane) return;
    if (typeof workDir === "string") this.filterWorkDir = workDir;
    this.onShow();
    pane.classList.remove("hidden");
    this.refresh();
  }

  hide() {
    this.$("findingsPane")?.classList.add("hidden");
  }

  switchTab(tab) {
    this.activeTab = tab || "list";
    const pane = this.$("findingsPane");
    if (!pane) return;
    pane.querySelectorAll(".findings-tab").forEach((b) => {
      b.classList.toggle("active", b.dataset.findingsTab === this.activeTab);
    });
    this.$("findingsTabList")?.classList.toggle("active", this.activeTab === "list");
    this.$("findingsTabTriage")?.classList.toggle("active", this.activeTab === "triage");
  }

  openCountForDir(dir) {
    if (this.disabled) return 0;
    if (!dir) {
      return this.projects.reduce((sum, p) => sum + (p.open_count || 0), 0);
    }
    const found = this.projects.find((p) => p.canon_dir === dir);
    return found ? (found.open_count || 0) : 0;
  }

  async refreshProjects() {
    try {
      const data = await this.api("/v1/findings/projects");
      this.disabled = false;
      this.projects = data.projects || [];
    } catch (err) {
      if (/404|disabled/i.test(String(err?.message || ""))) {
        this.disabled = true;
        this.projects = [];
      }
    }
    this.renderProjectSelect();
    this.onStateChange();
  }

  async refresh() {
    await this.refreshProjects();
    if (this.disabled) {
      this.findings = [];
      this.triageRuns = [];
      this.clusters = [];
      this.renderList();
      this.renderTriage();
      return;
    }
    const qs = new URLSearchParams();
    qs.set("status", this.filterStatus || "open");
    qs.set("limit", "100");
    if (this.filterWorkDir) qs.set("work_dir", this.filterWorkDir);

    const tqs = new URLSearchParams();
    if (this.filterWorkDir) tqs.set("work_dir", this.filterWorkDir);

    try {
      const [fData, tData] = await Promise.all([
        this.api(`/v1/findings?${qs.toString()}`),
        this.api(`/v1/findings/triage?${tqs.toString()}`),
      ]);
      this.findings = fData.findings || [];
      this.triageRuns = tData.runs || [];
      this.clusters = tData.clusters || [];
    } catch (err) {
      this.setBanner(err.message || "加载问题池失败", true);
    }
    this.renderList();
    this.renderTriage();
  }

  setBanner(msg, isErr = false) {
    const el = this.$("findingsBanner");
    if (!el) return;
    if (!msg) {
      el.classList.add("hidden");
      el.textContent = "";
      el.classList.remove("fnd-ok");
      return;
    }
    el.textContent = msg;
    el.classList.remove("hidden");
    el.classList.toggle("fnd-ok", !isErr);
  }

  renderProjectSelect() {
    const sel = this.$("findingsProjectSelect");
    if (!sel) return;
    const active = this.filterWorkDir;
    const dirs = new Map();
    for (const p of this.projects) {
      dirs.set(p.canon_dir, `${shortDir(p.canon_dir)} (${p.open_count || 0})`);
    }
    const curWs = this.getWorkDir();
    if (curWs && !dirs.has(curWs)) dirs.set(curWs, `${shortDir(curWs)} (0)`);
    if (active && !dirs.has(active)) dirs.set(active, shortDir(active));

    let html = `<option value="">全部项目 (${this.openCountForDir("")})</option>`;
    for (const [dir, label] of dirs.entries()) {
      html += `<option value="${esc(dir)}">${esc(label)}</option>`;
    }
    sel.innerHTML = html;
    sel.value = active;
  }

  renderList() {
    const box = this.$("findingsList");
    if (!box) return;
    if (this.disabled) {
      box.innerHTML = '<div class="muted xs" style="padding:10px">当前以 ephemeral 模式运行，Findings 问题池已禁用。</div>';
      return;
    }
    if (!this.findings.length) {
      box.innerHTML = '<div class="muted xs" style="padding:10px">暂无符合条件的问题记录。</div>';
      return;
    }
    box.innerHTML = this.findings.map((f) => {
      const files = (f.files || []).map((fp) => `<code>${esc(fp)}</code>`).join(" ");
      const count = f.occurrence_count > 1 ? `<span class="badge warn">×${esc(f.occurrence_count)}</span>` : "";
      const stCls = f.status === "open" ? "warn" : f.status === "actioned" || f.status === "resolved" ? "ok" : f.status === "actioning" ? "driver-agy" : "";
      const axisBadge = f.axis === "agent_invariant" ? '<span class="badge driver-claude">agent_invariant</span>' : '<span class="badge">project_domain</span>';
      const refParts = [];
      if (f.action_ref?.swarm_id) {
        refParts.push(`<button type="button" class="btn ghost xs" data-fnd-act="open-swarm" data-fnd-id="${esc(f.id)}">🐝 ${esc(f.action_ref.swarm_id)}</button>`);
      }
      if (f.action_ref?.issue_url) {
        const href = safeHref(f.action_ref.issue_url);
        if (href) refParts.push(`<a class="xs" href="${esc(href)}" target="_blank" rel="noopener noreferrer">Issue ↗</a>`);
      }
      if (f.action_ref?.skill_path) {
        refParts.push(`<code class="xs">${esc(f.action_ref.skill_path)}</code>`);
      }
      const actions = f.status === "open"
        ? `<button type="button" class="btn xs" data-fnd-act="swarm" data-fnd-id="${esc(f.id)}">🐝 /swarm</button>
           <button type="button" class="btn xs" data-fnd-act="issue" data-fnd-id="${esc(f.id)}">Issue</button>
           <button type="button" class="btn xs" data-fnd-act="skill" data-fnd-id="${esc(f.id)}">Skill</button>
           <button type="button" class="btn ghost xs" data-fnd-act="resolve" data-fnd-id="${esc(f.id)}">已解决</button>
           <button type="button" class="btn ghost xs" data-fnd-act="dismiss" data-fnd-id="${esc(f.id)}">忽略</button>`
        : f.status === "actioning"
          ? `<button type="button" class="btn xs" data-fnd-act="reset" data-fnd-id="${esc(f.id)}">重置为 open</button>`
          : "";
      return `<article class="finding-card">
        <div class="finding-top">
          <span class="finding-title">${esc(f.title)}</span>
          <span class="badge ${stCls}">${esc(f.status)}</span>
        </div>
        <div class="finding-meta">
          <span class="badge">${esc(f.source)}</span>
          ${axisBadge}
          ${count}
          <span class="muted xs">${esc(shortDir(f.project_dir))} · ${esc(fmtTime(f.updated_at))}</span>
        </div>
        <div class="finding-detail">${esc(f.detail)}</div>
        ${files ? `<div class="finding-files">${files}</div>` : ""}
        ${refParts.length ? `<div class="finding-ref">${refParts.join(" ")}</div>` : ""}
        ${f.dismiss_reason ? `<div class="muted xs">忽略原因：${esc(f.dismiss_reason)}</div>` : ""}
        ${actions ? `<div class="finding-actions">${actions}</div>` : ""}
      </article>`;
    }).join("");
  }

  renderTriage() {
    const box = this.$("findingsTriageBody");
    if (!box) return;
    if (this.disabled) {
      box.innerHTML = '<div class="muted xs">当前模式已禁用 Findings。</div>';
      return;
    }
    const parts = [];
    if (this.triagePreview) {
      const pr = this.triagePreview;
      parts.push(`<div class="ov-card">
        <div class="wf-section-title">${pr.dry_run ? "预演结果（未写入数据库）" : "最新运行结果"}</div>
        <div class="muted xs">Target HEAD: <code>${esc(pr.target_head || "N/A")}</code> · 簇: ${esc((pr.clusters || []).length)} · 待处理: ${esc((pr.findings || []).length)}</div>
        ${pr.run?.summary_md ? `<pre class="fnd-summary-pre">${esc(pr.run.summary_md)}</pre>` : ""}
      </div>`);
    }
    parts.push('<div class="wf-section-title">Clusters（聚类）</div>');
    if (!this.clusters.length) {
      parts.push('<div class="muted xs">暂无聚类记录。</div>');
    } else {
      for (const c of this.clusters) {
        const href = safeHref(c.issue_url);
        parts.push(`<div class="finding-card">
          <div class="finding-top">
            <span class="finding-title">${esc(c.title)}</span>
            <span class="badge ${c.status === "resolved_upstream" ? "ok" : ""}">${esc(c.status)}</span>
          </div>
          <div class="finding-meta">
            <span class="badge">${esc(c.axis)}</span>
            ${c.last_checked_head ? `<code class="xs">${esc(c.last_checked_head.slice(0, 8))}</code>` : ""}
            ${href ? `<a class="xs" href="${esc(href)}" target="_blank" rel="noopener noreferrer">Issue ↗</a>` : ""}
          </div>
          ${c.summary ? `<div class="finding-detail">${esc(c.summary)}</div>` : ""}
        </div>`);
      }
    }
    parts.push('<div class="wf-section-title">Triage History（运行历史）</div>');
    if (!this.triageRuns.length) {
      parts.push('<div class="muted xs">暂无 Triage 历史。</div>');
    } else {
      for (const r of this.triageRuns) {
        parts.push(`<div class="finding-card">
          <div class="finding-top">
            <span class="finding-title">${esc(r.id)}</span>
            <span class="badge ${r.status === "ok" ? "ok" : "err"}">${esc(r.status)}</span>
          </div>
          <div class="muted xs">${esc(fmtTime(r.created_at))} · findings=${esc(r.finding_count)} · resolved=${esc(r.resolved_count)}${r.target_head ? ` · head=${esc(r.target_head.slice(0, 8))}` : ""}</div>
          ${r.summary_md ? `<pre class="fnd-summary-pre">${esc(r.summary_md)}</pre>` : ""}
        </div>`);
      }
    }
    box.innerHTML = parts.join("");
  }

  openAddModal(prefill = {}) {
    const workDir = prefill.workDir || this.filterWorkDir || this.getWorkDir() || "";
    this.$("fndAddWorkDir").value = workDir;
    this.$("fndAddTitle").value = prefill.title || "";
    this.$("fndAddNote").value = truncateUTF8Bytes(prefill.note || "", 8192);
    this.$("fndAddAxis").value = prefill.axis || "project_domain";
    this.$("fndAddHint").value = prefill.targetHint || "code_or_issue";
    this.$("fndAddError").classList.add("hidden");
    this.$("findingAddModal").dataset.sessionId = prefill.sessionId || "";
    this.$("findingAddModal").classList.remove("hidden");
    this.$("fndAddNote").focus();
  }

  async submitAddModal() {
    const errEl = this.$("fndAddError");
    const workDir = this.$("fndAddWorkDir").value.trim();
    const note = this.$("fndAddNote").value.trim();
    const title = this.$("fndAddTitle").value.trim();
    if (!workDir || (!note && !title)) {
      errEl.textContent = "请填写项目路径与问题描述。";
      errEl.classList.remove("hidden");
      return;
    }
    if (utf8ByteLen(note) > 8192 || utf8ByteLen(title) > 8192) {
      errEl.textContent = "内容超出 8 KiB（UTF-8 字节）上限，请精简后再提交。";
      errEl.classList.remove("hidden");
      return;
    }
    try {
      await this.api("/v1/findings", {
        method: "POST",
        body: JSON.stringify({
          work_dir: workDir,
          title,
          note,
          axis: this.$("fndAddAxis").value,
          target_hint: this.$("fndAddHint").value,
          session_id: this.$("findingAddModal").dataset.sessionId || undefined,
        }),
      });
      this.$("findingAddModal").classList.add("hidden");
      this.setBanner("已记入项目问题池", false);
      await this.refresh();
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    }
  }

  async submitQuickAdd() {
    const input = this.$("findingsQuickAddInput");
    const text = input?.value.trim() || "";
    if (!text) return;
    const workDir = this.filterWorkDir || this.getWorkDir() || "";
    if (!workDir) {
      this.setBanner("请先选择一个项目目录或点击消息气泡 📌 补充路径。", true);
      return;
    }
    if (utf8ByteLen(text) > 8192) {
      this.setBanner("内容超出 8 KiB（UTF-8 字节）上限，请精简后再提交。", true);
      return;
    }
    try {
      await this.api("/v1/findings", {
        method: "POST",
        body: JSON.stringify({ work_dir: workDir, note: text }),
      });
      input.value = "";
      this.setBanner("已记入项目问题池", false);
      await this.refresh();
    } catch (err) {
      this.setBanner(err.message, true);
    }
  }

  async handleCardAction(act, f) {
    this.setBanner("");
    if (act === "open-swarm") {
      if (f.action_ref?.swarm_id) this.onOpenSwarm(f.action_ref.session_id || "", f.action_ref.swarm_id);
      return;
    }
    if (act === "swarm") {
      if (!confirm(`确定为 "${f.title}" 拉起 /swarm 修复？`)) return;
      try {
        const res = await this.api(`/v1/findings/${encodeURIComponent(f.id)}/actions/swarm`, {
          method: "POST",
          body: JSON.stringify({}),
        });
        this.setBanner(`已拉起 Swarm：${res.ref?.swarm_id || ""}`, false);
        await this.refresh();
        if (res.ref?.swarm_id) this.onOpenSwarm(res.ref.session_id || "", res.ref.swarm_id);
      } catch (err) {
        this.setBanner(err.message, true);
      }
      return;
    }
    if (act === "issue") {
      await this.previewIssue(f);
      return;
    }
    if (act === "skill") {
      await this.previewSkill(f, defaultSkillSlug(f));
      return;
    }
    if (act === "resolve") {
      try {
        await this.api(`/v1/findings/${encodeURIComponent(f.id)}`, {
          method: "PATCH",
          body: JSON.stringify({ status: "resolved" }),
        });
        await this.refresh();
      } catch (err) {
        this.setBanner(err.message, true);
      }
      return;
    }
    if (act === "dismiss") {
      const reason = prompt("忽略原因（可选）：", "");
      if (reason === null) return;
      try {
        await this.api(`/v1/findings/${encodeURIComponent(f.id)}`, {
          method: "PATCH",
          body: JSON.stringify({ status: "dismissed", dismiss_reason: reason.trim() }),
        });
        await this.refresh();
      } catch (err) {
        this.setBanner(err.message, true);
      }
      return;
    }
    if (act === "reset") {
      try {
        await this.api(`/v1/findings/${encodeURIComponent(f.id)}`, {
          method: "PATCH",
          body: JSON.stringify({ status: "open" }),
        });
        await this.refresh();
      } catch (err) {
        this.setBanner(err.message, true);
      }
    }
  }

  async previewIssue(f) {
    try {
      const res = await this.api(`/v1/findings/${encodeURIComponent(f.id)}/actions/issue`, {
        method: "POST",
        body: JSON.stringify({ preview: true }),
      });
      this.pendingAction = { mode: "issue", id: f.id, finding: f };
      this.$("fndActionTitle").textContent = "预览并创建 GitHub Issue";
      this.$("fndActionSkillNameWrap").classList.add("hidden");
      this.$("fndActionSkillOverwriteWrap").classList.add("hidden");
      this.$("fndActionInputTitleLabel").textContent = "Issue 标题";
      this.$("fndActionInputTitle").value = res.title || f.title;
      this.$("fndActionInputBody").value = res.body || f.detail;
      this.$("fndActionSubmitBtn").textContent = "创建 Issue";
      this.$("fndActionError").classList.add("hidden");
      const sim = this.$("fndActionSimilar");
      const matches = res.similar_issues || [];
      if (matches.length) {
        sim.classList.remove("hidden");
        sim.innerHTML = "<b>相似 Open Issues：</b>" + matches.map((m) => {
          const href = safeHref(m.url);
          return href ? `<a href="${esc(href)}" target="_blank" rel="noopener noreferrer">#${esc(m.number)} ${esc(m.title)}</a>` : `#${esc(m.number)} ${esc(m.title)}`;
        }).join(" · ");
      } else {
        sim.classList.add("hidden");
        sim.innerHTML = "";
      }
      this.$("findingActionModal").classList.remove("hidden");
    } catch (err) {
      this.setBanner(err.message, true);
    }
  }

  async previewSkill(f, skillName, preserveEdits = false) {
    const errEl = this.$("fndActionError");
    try {
      const res = await this.api(`/v1/findings/${encodeURIComponent(f.id)}/actions/skill`, {
        method: "POST",
        body: JSON.stringify({ preview: true, name: skillName }),
      });
      this.pendingAction = { mode: "skill", id: f.id, finding: f };
      this.$("fndActionTitle").textContent = "预览并写入项目 Skill";
      this.$("fndActionSkillNameWrap").classList.remove("hidden");
      this.$("fndActionSkillOverwriteWrap").classList.remove("hidden");
      this.$("fndActionSkillName").value = res.skill_name || skillName;
      if (!preserveEdits) {
        this.$("fndActionSkillOverwrite").checked = false;
        this.$("fndActionInputTitleLabel").textContent = "Skill 描述 (description)";
        this.$("fndActionInputTitle").value = f.title || "";
        this.$("fndActionInputBody").value = f.detail + (f.evidence ? `\n\n## Evidence\n\n${f.evidence}` : "");
        this.$("fndActionSubmitBtn").textContent = "写入 SKILL.md";
      }
      errEl.classList.add("hidden");
      const sim = this.$("fndActionSimilar");
      sim.classList.remove("hidden");
      sim.textContent = `目标路径：${res.skill_path || ""}`;
      this.$("findingActionModal").classList.remove("hidden");
    } catch (err) {
      if (preserveEdits && errEl) {
        errEl.textContent = err.message;
        errEl.classList.remove("hidden");
      } else {
        this.setBanner(err.message, true);
      }
    }
  }

  async submitActionModal() {
    const p = this.pendingAction;
    if (!p) return;
    const errEl = this.$("fndActionError");
    errEl.classList.add("hidden");
    try {
      if (p.mode === "issue") {
        const res = await this.api(`/v1/findings/${encodeURIComponent(p.id)}/actions/issue`, {
          method: "POST",
          body: JSON.stringify({
            preview: false,
            title: this.$("fndActionInputTitle").value.trim(),
            body: this.$("fndActionInputBody").value.trim(),
          }),
        });
        this.pendingAction = null;
        this.$("findingActionModal").classList.add("hidden");
        this.setBanner(`已创建 Issue：${res.ref?.issue_url || ""}`, false);
      } else {
        const res = await this.api(`/v1/findings/${encodeURIComponent(p.id)}/actions/skill`, {
          method: "POST",
          body: JSON.stringify({
            preview: false,
            name: this.$("fndActionSkillName").value.trim(),
            description: this.$("fndActionInputTitle").value.trim(),
            content: this.$("fndActionInputBody").value.trim(),
            overwrite: this.$("fndActionSkillOverwrite").checked,
          }),
        });
        this.pendingAction = null;
        this.$("findingActionModal").classList.add("hidden");
        this.setBanner(`已写入 Skill：${res.ref?.skill_path || ""}`, false);
      }
      await this.refresh();
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    }
  }

  async runTriage(dryRun) {
    const workDir = this.filterWorkDir || this.getWorkDir() || "";
    if (!workDir) {
      this.setBanner("请先选择一个项目再运行 Triage。", true);
      return;
    }
    this.setBanner(dryRun ? "正在预演 Triage…" : "正在运行 Triage…", false);
    try {
      const res = await this.api("/v1/findings/triage", {
        method: "POST",
        body: JSON.stringify({ work_dir: workDir, dry_run: dryRun }),
      });
      this.triagePreview = res;
      this.setBanner(res.no_op ? "当前无待 Triage 的新记录或新提交。" : (dryRun ? "Triage 预演完成（零写入）。" : "Triage 完成。"), false);
      this.switchTab("triage");
      await this.refresh();
    } catch (err) {
      this.setBanner(err.message, true);
    }
  }
}
