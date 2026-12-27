export function renderMentionGraph(container, snapshot, replayCount) {
  if (!container || !snapshot) return;
  const members = (snapshot.members || []).filter((m) => !m.killed || replayCount !== null);
  if (!members.length) {
    container.innerHTML = '<div class="muted xs">暂无成员拓扑</div>';
    return;
  }
  const allMsgs = (snapshot.messages || []).filter((m) => !m.control);
  const activeMsgs = replayCount !== null ? allMsgs.slice(0, replayCount) : allMsgs;
  const activePost = replayCount !== null && activeMsgs.length ? activeMsgs[activeMsgs.length - 1] : null;

  const edgeMap = new Map();
  const names = new Set(members.map((m) => m.name));
  const bump = (from, to, viaAll) => {
    if (!from || !to || from === to || !names.has(from) || !names.has(to)) return;
    const k = from + "->" + to;
    const cur = edgeMap.get(k) || { from, to, count: 0, viaAll: false };
    cur.count++;
    if (viaAll) cur.viaAll = true;
    edgeMap.set(k, cur);
  };
  for (const m of activeMsgs) {
    for (const to of m.mentions || []) bump(m.agent, to, false);
    if (m.all) {
      for (const n of names) {
        if (!(m.mentions || []).includes(n)) bump(m.agent, n, true);
      }
    }
  }

  const W = 400, H = 280, cx = W / 2, cy = H / 2, R = 98;
  const pos = new Map();
  members.forEach((m, i) => {
    if (m.name === "coordinator") {
      pos.set(m.name, { x: cx, y: 46 });
      return;
    }
    const others = members.filter((x) => x.name !== "coordinator");
    const oi = others.findIndex((x) => x.name === m.name);
    const angle = Math.PI * 0.18 + (Math.PI * 0.64 * (oi + 0.5)) / Math.max(others.length, 1);
    pos.set(m.name, {
      x: cx + Math.cos(angle) * R * 1.15,
      y: 78 + Math.sin(angle) * (H - 120),
    });
  });

  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  let svg = `<svg viewBox="0 0 ${W} ${H}" xmlns="http://www.w3.org/2000/svg">
    <defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 0 0 L 10 5 L 0 10 z" fill="currentColor" opacity="0.65"/>
    </marker></defs>`;

  for (const e of edgeMap.values()) {
    const a = pos.get(e.from), b = pos.get(e.to);
    if (!a || !b) continue;
    const isCurrent = activePost && activePost.agent === e.from && ((activePost.mentions || []).includes(e.to) || activePost.all);
    const sw = Math.min(1.2 + e.count * 0.55, 4);
    const color = isCurrent ? "var(--primary)" : "var(--muted)";
    const dash = e.viaAll ? 'stroke-dasharray="4 3"' : "";
    const mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2;
    svg += `<line x1="${a.x}" y1="${a.y}" x2="${b.x}" y2="${b.y}" stroke="${color}" stroke-width="${sw}" stroke-opacity="${isCurrent ? 0.95 : 0.45}" ${dash} marker-end="url(#arr)"/>`;
    svg += `<text x="${mx}" y="${my - 4}" text-anchor="middle" font-size="10" fill="${color}">${e.count}</text>`;
  }

  for (const m of members) {
    const p = pos.get(m.name);
    if (!p) continue;
    const fill = m.status === "working" ? "var(--ok)" : m.status === "killed" ? "var(--muted)" : "none";
    const stroke = m.status === "killed" ? "var(--muted)" : "var(--ok)";
    const w = Math.max(72, m.name.length * 7.5 + 28);
    svg += `<g transform="translate(${p.x}, ${p.y})">
      <rect x="${-w / 2}" y="-15" width="${w}" height="30" rx="15" fill="var(--surface)" stroke="var(--border)" stroke-width="1.2"/>
      <circle cx="${-w / 2 + 13}" cy="0" r="4" fill="${fill}" stroke="${stroke}" stroke-width="1.5"/>
      <text x="4" y="4" text-anchor="middle" font-size="11.5" fill="var(--text)">${esc(m.name)}</text>
    </g>`;
  }
  svg += "</svg>";
  container.innerHTML = svg;
}
