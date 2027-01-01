const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => (
  { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
));

const md = window.markdownit({ html: false, breaks: true });

const defaultLinkOpen = md.renderer.rules.link_open
  || ((tokens, idx, options, _env, self) => self.renderToken(tokens, idx, options));

md.renderer.rules.fence = (tokens, idx) => {
  const t = tokens[idx];
  const lang = (t.info || "").trim().split(/\s+/)[0];
  const cls = lang ? ` class="language-${esc(lang)}"` : "";
  return `<div class="code-wrap"><button type="button" class="copy-btn" data-copy-code="1">Copy</button><pre><code${cls}>${esc(t.content)}</code></pre></div>`;
};
md.renderer.rules.link_open = (tokens, idx, options, env, self) => {
  tokens[idx].attrSet("target", "_blank");
  tokens[idx].attrSet("rel", "noopener");
  return defaultLinkOpen(tokens, idx, options, env, self);
};
md.renderer.rules.table_open = () => '<div class="table-wrap"><table>';
md.renderer.rules.table_close = () => "</table></div>";

export function renderMarkdown(raw) {
  return md.render(String(raw ?? "").replace(/\r\n/g, "\n"));
}
