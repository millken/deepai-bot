const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => (
  { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
));

const md = window.markdownit({ html: false, breaks: true, linkify: true });
// Only linkify explicit http(s)/mailto URLs: fuzzy matching would turn file
// names such as README.md or main.go into bogus links.
md.linkify.set({ fuzzyLink: false, fuzzyEmail: false });

const defaultLinkOpen = md.renderer.rules.link_open
  || ((tokens, idx, options, _env, self) => self.renderToken(tokens, idx, options));

md.renderer.rules.fence = (tokens, idx) => {
  const t = tokens[idx];
  const lang = (t.info || "").trim().split(/\s+/)[0];
  const cls = lang ? ` class="language-${esc(lang)}"` : "";
  const label = lang ? `<span class="code-lang">${esc(lang)}</span>` : "";
  return `<div class="code-wrap">${label}<button type="button" class="copy-btn" data-copy-code="1">Copy</button><pre><code${cls}>${esc(t.content)}</code></pre></div>`;
};
md.renderer.rules.link_open = (tokens, idx, options, env, self) => {
  tokens[idx].attrSet("target", "_blank");
  tokens[idx].attrSet("rel", "noopener noreferrer");
  return defaultLinkOpen(tokens, idx, options, env, self);
};
md.renderer.rules.table_open = () => '<div class="table-wrap"><table>';
md.renderer.rules.table_close = () => "</table></div>";

// Render model output faithfully: no content rewriting beyond line-ending
// normalization.
export function renderMarkdown(raw) {
  return md.render(String(raw ?? "").replace(/\r\n?/g, "\n"));
}
