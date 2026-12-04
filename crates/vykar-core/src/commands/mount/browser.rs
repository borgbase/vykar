//! The HTML directory listing served to browsers on the WebDAV address.

use std::time::{SystemTime, UNIX_EPOCH};

use percent_encoding::percent_decode_str;
use vykar_types::error::Result;

use super::vfs::{VfsNode, children_in_runtime, lookup_in_runtime, node_meta};

// ─── HTML Web UI ──────────────────────────────────────────────────────────

pub(super) fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(c),
        }
    }
    out
}

fn percent_encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{:02X}", b));
            }
        }
    }
    out
}

fn format_size(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    if bytes == 0 {
        return "0 B".to_string();
    }
    #[allow(
        clippy::cast_precision_loss,
        reason = "size formatting for human-readable display"
    )]
    let mut size = bytes as f64;
    for unit in UNITS {
        if size < 1024.0 {
            return if *unit == "B" {
                format!("{size:.0} {unit}")
            } else {
                format!("{size:.1} {unit}")
            };
        }
        size /= 1024.0;
    }
    format!("{size:.1} PiB")
}

fn format_mtime(t: SystemTime) -> String {
    let dt: chrono::DateTime<chrono::Local> = t.into();
    dt.format("%Y-%m-%d %H:%M").to_string()
}

/// Determine what to do with an incoming request: serve HTML, redirect, or
/// pass through to the WebDAV handler.
#[derive(Debug)]
pub(super) enum BrowserAction {
    ServeHtml,
    Redirect(String),
    PassThrough,
}

pub(super) fn classify_browser_request<B>(
    req: &hyper::Request<B>,
    root: &VfsNode,
) -> BrowserAction {
    if req.method() != hyper::Method::GET {
        return BrowserAction::PassThrough;
    }
    let is_browser = req
        .headers()
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.contains("text/html"));
    if !is_browser {
        return BrowserAction::PassThrough;
    }
    let raw_path = req.uri().path();
    let decoded = percent_decode_str(raw_path).decode_utf8_lossy();
    match lookup_in_runtime(root, decoded.as_bytes()) {
        Ok(Some(VfsNode::Dir(_))) => {
            if raw_path == "/" || raw_path.ends_with('/') {
                BrowserAction::ServeHtml
            } else {
                BrowserAction::Redirect(format!("{raw_path}/"))
            }
        }
        _ => BrowserAction::PassThrough,
    }
}

/// The HTML listing of directory `path`; `Err` when a directory on the way
/// cannot be read.
pub(super) fn render_directory_html(
    path: &str,
    root: &VfsNode,
    is_snapshot_root: bool,
) -> Result<String> {
    let children = match lookup_in_runtime(root, path.as_bytes())? {
        Some(VfsNode::Dir(d)) => children_in_runtime(&d)?,
        _ => return Ok(String::from("<html><body><h1>Not Found</h1></body></html>")),
    };

    // Collect and sort entries: dirs first, then files, alphabetical within each
    let mut dirs: Vec<(&String, &VfsNode)> = Vec::new();
    let mut files: Vec<(&String, &VfsNode)> = Vec::new();
    for (name, child) in children.iter() {
        match child {
            VfsNode::Dir(_) => dirs.push((name, child)),
            _ => files.push((name, child)),
        }
    }
    if is_snapshot_root {
        // Snapshot root: sort by mtime descending (newest first), name tie-breaker
        dirs.sort_by(|a, b| {
            node_meta(b.1)
                .mtime
                .cmp(&node_meta(a.1).mtime)
                .then_with(|| a.0.to_lowercase().cmp(&b.0.to_lowercase()))
        });
    } else {
        dirs.sort_by_key(|a| a.0.to_lowercase());
    }
    files.sort_by_key(|a| a.0.to_lowercase());

    let display_path = if path.is_empty() || path == "/" {
        "/"
    } else {
        path
    };
    let title = html_escape(display_path);

    // Build breadcrumbs
    let mut breadcrumbs = String::from(r#"<a href="/">root</a>"#);
    if path != "/" && !path.is_empty() {
        let trimmed = path.trim_matches('/');
        let mut href = String::from("/");
        for part in trimmed.split('/') {
            if part.is_empty() {
                continue;
            }
            href.push_str(&percent_encode_path(part));
            href.push('/');
            breadcrumbs.push_str(&format!(
                r#" / <a href="{}">{}</a>"#,
                href,
                html_escape(part),
            ));
        }
    }

    let mut rows = String::new();

    // Parent directory link
    if path != "/" && !path.is_empty() {
        rows.push_str(
            r#"<tr data-parent="1"><td class="icon">📁</td><td data-sort="-1"><a href="../">../</a></td><td class="size" data-sort="-1">—</td><td class="mtime" data-sort="-1"></td></tr>
"#,
        );
    }

    for (name, child) in &dirs {
        let meta = node_meta(child);
        let mtime = format_mtime(meta.mtime);
        let mtime_ms = meta
            .mtime
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let name_sort = html_escape(&name.to_lowercase());
        rows.push_str(&format!(
            r#"<tr><td class="icon">📁</td><td data-sort="{name_sort}"><a href="{}/"><strong>{}/</strong></a></td><td class="size" data-sort="0" data-dir="1">—</td><td class="mtime" data-sort="{mtime_ms}">{}</td></tr>
"#,
            percent_encode_path(name),
            html_escape(name),
            mtime,
        ));
    }

    for (name, child) in &files {
        let meta = node_meta(child);
        let mtime = format_mtime(meta.mtime);
        let mtime_ms = meta
            .mtime
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        let name_sort = html_escape(&name.to_lowercase());
        let (icon, display) = match child {
            VfsNode::Symlink { target, .. } => (
                "🔗",
                format!("{} → {}", html_escape(name), html_escape(target)),
            ),
            _ => ("📄", html_escape(name)),
        };
        rows.push_str(&format!(
            r#"<tr><td class="icon">{icon}</td><td data-sort="{name_sort}"><a href="{}">{display}</a></td><td class="size" data-sort="{}">{}</td><td class="mtime" data-sort="{mtime_ms}">{}</td></tr>
"#,
            percent_encode_path(name),
            meta.size,
            format_size(meta.size),
            mtime,
        ));
    }

    let (sort_col, sort_dir) = if is_snapshot_root {
        ("3", "desc")
    } else {
        ("1", "asc")
    };

    Ok(format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>vykar — {title}</title>
<style>
:root {{ --bg: #fff; --fg: #1a1a1a; --link: #0066cc; --border: #e0e0e0; --hover: #f5f5f5; --muted: #666; }}
@media (prefers-color-scheme: dark) {{
  :root {{ --bg: #1a1a1a; --fg: #e0e0e0; --link: #6cb6ff; --border: #333; --hover: #252525; --muted: #999; }}
}}
* {{ margin: 0; padding: 0; box-sizing: border-box; }}
body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, monospace; background: var(--bg); color: var(--fg); padding: 2rem; max-width: 960px; margin: 0 auto; }}
h1 {{ font-size: 1.1rem; font-weight: 600; margin-bottom: 0.5rem; word-break: break-all; }}
.breadcrumbs {{ font-size: 0.85rem; color: var(--muted); margin-bottom: 1.5rem; }}
.breadcrumbs a {{ color: var(--link); text-decoration: none; }}
.breadcrumbs a:hover {{ text-decoration: underline; }}
table {{ width: 100%; border-collapse: collapse; font-size: 0.9rem; }}
th {{ text-align: left; padding: 0.5rem 0.75rem; border-bottom: 2px solid var(--border); font-weight: 600; color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.05em; }}
td {{ padding: 0.4rem 0.75rem; border-bottom: 1px solid var(--border); }}
tr:hover {{ background: var(--hover); }}
a {{ color: var(--link); text-decoration: none; }}
a:hover {{ text-decoration: underline; }}
.icon {{ width: 1.5rem; text-align: center; }}
.size {{ text-align: right; color: var(--muted); white-space: nowrap; }}
.mtime {{ color: var(--muted); white-space: nowrap; }}
th.sortable {{ cursor: pointer; user-select: none; }}
th.sortable:hover {{ color: var(--fg); }}
.sort-arrow {{ font-size: 0.7em; margin-left: 0.3em; }}
th.sort-asc .sort-arrow::after {{ content: "\25B2"; }}
th.sort-desc .sort-arrow::after {{ content: "\25BC"; }}
footer {{ margin-top: 2rem; font-size: 0.75rem; color: var(--muted); }}
</style>
</head>
<body>
<h1>{title}</h1>
<div class="breadcrumbs">{breadcrumbs}</div>
<table data-sort-col="{sort_col}" data-sort-dir="{sort_dir}">
<thead><tr><th></th><th class="sortable" data-col="1" data-type="text">Name <span class="sort-arrow"></span></th><th class="sortable" data-col="2" data-type="num" style="text-align:right">Size <span class="sort-arrow"></span></th><th class="sortable" data-col="3" data-type="num">Modified <span class="sort-arrow"></span></th></tr></thead>
<tbody>
{rows}</tbody>
</table>
<footer>vykar backup — WebDAV + Web UI</footer>
<script>
(function() {{
  var table = document.querySelector("table");
  var thead = table.querySelector("thead tr");
  var tbody = table.querySelector("tbody");
  var col = parseInt(table.dataset.sortCol, 10);
  var dir = table.dataset.sortDir;

  function setArrow(c, d) {{
    thead.querySelectorAll("th.sortable").forEach(function(th) {{
      th.classList.remove("sort-asc", "sort-desc");
    }});
    var th = thead.querySelector('th[data-col="' + c + '"]');
    if (th) th.classList.add("sort-" + d);
  }}
  setArrow(col, dir);

  thead.addEventListener("click", function(e) {{
    var th = e.target.closest("th.sortable");
    if (!th) return;
    var c = parseInt(th.dataset.col, 10);
    var type = th.dataset.type;
    if (c === col) {{
      dir = dir === "asc" ? "desc" : "asc";
    }} else {{
      col = c;
      dir = type === "text" ? "asc" : "desc";
    }}
    setArrow(col, dir);
    sortRows(col, dir, type);
  }});

  function sortRows(c, d, type) {{
    var rows = Array.from(tbody.querySelectorAll("tr"));
    var parent = [];
    var rest = [];
    rows.forEach(function(r) {{
      if (r.dataset.parent === "1") parent.push(r);
      else rest.push(r);
    }});
    rest.sort(function(a, b) {{
      var ca = a.cells[c];
      var cb = b.cells[c];
      var va = ca.dataset.sort;
      var vb = cb.dataset.sort;
      var result;
      if (type === "num") {{
        var na = parseFloat(va) || 0;
        var nb = parseFloat(vb) || 0;
        result = na - nb;
        if (result === 0) {{
          result = (a.cells[1].dataset.sort || "").localeCompare(b.cells[1].dataset.sort || "");
        }}
      }} else {{
        var da = ca.dataset.dir === "1" ? 0 : 1;
        var db = cb.dataset.dir === "1" ? 0 : 1;
        if (da !== db) return da - db;
        result = (va || "").localeCompare(vb || "");
      }}
      return d === "asc" ? result : -result;
    }});
    parent.concat(rest).forEach(function(r) {{ tbody.appendChild(r); }});
  }}
}})();
</script>
</body>
</html>"#
    ))
}
