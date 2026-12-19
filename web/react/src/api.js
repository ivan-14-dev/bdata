// API client for the BDATA dashboard (single server, simple routes).
// Matches the routes served by `serve_dashboard` in `bdata_analysis/__init__.py`:
//   GET  /catalog.json /projects.json /health.json
//   POST /query /add_source /remove_source /update /delete_row /insert_row
//        /add_column /drop_column /create_view /search /save_project /load_project
// Auth: `X-BDATA-Token` header (or `?token=` in the URL), like the vanilla dashboard.

const TOKEN = new URLSearchParams(location.search).get("token") || "";
const AUTH = TOKEN ? { "X-BDATA-Token": TOKEN } : {};

async function request(method, route, body) {
  const opts = { method, headers: { Accept: "application/json", ...AUTH } };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const r = await fetch(route, opts);
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(j.error || `HTTP ${r.status}`);
  return j;
}

export const api = {
  get: (route) => request("GET", route),
  post: (route, body) => request("POST", route, body),
  query: (sql) => request("POST", "/query", { sql }),
  catalog: () => request("GET", "/catalog.json"),
  projects: () => request("GET", "/projects.json"),
  health: () => request("GET", "/health.json"),
  addSource: (body) => request("POST", "/add_source", body),
  removeSource: (alias) => request("POST", "/remove_source", { alias }),
  update: (p) => request("POST", "/update", p),
  deleteRow: (p) => request("POST", "/delete_row", p),
  insertRow: (p) => request("POST", "/insert_row", p),
  addColumn: (p) => request("POST", "/add_column", p),
  dropColumn: (p) => request("POST", "/drop_column", p),
  createView: (p) => request("POST", "/create_view", p),
  search: (term, limit = 50) => request("POST", "/search", { term, limit }),
  saveProject: (name, sources) => request("POST", "/save_project", { name, sources }),
  loadProject: (name) => request("POST", "/load_project", { name }),
};

export const LS = {
  get(k, d) {
    try { const v = localStorage.getItem("bdata." + k); return v ? JSON.parse(v) : d; }
    catch { return d; }
  },
  set(k, v) {
    try { localStorage.setItem("bdata." + k, JSON.stringify(v)); } catch {}
  },
};

export const OPS = ["=", "<>", "<", "<=", ">", ">=", "LIKE"];

export function jsLit(v) {
  const s = String(v);
  if (/^-?\d+(\.\d+)?$/.test(s)) return s;
  return "'" + s.replace(/'/g, "''") + "'";
}

export function toCSV(cols, rows) {
  const q = (s) => {
    s = s == null ? "" : String(s);
    return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };
  return [cols.map(q).join(","), ...rows.map((r) => r.map(q).join(","))].join("\n");
}

export function downloadCSV(cols, rows, filename = "bdata_export.csv") {
  const blob = new Blob([toCSV(cols, rows)], { type: "text/csv" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
}
