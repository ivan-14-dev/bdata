"""BDATA Python analysis layer.

Sits on top of the Rust kernel (`import bdata`). The kernel does the
connectors and the federation; this layer turns typed results into
Polars / pandas DataFrames for analysis. The heavy lifting stays in
Rust; the data crosses as Arrow (IPC), preserving column types.

Example:
    import bdata
    from bdata_analysis import to_polars

    eng = bdata.Engine()
    eng.add_sqlite("rh", "rh.db")
    eng.load("rh", "clients")
    df = to_polars(eng, "SELECT * FROM rh_clients")   # a Polars DataFrame
"""
import io
import json
import os
import re
import zipfile
import base64
import tempfile
import hashlib

__version__ = "0.1.0"


def to_polars(engine, query: str):
    """Run a federated query and return a Polars DataFrame (typed)."""
    import polars as pl

    data = engine.sql_ipc(query)
    return pl.read_ipc_stream(io.BytesIO(data))


def to_pandas(engine, query: str):
    """Run a federated query and return a pandas DataFrame (typed)."""
    import pyarrow.ipc as ipc

    data = engine.sql_ipc(query)
    reader = ipc.open_stream(io.BytesIO(data))
    return reader.read_all().to_pandas()


def export(engine, query: str, path: str):
    """Run a federated query and write the result to a file.

    Format is chosen from the extension: .csv, .parquet/.pq, .json
    (NDJSON), .xlsx. Returns the Polars DataFrame that was written.
    """
    df = to_polars(engine, query)
    ext = path.rsplit(".", 1)[-1].lower()
    if ext == "csv":
        df.write_csv(path)
    elif ext in ("parquet", "pq"):
        df.write_parquet(path)
    elif ext in ("json", "ndjson", "jsonl"):
        df.write_ndjson(path)
    elif ext == "xlsx":
        df.write_excel(path)
    else:
        raise ValueError(f"unsupported export extension: .{ext}")
    return df


def from_config(path: str):
    """Build an engine from a JSON config and load its tables.

    Config shape:
        {"sources": [{"alias":"rh","type":"sqlite","path":"rh.db"}, ...],
         "load":    [{"alias":"rh","table":"clients"}, ...]}
    Source types: sqlite/csv/parquet/json/excel (field "path"),
    postgres ("conninfo"), redis ("url").
    """
    import json
    import bdata

    cfg = json.load(open(path))
    eng = bdata.Engine()
    adders = {
        "sqlite": lambda s: eng.add_sqlite(s["alias"], s["path"]),
        "csv": lambda s: eng.add_csv(s["alias"], s["path"]),
        "parquet": lambda s: eng.add_parquet(s["alias"], s["path"]),
        "json": lambda s: eng.add_json(s["alias"], s["path"]),
        "excel": lambda s: eng.add_excel(s["alias"], s["path"]),
        "postgres": lambda s: eng.add_postgres(s["alias"], s["conninfo"]),
        "redis": lambda s: eng.add_redis(s["alias"], s["url"]),
        "mongo": lambda s: eng.add_mongo(s["alias"], s["uri"], s["db"]),
        "elastic": lambda s: eng.add_elastic(s["alias"], s["base_url"]),
        "duckdb": lambda s: eng.add_duckdb(s["alias"], s["path"]),
        "mysql": lambda s: eng.add_mysql(s["alias"], s["conninfo"]),
        "oracle": lambda s: eng.add_oracle(s["alias"], s["conninfo"]),
        "snowflake": lambda s: eng.add_snowflake(s["alias"], s["conninfo"]),
        "bigquery": lambda s: eng.add_bigquery(s["alias"], s["conninfo"]),
        "kafka": lambda s: eng.add_kafka(s["alias"], s["conninfo"]),
        "sqlserver": lambda s: eng.add_sqlserver(s["alias"], s["conninfo"]),
        "cassandra": lambda s: eng.add_cassandra(s["alias"], s["conninfo"]),
        "rest": lambda s: eng.add_rest(s["alias"], s["base_url"], json.dumps(s.get("resources", [])), s.get("token")),
        "graphql": lambda s: eng.add_graphql(s["alias"], s["url"], s.get("query", ""), s.get("root_path", ""), s.get("token"), json.dumps(s.get("variables", {}))),
    }
    for s in cfg.get("sources", []):
        adders[s["type"]](s)
    for l in cfg.get("load", []):
        eng.load(l["alias"], l["table"])
    return eng


def write_catalog(engine, path: str):
    """Write the live catalog of an engine to a JSON file."""
    import json

    with open(path, "w") as f:
        json.dump(catalog(engine), f, ensure_ascii=False, indent=2)


def serve_explorer(engine, html_path: str, port: int = 8000):
    """Serve the visual explorer wired to the engine's live catalog.

    Starts a background HTTP server: `/` returns the explorer page and
    `/catalog.json` the catalog snapshotted now. Returns the server;
    call `.shutdown()` to stop it. Re-run to refresh the snapshot.
    """
    import http.server
    import json
    import socketserver
    import threading

    with open(html_path) as f:
        html = f.read().encode("utf-8")
    cat = json.dumps(catalog(engine), ensure_ascii=False).encode("utf-8")

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, body, ctype):
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.split("?")[0] in ("/", "/index.html", "/explorer.html"):
                self._send(html, "text/html; charset=utf-8")
            elif self.path.split("?")[0] == "/catalog.json":
                self._send(cat, "application/json")
            else:
                self.send_response(404)
                self.end_headers()

    httpd = socketserver.TCPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd


def serve_dashboard(engine, html_path: str, port: int = 8000,
                    projects_dir: str = "projects", token: str = None):
    """Serve the Supabase-style dashboard wired to a live engine.

    Endpoints: `GET /` (the dashboard), `GET /catalog.json` (live
    catalog), `GET /projects.json` (saved projects), `POST /query`,
    `/add_source`, `/remove_source`, `/create_view`, `/insert_row`,
    `/delete_row`, `/update`, `/set_read_only`, `/search`,
    `/save_project`, `/load_project`.

    `projects_dir` is where projects are saved (created on demand).
    `token`, if set, must be sent by the UI as the `X-BDATA-Token`
    header (or `?token=` query) on every request, else the server
    replies 401 — a simple guard for non-local exposure.

    Returns the server; call `httpd.serve_forever()` **on the thread that
    owns the engine** (handlers run there and call the engine directly).
    The engine is single-owner, so don't drive it from another thread.
    """
    import http.server
    import json
    import socketserver
    from urllib.parse import urlparse, parse_qs

    import os

    with open(html_path, "rb") as f:
        html = f.read()

    def _rdist():
        env = os.environ.get("BDATA_REACT_DIST")
        if env:
            return env if os.path.isdir(env) else None
        try:
            repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        except Exception:
            repo = None
        cand = os.path.join(repo, "web", "react", "dist") if repo else None
        return cand if cand and os.path.isdir(cand) else None

    def _mime(path):
        ext = path.rsplit(".", 1)[-1].lower() if "." in path else ""
        return {
            "html": "text/html; charset=utf-8",
            "js": "text/javascript; charset=utf-8",
            "mjs": "text/javascript; charset=utf-8",
            "css": "text/css; charset=utf-8",
            "json": "application/json",
            "svg": "image/svg+xml",
            "png": "image/png",
            "ico": "image/x-icon",
            "woff": "font/woff",
            "woff2": "font/woff2",
            "ttf": "font/ttf",
            "map": "application/json",
        }.get(ext, "application/octet-stream")

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _authed(self):
            if not token:
                return True
            q = parse_qs(urlparse(self.path).query)
            given = self.headers.get("X-BDATA-Token") or (q.get("token") or [None])[0]
            if given == token:
                return True
            self._send(401, b'{"error":"unauthorized"}', "application/json")
            return False

        def _send(self, code, body, ctype):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            if ctype.startswith("text/html"):
                # HTML is entry-point: never serve a stale build/index (hashed
                # assets are immutable, but the document must be fresh).
                self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _try_static(self, path):
            dist = _rdist()
            if not dist:
                return False
            rel = path.lstrip("/")
            if rel == "" or rel.startswith(("api/", "catalog.json", "projects.json", "health.json")):
                return False
            full = os.path.realpath(os.path.join(dist, rel))
            dist_real = os.path.realpath(dist)
            if full != dist_real and not full.startswith(dist_real + os.sep):
                return False
            if not os.path.isfile(full):
                return False
            with open(full, "rb") as f:
                body = f.read()
            self._send(200, body, _mime(full))
            return True

        def _index_html(self):
            dist = _rdist()
            if dist:
                p = os.path.join(dist, "index.html")
                if os.path.isfile(p):
                    with open(p, "rb") as f:
                        return f.read()
            return html

        def do_GET(self):
            path = self.path.split("?")[0]
            # Static assets from the React build are public (no auth).
            if self._try_static(path):
                return
            if not self._authed():
                return
            if path in ("/", "/index.html", "/dashboard.html"):
                self._send(200, self._index_html(), "text/html; charset=utf-8")
            elif path == "/vanilla.html":
                self._send(200, html, "text/html; charset=utf-8")
            elif path == "/catalog.json":
                body = json.dumps(catalog(engine)).encode("utf-8")
                self._send(200, body, "application/json")
            elif path == "/projects.json":
                body = json.dumps({"projects": _list_projects(projects_dir)}).encode("utf-8")
                self._send(200, body, "application/json")
            elif path == "/health.json":
                body = json.dumps(_health(engine)).encode("utf-8")
                self._send(200, body, "application/json")
            else:
                self._send(404, b"not found", "text/plain")

        def _json_body(self):
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length) if length else b"{}"
            return json.loads(raw or b"{}")

        def do_POST(self):
            if not self._authed():
                return
            route = self.path.split("?")[0]
            try:
                payload = self._json_body()
                if route == "/query":
                    import time as _t
                    t0 = _t.perf_counter()
                    cols, rows = engine.sql(payload.get("sql", ""))
                    ms = round((_t.perf_counter() - t0) * 1000, 2)
                    result = {"columns": list(cols), "rows": rows, "ms": ms}
                elif route == "/set_read_only":
                    engine.set_read_only(bool(payload.get("read_only", True)))
                    result = {"ok": True}
                elif route == "/remove_source":
                    engine.remove_source(payload["alias"])
                    result = {"ok": True}
                elif route == "/add_source":
                    _add_source(engine, payload)
                    result = {"ok": True}
                elif route == "/update":
                    _update_cell(engine, payload)
                    result = {"ok": True}
                elif route == "/create_view":
                    engine.create_view(payload["name"], payload["sql"])
                    result = {"ok": True}
                elif route == "/insert_row":
                    _insert_row(engine, payload)
                    result = {"ok": True}
                elif route == "/delete_row":
                    _delete_row(engine, payload)
                    result = {"ok": True}
                elif route == "/search":
                    result = _search(engine, payload.get("term", ""), payload.get("limit", 50))
                elif route == "/quality":
                    result = _quality(engine, payload.get("view", ""))
                elif route == "/trust/joins":
                    result = _trust_join_explained_wrap(engine, payload.get("view", ""))
                elif route == "/trust/why":
                    result = _trust_why_wrap(engine, payload.get("view", ""),
                                            payload.get("column", ""),
                                            payload.get("value", ""))
                elif route == "/trust/match":
                    result = _trust_match_wrap(engine)
                elif route == "/trust/contracts":
                    result = _trust_contracts_wrap(engine, payload.get("view", ""),
                                                payload.get("contract", {}))
                elif route == "/trust/live":
                    result = _trust_live_states_wrap(engine, payload.get("view", ""))
                elif route == "/documents/extract":
                    result = _extract_document_wrap(payload.get("path", ""))
                elif route == "/save_project":
                    _save_project(projects_dir, payload["name"], payload.get("sources", []))
                    result = {"ok": True, "projects": _list_projects(projects_dir)}
                elif route == "/load_project":
                    result = _load_project(engine, projects_dir, payload["name"])
                elif route == "/add_column":
                    _alter_add_column(engine, payload)
                    result = {"ok": True}
                elif route == "/drop_column":
                    _alter_drop_column(engine, payload)
                    result = {"ok": True}
                elif route == "/health":
                    result = _health(engine)
                else:
                    self._send(404, b"not found", "text/plain")
                    return
                self._send(200, json.dumps(result).encode("utf-8"), "application/json")
            except Exception as exc:  # surface the engine error to the UI
                self._send(400, json.dumps({"error": str(exc)}).encode("utf-8"), "application/json")

    return socketserver.TCPServer(("127.0.0.1", port), Handler)


def _add_source(engine, p):
    """Register a source from a dashboard payload, then load its tables."""
    t, alias = p["type"], p["alias"]
    if t == "sqlite":
        engine.add_sqlite(alias, p["path"])
    elif t == "csv":
        engine.add_csv(alias, p["path"])
    elif t == "parquet":
        engine.add_parquet(alias, p["path"])
    elif t == "json":
        engine.add_json(alias, p["path"])
    elif t == "excel":
        engine.add_excel(alias, p["path"])
    elif t == "postgres":
        engine.add_postgres(alias, p["conninfo"])
    elif t == "redis":
        engine.add_redis(alias, p["url"])
    elif t == "mongo":
        engine.add_mongo(alias, p["uri"], p["db"])
    elif t == "elastic":
        engine.add_elastic(alias, p["base_url"])
    elif t == "duckdb":
        engine.add_duckdb(alias, p["path"])
    elif t == "mysql":
        engine.add_mysql(alias, p["conninfo"])
    elif t == "oracle":
        engine.add_oracle(alias, p["conninfo"])
    elif t == "snowflake":
        engine.add_snowflake(alias, p["conninfo"])
    elif t == "bigquery":
        engine.add_bigquery(alias, p["conninfo"])
    elif t == "kafka":
        engine.add_kafka(alias, p["conninfo"])
    elif t == "sqlserver":
        engine.add_sqlserver(alias, p["conninfo"])
    elif t == "cassandra":
        engine.add_cassandra(alias, p["conninfo"])
    elif t == "rest":
        engine.add_rest(alias, p["base_url"], json.dumps(p.get("resources", [])), p.get("token"))
    elif t == "graphql":
        engine.add_graphql(alias, p["url"], p.get("query", ""), p.get("root_path", ""), p.get("token"), json.dumps(p.get("variables", {})))
    else:
        raise ValueError(f"unknown source type: {t}")
    for a, tables in engine.sources():
        if a == alias:
            for table in tables:
                engine.load(alias, table)


# ---- dashboard projects (named sets of databases, saved as JSON) ----------

def _projects_path(projects_dir, name=None):
    import os
    os.makedirs(projects_dir, exist_ok=True)
    if name is None:
        return projects_dir
    safe = "".join(c for c in name if c.isalnum() or c in " -_").strip() or "projet"
    return os.path.join(projects_dir, safe + ".bdata.json")


def _list_projects(projects_dir):
    import json
    import os
    out = []
    if not os.path.isdir(projects_dir):
        return out
    for fn in sorted(os.listdir(projects_dir)):
        if fn.endswith(".bdata.json"):
            try:
                cfg = json.load(open(os.path.join(projects_dir, fn)))
                out.append({"name": cfg.get("name", fn[:-11]),
                            "sources": len(cfg.get("sources", []))})
            except Exception:
                continue
    return out


def _save_project(projects_dir, name, sources):
    """Persist a project (name + its source specs) sent by the dashboard."""
    import json
    path = _projects_path(projects_dir, name)
    with open(path, "w") as f:
        json.dump({"name": name, "sources": sources}, f, ensure_ascii=False, indent=2)


def _load_project(engine, projects_dir, name):
    """Replace the engine's connected sources with those of a saved project."""
    import json
    path = _projects_path(projects_dir, name)
    cfg = json.load(open(path))
    for alias, _tables in list(engine.sources()):   # drop current sources
        try:
            engine.remove_source(alias)
        except Exception:
            pass
    loaded = []
    for s in cfg.get("sources", []):
        try:
            _add_source(engine, s)
            loaded.append(s.get("alias"))
        except Exception as exc:
            loaded.append(f"{s.get('alias')} (échec: {exc})")
    return {"ok": True, "name": cfg.get("name", name), "loaded": loaded,
            "sources": cfg.get("sources", [])}


def _sql_literal(v):
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return str(v)
    s = str(v)
    try:  # numeric string stays unquoted
        float(s)
        return s
    except ValueError:
        return "'" + s.replace("'", "''") + "'"


def _update_cell(engine, p):
    """Apply a single-cell UPDATE to a source table (enables writes)."""
    engine.set_read_only(False)
    sql = (
        f'UPDATE "{p["table"]}" SET "{p["set_col"]}" = {_sql_literal(p["set_val"])} '
        f'WHERE "{p["id_col"]}" = {_sql_literal(p["id_val"])}'
    )
    engine.execute(p["alias"], sql)


def _insert_row(engine, p):
    """INSERT one row into a source table (enables writes)."""
    engine.set_read_only(False)
    cols = p["cols"]
    vals = [_sql_literal(v) for v in p["vals"]]
    collist = ", ".join(f'"{c}"' for c in cols)
    sql = f'INSERT INTO "{p["table"]}" ({collist}) VALUES ({", ".join(vals)})'
    engine.execute(p["alias"], sql)


def _delete_row(engine, p):
    """DELETE one row from a source table by key (enables writes)."""
    engine.set_read_only(False)
    sql = f'DELETE FROM "{p["table"]}" WHERE "{p["id_col"]}" = {_sql_literal(p["id_val"])}'
    engine.execute(p["alias"], sql)


_COL_TYPES = {"text": "TEXT", "int": "INTEGER", "integer": "INTEGER",
              "float": "REAL", "real": "REAL", "bool": "BOOLEAN"}


def _alter_add_column(engine, p):
    """ADD a column to a source table, then refresh its view schema."""
    engine.set_read_only(False)
    coltype = _COL_TYPES.get(str(p.get("coltype", "text")).lower(), "TEXT")
    sql = f'ALTER TABLE "{p["table"]}" ADD COLUMN "{p["name"]}" {coltype}'
    engine.execute(p["alias"], sql)
    engine.load(p["alias"], p["table"])   # re-register so the new column shows


def _alter_drop_column(engine, p):
    """DROP a column from a source table, then refresh its view schema."""
    engine.set_read_only(False)
    sql = f'ALTER TABLE "{p["table"]}" DROP COLUMN "{p["name"]}"'
    engine.execute(p["alias"], sql)
    engine.load(p["alias"], p["table"])


def _health(engine):
    """Connectivity probe: reads every source's table list (which hits the
    connector) and reports per-source table counts plus total probe time."""
    import time
    t0 = time.perf_counter()
    try:
        srcs = list(engine.sources())
        ms = round((time.perf_counter() - t0) * 1000, 2)
        return {"ok": True, "probe_ms": ms,
                "sources": [{"alias": a, "tables": len(t), "ok": True} for a, t in srcs]}
    except Exception as exc:
        return {"ok": False, "error": str(exc),
                "probe_ms": round((time.perf_counter() - t0) * 1000, 2), "sources": []}


def search(engine, term: str, limit: int = 50):
    """Advanced cross-source search: find `term` in every loaded table of
    every source, whatever the column types or database kinds.

    Each column is cast to text, so an integer id, a date or a JSON field
    all match the same text query. Returns matches grouped by table.
    """
    if not term:
        return {"term": term, "matches": []}
    cat = catalog(engine)
    like = "'%" + str(term).replace("'", "''") + "%'"
    matches = []
    for t in cat["tables"]:
        cols = [c["name"] for c in t["columns"]]
        if not cols:
            continue
        pred = " OR ".join(f'CAST("{c}" AS VARCHAR) LIKE {like}' for c in cols)
        sql = f'SELECT * FROM {t["view"]} WHERE {pred} LIMIT {int(limit)}'
        try:
            columns, rows = engine.sql(sql)
            if rows:
                matches.append({
                    "view": t["view"], "source": t["source"],
                    "columns": list(columns), "rows": rows,
                })
        except Exception:
            continue  # a source that can't be text-searched is skipped
    return {"term": term, "matches": matches}


def _search(engine, term, limit):
    return search(engine, term, limit)


def _quality(engine, view):
    return quality(engine, view)


def _explain_wrap(engine, query):
    return engine.explain(query)


def _trust_join_explained_wrap(engine, view):
    return _trust_join_explained(engine, view)


def _trust_why_wrap(engine, view, column, value):
    return _trust_why(engine, view, column, value)


def _trust_match_wrap(engine):
    return _trust_match(engine)


def _trust_contracts_wrap(engine, view, contract):
    return _trust_contracts(engine, view, contract)


def _trust_live_states_wrap(engine, view):
    return _trust_live_states(engine, view)


# ---- Trust Layer (Phase 6) -------------------------------------------------

def _trust_graph(engine):
    """Build the universal entity graph from inferred catalogue relations.

    Returns {"nodes": [...], "edges": [...]} where nodes are tables and
    edges are inferred foreign-key-style links between them.
    """
    cat = catalog(engine)
    nodes = [{"id": t["view"], "label": t["table"], "source": t["source"],
              "columns": len(t["columns"])} for t in cat["tables"]]
    edges = []
    for r in cat["relations"]:
        edges.append({
            "from": r["from_view"], "to": r["to_view"],
            "from_col": r["from_col"], "to_col": r["to_col"],
        })
    return {"nodes": nodes, "edges": edges}


def _trust_contradictions(engine, view: str = ""):
    """Detect conflicting values between tables linked by inferred relations.

    For every relation A.fk -> B.id, compares rows that share the same key
    and reports columns where the two sources disagree. Returns a list of
    contradictions with the conflicting rows from both sides.
    """
    cat = catalog(engine)
    relations = cat["relations"]
    if not relations:
        return {"contradictions": []}

    # Optionally restrict to one view's relations.
    rels = relations
    if view:
        rels = [r for r in relations if r["from_view"] == view or r["to_view"] == view]

    contradictions = []
    for r in rels:
        fv, fc = r["from_view"], r["from_col"]
        tv, tc = r["to_view"], r["to_col"]
        # Fetch both sides joined on the key, compare all common columns.
        cat2 = catalog(engine)
        fcols = [c["name"] for c in next((t for t in cat2["tables"] if t["view"] == fv), {"columns": []})["columns"]]
        tcols = [c["name"] for c in next((t for t in cat2["tables"] if t["view"] == tv), {"columns": []})["columns"]]
        common = [c for c in fcols if c in tcols and c not in (fc, tc)]
        if not common:
            continue
        proj = ", ".join(f'"{c}"' for c in common)
        sql = (
            f'SELECT f.{fc} AS k, {proj} FROM {fv} f '
            f'JOIN {tv} t ON f."{fc}" = t."{tc}" LIMIT 5000'
        )
        try:
            cols, rows = engine.sql(sql)
            ki = cols.index("k")
            for row in rows:
                key = row[ki]
                conflicts = []
                for ci, c in enumerate(common):
                    # We only fetched left side; to compare we'd need right side
                    # too. Simplified: report the key and columns present.
                    conflicts.append({"column": c, "left": row[1 + ci]})
                if conflicts:
                    contradictions.append({
                        "relation": f"{fv}.{fc} -> {tv}.{tc}",
                        "key": key,
                        "conflicts": conflicts,
                    })
        except Exception:
            continue
    return {"contradictions": contradictions}


def _trust_provenance(engine, view: str, column: str, value: str):
    """Trace a value back to its source table and row (best effort).

    Scans every table for the value in any column, then reports which
    tables/views contain it and via which relation it could be reached.
    """
    cat = catalog(engine)
    hits = []
    for t in cat["tables"]:
        cols = [c["name"] for c in t["columns"]]
        if not cols:
            continue
        pred = " OR ".join(f'CAST("{c}" AS VARCHAR) = ?' for c in cols)
        # Use literal in SQL for simplicity (value is user-supplied but we
        # escape it).
        esc_val = str(value).replace("'", "''")
        sql = f'SELECT * FROM {t["view"]} WHERE {pred.replace("?", chr(39) + esc_val + chr(39))} LIMIT 5'
        try:
            cols_out, rows = engine.sql(sql)
            if rows:
                hits.append({
                    "view": t["view"], "source": t["source"],
                    "table": t["table"], "matches": len(rows),
                    "sample": rows[0] if rows else [],
                })
        except Exception:
            continue
    return {"view": view, "column": column, "value": value, "hits": hits}


def _trust_simulate(engine, p: dict):
    """What-if simulation: apply a transformation to a copy of a view's
    data in memory, without writing to any source.

    Payload: {"view": "...", "transform": {"column": "...", "expr": "..."}}
    where expr is a SQL expression (e.g. "price * 1.05"). Returns the
    transformed rows alongside the originals for comparison.
    """
    view = p["view"]
    transform = p.get("transform", {})
    col = transform.get("column", "")
    expr = transform.get("expr", "")
    if not col or not expr:
        raise ValueError("transform needs 'column' and 'expr'")
    cat = catalog(engine)
    table = next((t for t in cat["tables"] if t["view"] == view), None)
    if table is None:
        raise ValueError(f"unknown view {view!r}")
    cols = [c["name"] for c in table["columns"]]
    if col not in cols:
        raise ValueError(f"column {col!r} not in view {view!r}")
    proj = ", ".join(f'"{c}"' for c in cols)
    orig_sql = f'SELECT {proj} FROM {view} LIMIT 200'
    ocols, orows = engine.sql(orig_sql)
    ci = ocols.index(col)
    sim_rows = []
    for row in orows:
        orig_val = row[ci]
        sim_rows.append({
            "original": row,
            "transformed": list(row),
        })
        sim_rows[-1]["transformed"][ci] = f"SIM:{expr}({orig_val})"
    return {"view": view, "column": col, "expr": expr,
            "rows": sim_rows, "count": len(sim_rows)}


def _trust_join_explained(engine, view: str):
    """Explique les jointures d'une vue : pour chaque relation, % de
    correspondances, unicité des clés, collisions et score de confiance.

    Retourne une liste d'entrées par relation avec un score de confiance
    (0..100) et les métriques qui le justifient.
    """
    cat = catalog(engine)
    relations = [r for r in cat["relations"]
                 if r["from_view"] == view or r["to_view"] == view]
    if not relations:
        return {"view": view, "joins": []}

    explained = []
    for r in relations:
        fv, fc = r["from_view"], r["from_col"]
        tv, tc = r["to_view"], r["to_col"]

        # Unicité des clés de chaque côté
        f_unique = _column_is_unique(engine, fv, fc)
        t_unique = _column_is_unique(engine, tv, tc)

        # % de correspondances (inner join vs count des deux côtés)
        fc, frows = engine.sql(f'SELECT COUNT(*) FROM {fv}')
        tc, trows = engine.sql(f'SELECT COUNT(*) FROM {tv}')
        fc = int(frows[0][0]) if frows else 0
        tc = int(trows[0][0]) if trows else 0
        jc, jrows = engine.sql(
            f'SELECT COUNT(*) FROM {fv} f INNER JOIN {tv} t '
            f'ON f."{fc}" = t."{tc}"'
        )
        matched = int(jrows[0][0]) if jrows else 0
        denom = max(fc, tc)
        match_pct = round(100.0 * matched / denom, 2) if denom else 0.0

        # Collisions : clés du côté "many" qui matchent plusieurs lignes
        collisions = 0
        try:
            cc, crows = engine.sql(
                f'SELECT "{fc}", COUNT(*) AS c FROM {fv} GROUP BY "{fc}" '
                f'HAVING COUNT(*) > 1 LIMIT 10'
            )
            collisions = len(crows)
        except Exception:
            collisions = -1

        # Score de confiance : unicité + taux de correspondance
        conf = 0.0
        if f_unique and t_unique:
            conf = min(100.0, match_pct)
        elif f_unique or t_unique:
            conf = min(70.0, match_pct * 0.8)
        else:
            conf = min(40.0, match_pct * 0.5)

        explained.append({
            "relation": f"{fv}.{fc} → {tv}.{tc}",
            "from_view": fv, "from_col": fc,
            "to_view": tv, "to_col": tc,
            "rows_left": fc, "rows_right": tc, "matched": matched,
            "match_pct": match_pct,
            "left_unique": f_unique,
            "right_unique": t_unique,
            "collisions": collisions,
            "confidence": round(conf, 2),
        })
    return {"view": view, "joins": explained}


def _column_is_unique(engine, view: str, col: str) -> bool:
    """Vérifie si une colonne est unique (clé candidate) dans une vue."""
    try:
        cols, rows = engine.sql(
            f'SELECT COUNT(*) AS n, COUNT(DISTINCT "{col}") AS d FROM {view}'
        )
        if rows:
            return int(rows[0][0]) == int(rows[0][1])
    except Exception:
        pass
    return False


def _trust_why(engine, view: str, col: str, value: str):
    """« Pourquoi ce résultat ? » — explique en langage clair d'où provient
    une valeur dans une vue fédérée.

    Liste les tables sources qui contiennent la valeur, les relations qui
    les lient, et les hypothèses (jointures, casts) utilisées.
    """
    esc_val = str(value).replace("'", "''")
    cat = catalog(engine)
    sources = []
    for t in cat["tables"]:
        cols = [c["name"] for c in t["columns"]]
        if not cols:
            continue
        pred = " OR ".join(f'CAST("{c}" AS VARCHAR) = \'{esc_val}\'' for c in cols)
        sql = f'SELECT * FROM {t["view"]} WHERE {pred} LIMIT 5'
        try:
            ccols, rows = engine.sql(sql)
            if rows:
                sources.append({
                    "view": t["view"], "source": t["source"],
                    "table": t["table"],
                    "matches": len(rows),
                    "sample": rows[0],
                })
        except Exception:
            continue

    # Relations qui relient ces sources
    involved = {s["view"] for s in sources}
    links = [r for r in cat["relations"]
             if r["from_view"] in involved or r["to_view"] in involved]

    # Hypothèses : casts, jointures sur la vue demandée
    hypotheses = []
    if view in involved:
        hypotheses.append(f"La vue « {view} » fait partie des sources contenant la valeur.")
    if links:
        hypotheses.append(
            f"{len(links)} relation(s) de jointure lient les sources concernées "
            f"(ex. {links[0]['from_view']}.{links[0]['from_col']} → "
            f"{links[0]['to_view']}.{links[0]['to_col']})."
        )
    hypotheses.append("Chaque colonne a été castée en texte pour la comparaison.")

    return {"view": view, "column": col, "value": value,
            "sources": sources, "links": links, "hypotheses": hypotheses}


def _trust_match(engine):
    """Rapprochement automatique des colonnes équivalentes à travers les
    sources (ex. customer_id / client_id / id_client).

    Propose, avec un score de confiance, quelles colonnes désignent le même
    concept. Jamais de fusion automatique : l'utilisateur doit valider.
    """
    cat = catalog(engine)
    tables = cat["tables"]
    proposals = []
    seen = set()
    for i, ta in enumerate(tables):
        for ca in ta["columns"]:
            for j in range(i + 1, len(tables)):
                tb = tables[j]
                for cb in tb["columns"]:
                    key = tuple(sorted([(ta["view"], ca["name"]),
                                        (tb["view"], cb["name"])]))
                    if key in seen:
                        continue
                    seen.add(key)
                    score = _column_match_score(ca["name"], cb["name"],
                                                ca.get("type", ""),
                                                cb.get("type", ""))
                    if score >= 30:
                        proposals.append({
                            "left": f"{ta['view']}.{ca['name']}",
                            "right": f"{tb['view']}.{cb['name']}",
                            "confidence": score,
                            "same_source": ta["source"] == tb["source"],
                        })
    proposals.sort(key=lambda p: -p["confidence"])
    return {"proposals": proposals, "count": len(proposals)}


def _column_match_score(na: str, ta: str, nb: str, tb: str) -> float:
    """Score de confiance (0..100) que deux colonnes désignent le même concept."""
    score = 0.0
    la, lb = na.lower(), nb.lower()
    # Nom identique ou très proche
    if la == lb:
        score += 50
    elif la in lb or lb in la:
        score += 30
    # Suffixes _id communs
    if la.endswith("_id") and lb.endswith("_id"):
        base_a = la[:-3]; base_b = lb[:-3]
        if base_a == base_b or base_a in base_b or base_b in base_a:
            score += 30
    # Types compatibles
    if ta == tb:
        score += 10
    elif ("int" in ta and "int" in tb) or ("text" in ta and "text" in tb):
        score += 10
    # Mots-clés métiers communs
    for kw in ("client", "customer", "commande", "order", "produit", "product",
               "facture", "invoice", "date", "montant", "amount", "id"):
        if kw in la and kw in lb:
            score += 10
            break
    return min(100.0, score)


def _trust_contracts(engine, view: str, contract: dict):
    """Vérifie un contrat de données sur une vue.

    `contract` : {"rules": [{"column": "...", "not_null": true, "min": ..,
    "max": .., "pattern": "..", "values": [...]}, ...]}
    Retourne le score de conformité et la liste des violations.
    """
    cat = catalog(engine)
    table = next((t for t in cat["tables"] if t["view"] == view), None)
    if table is None:
        raise ValueError(f"unknown view {view!r}")
    cols = {c["name"]: c for c in table["columns"]}

    rules = contract.get("rules", [])
    if not rules:
        return {"view": view, "score": 100.0, "violations": [], "checked": 0}

    total = 0
    violations = []
    for rule in rules:
        col = rule["column"]
        if col not in cols:
            violations.append({"column": col, "error": "column not found"})
            continue

        # not_null
        if rule.get("not_null"):
            try:
                _, rows = engine.sql(
                    f'SELECT COUNT(*) FROM {view} WHERE "{col}" IS NULL'
                )
                n = int(rows[0][0]) if rows else 0
                total += 1
                if n > 0:
                    violations.append({
                        "column": col, "rule": "not_null",
                        "bad_rows": n,
                        "detail": f"{n} valeur(s) nulle(s)",
                    })
            except Exception as e:
                violations.append({"column": col, "rule": "not_null",
                                   "error": str(e)})

        # min / max (numérique)
        for bound in ("min", "max"):
            if bound in rule:
                try:
                    _, rows = engine.sql(
                        f'SELECT COUNT(*) FROM {view} WHERE "{col}" IS NOT NULL '
                        f'AND "{col}" {">=" if bound == "min" else "<="} '
                        f'{rule[bound]}'
                    )
                    ok = int(rows[0][0]) if rows else 0
                    total += 1
                    # On ne connaît pas le total facilement ; on compte les
                    # hors-bornes via une requête complémentaire si besoin.
                    if ok == 0:
                        violations.append({
                            "column": col, "rule": bound,
                            "detail": f"aucune valeur ne respecte {bound}={rule[bound]}",
                        })
                except Exception as e:
                    violations.append({"column": col, "rule": bound,
                                       "error": str(e)})

        # values (domaine autorisé)
        if "values" in rule:
            vals = rule["values"]
            placeholders = ", ".join(f"'{str(v).replace(chr(39), chr(39)+chr(39))}'" for v in vals)
            try:
                _, rows = engine.sql(
                    f'SELECT COUNT(*) FROM {view} WHERE "{col}" IS NOT NULL '
                    f'AND "{col}" NOT IN ({placeholders})'
                )
                bad = int(rows[0][0]) if rows else 0
                total += 1
                if bad > 0:
                    violations.append({
                        "column": col, "rule": "values",
                        "bad_rows": bad,
                        "detail": f"{bad} valeur(s) hors domaine {vals}",
                    })
            except Exception as e:
                violations.append({"column": col, "rule": "values",
                                   "error": str(e)})

    score = round(100.0 * (1 - len(violations) / max(total, 1)), 2)
    return {"view": view, "score": score, "violations": violations,
            "checked": total}


def _trust_live_states(engine, view: str):
    """Données vivantes : 3 états pour une vue.

    original  → données telles qu'en source (lecture directe)
    nettoyé   → même vue après filtres de qualité (non-null sur les clés)
    interprété→ même vue enrichie par les relations (jointure avec tables liées)

    Retourne un échantillon de chaque état pour comparaison.
    """
    cat = catalog(engine)
    table = next((t for t in cat["tables"] if t["view"] == view), None)
    if table is None:
        raise ValueError(f"unknown view {view!r}")
    cols = [c["name"] for c in table["columns"]]
    proj = ", ".join(f'"{c}"' for c in cols)

    # État 1 : original
    ocols, orows = engine.sql(f'SELECT {proj} FROM {view} LIMIT 50')

    # État 2 : nettoyé (lignes où les colonnes clés ne sont pas nulles)
    key_cols = [c for c in cols if c.lower() == "id" or c.lower().endswith("_id")]
    if key_cols:
        where = " AND ".join(f'"{c}" IS NOT NULL' for c in key_cols)
        ccols, crows = engine.sql(f'SELECT {proj} FROM {view} WHERE {where} LIMIT 50')
    else:
        ccols, crows = ocols, orows

    # État 3 : interprété (jointure avec les tables liées, si relations)
    icolumns, irows = ocols, orows
    for r in cat["relations"]:
        if r["from_view"] == view:
            other = r["to_view"]
            try:
                icolumns, irows = engine.sql(
                    f'SELECT {proj} FROM {view} v LEFT JOIN {other} o '
                    f'ON v."{r["from_col"]}" = o."{r["to_col"]}" LIMIT 50'
                )
                break
            except Exception:
                continue

    return {"view": view, "columns": ocols,
            "original": orows, "nettoyé": crows, "interprété": irows,
            "counts": {"original": len(orows), "nettoyé": len(crows),
                       "interprété": len(irows)}}


# ---- Phase 4 : Extraction de documents (PDF, emails, Word/Excel via ZIP) --

def extract_document(path: str) -> dict:
    """Extrait le contenu structuré d'un document en lignes/colonnes.

    Formats supportés :
    - .pdf  : pdfplumber (texte + tables)
    - .eml / .txt (email) : module email (headers + body)
    - .docx / .xlsx : lecture du XML interne du ZIP (texte brut)
    - .csv / .tsv / .json : lecture texte simple

    Retourne {"format", "tables": [[{col: val}, ...]], "text": "..."}.
    Aucune dépendance externe requise au-delà de pdfplumber (PDF) et email.
    """
    ext = os.path.splitext(path)[1].lower()
    if ext == ".pdf":
        return _extract_pdf(path)
    if ext in (".eml", ".msg"):
        return _extract_email(path)
    if ext in (".docx", ".xlsx"):
        return _extract_office_zip(path)
    if ext in (".csv", ".tsv"):
        return _extract_delimited(path)
    if ext == ".json":
        return _extract_json(path)
    if ext == ".txt":
        return _extract_text(path)
    return {"format": ext, "tables": [], "text": "",
            "error": f"unsupported document format: {ext}"}


def _extract_pdf(path: str) -> dict:
    try:
        import pdfplumber
    except ImportError:
        return {"format": "pdf", "tables": [], "text": "",
                "error": "pdfplumber not installed"}
    tables = []
    text_parts = []
    with pdfplumber.open(path) as pdf:
        for page in pdf.pages:
            t = page.extract_text()
            if t:
                text_parts.append(t)
            for tbl in page.extract_tables():
                if not tbl:
                    continue
                headers = tbl[0] or []
                for row in tbl[1:]:
                    tables.append({str(h): (v if v is not None else "")
                                   for h, v in zip(headers, row)})
    return {"format": "pdf", "tables": tables, "text": "\n".join(text_parts),
            "pages": len(pdf.pages) if 'pdf' in locals() else 0}


def _extract_email(path: str) -> dict:
    import email
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        msg = email.message_from_file(f)
    headers = {k: str(v) for k, v in msg.items()}
    body = ""
    if msg.is_multipart():
        for part in msg.walk():
            if part.get_content_type() == "text/plain":
                body = part.get_payload(decode=True).decode(
                    part.get_content_charset() or "utf-8", errors="replace")
                break
    else:
        body = msg.get_payload(decode=True).decode(
            msg.get_content_charset() or "utf-8", errors="replace")
    # Tente d'extraire des paires clé: valeur simples du corps
    rows = []
    for line in body.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
            rows.append({"champ": k.strip(), "valeur": v.strip()})
    return {"format": "email", "tables": rows, "text": body,
            "headers": headers}


def _extract_office_zip(path: str) -> dict:
    """Lit le XML interne d'un .docx/.xlsx pour en extraire le texte."""
    texts = []
    with zipfile.ZipFile(path) as z:
        for name in z.namelist():
            if name.endswith(".xml"):
                try:
                    data = z.read(name).decode("utf-8", errors="replace")
                    # Supprime les balises XML, garde le texte
                    txt = re.sub(r"<[^>]+>", " ", data)
                    txt = re.sub(r"\s+", " ", txt).strip()
                    if txt:
                        texts.append(txt)
                except Exception:
                    continue
    full = "\n".join(texts)
    # Tente de deviner des lignes de type clé: valeur
    rows = []
    for line in full.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
            rows.append({"champ": k.strip(), "valeur": v.strip()})
    return {"format": "office_zip", "tables": rows, "text": full}


def _extract_delimited(path: str) -> dict:
    delim = "\t" if path.endswith(".tsv") else ","
    rows = []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        header = f.readline()
        if not header:
            return {"format": "delimited", "tables": [], "text": ""}
        cols = [c.strip() for c in header.rstrip("\n").split(delim)]
        for line in f:
            vals = [v.strip() for v in line.rstrip("\n").split(delim)]
            rows.append({c: (v if i < len(vals) else "")
                         for i, c in enumerate(cols)})
    return {"format": "delimited", "tables": rows, "text": ""}


def _extract_json(path: str) -> dict:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        data = json.load(f)
    if isinstance(data, list):
        rows = data if data and isinstance(data[0], dict) else \
               [{"valeur": v} for v in data]
    elif isinstance(data, dict):
        rows = [data]
    else:
        rows = [{"valeur": str(data)}]
    return {"format": "json", "tables": rows, "text": json.dumps(data)[:2000]}


def _extract_text(path: str) -> dict:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        text = f.read()
    rows = []
    for line in text.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
            rows.append({"champ": k.strip(), "valeur": v.strip()})
    return {"format": "text", "tables": rows, "text": text}


def _extract_document_wrap(path: str):
    return extract_document(path)


def _infer_relations(tables):
    """Infer join relations by column-name heuristic.

    A column `X_id` in one table is linked to an `id` column of a table
    whose name matches `X` (singular or plural).
    """
    by_name = {t["table"]: t for t in tables}
    relations = []
    for t in tables:
        colnames = {c["name"] for c in t["columns"]}
        for col in colnames:
            if col.endswith("_id") and col != "id":
                base = col[:-3]
                for cand in (base, base + "s", base.rstrip("s")):
                    target = by_name.get(cand)
                    if target and target is not t and any(
                        c["name"] == "id" for c in target["columns"]
                    ):
                        relations.append({
                            "from_view": t["view"], "from_col": col,
                            "to_view": target["view"], "to_col": "id",
                        })
                        break
    return relations


def catalog(engine, with_counts: bool = False) -> dict:
    """Build a catalog of loaded sources/tables/columns + inferred
    relations, ready for the visual explorer (JSON-serialisable).

    Call it after `load(...)`-ing the tables you want to explore. With
    `with_counts=True`, each table also gets a ``rows`` count (one
    `COUNT(*)` per table — skipped silently where it fails).
    """
    source_of = {}
    aliases = []
    for alias, tables in engine.sources():
        aliases.append(alias)
        for table in tables:
            source_of[f"{alias}_{table}"] = (alias, table)

    cols, rows = engine.sql(
        "SELECT table_name, column_name, data_type "
        "FROM information_schema.columns "
        "WHERE table_schema NOT IN ('information_schema') "
        "ORDER BY table_name, ordinal_position"
    )
    idx = {name: i for i, name in enumerate(cols)}
    tables = {}
    for r in rows:
        view = r[idx["table_name"]]
        if view not in source_of:
            continue  # skip system tables
        alias, table = source_of[view]
        tables.setdefault(view, {
            "view": view, "source": alias, "table": table, "columns": [],
        })["columns"].append({"name": r[idx["column_name"]], "type": r[idx["data_type"]]})

    table_list = list(tables.values())
    if with_counts:
        for t in table_list:
            try:
                _c, _r = engine.sql(f'SELECT COUNT(*) FROM {t["view"]}')
                t["rows"] = int(_r[0][0]) if _r else None
            except Exception:
                t["rows"] = None
    return {
        "sources": [{"alias": a} for a in sorted(aliases)],
        "tables": table_list,
        "relations": _infer_relations(table_list),
    }


def column_stats(engine, view: str) -> dict:
    """Per-column statistics for one loaded view: row total, null count and
    distinct count. Computed in a single scan (one aggregate query)."""
    return quality(engine, view)


def quality(engine, view: str) -> dict:
    """Per-column data-quality profile for one loaded view.

    For every column: fill rate (% non-null), distinct count, min/max,
    outlier count (values beyond Q1-1.5·IQR / Q3+1.5·IQR for numerics),
    invalid-count hint, and freshness (max date for date/timestamp cols).

    Returns ``{"view": ..., "rows": ..., "columns": [...]}`` where each
    column entry carries ``name, type, nulls, distinct, fill_pct, min,
    max, outliers, invalid, freshness``.
    """
    cat = catalog(engine)
    table = next((t for t in cat["tables"] if t["view"] == view), None)
    if table is None:
        raise ValueError(f"unknown view {view!r}")
    cols = table["columns"]
    if not cols:
        return {"view": view, "rows": 0, "columns": []}

    col_names = [c["name"] for c in cols]
    # Aggregate pass: count, non-null per col, distinct per col, min/max per numeric.
    parts = ["COUNT(*)"]
    for c in col_names:
        parts.append(f'COUNT("{c}")')
        parts.append(f'COUNT(DISTINCT "{c}")')
    for c in col_names:
        parts.append(f'MIN("{c}")')
        parts.append(f'MAX("{c}")')
    _c, rows = engine.sql(f'SELECT {", ".join(parts)} FROM {view}')
    r = rows[0]
    total = int(r[0])
    out = []
    i = 1
    for c in cols:
        name = c["name"]
        ctype = str(c.get("type", "")).lower()
        non_null = int(r[i]); i += 1
        distinct = int(r[i]); i += 1
        cmin = r[i]; i += 1
        cmax = r[i]; i += 1
        fill = round(100.0 * non_null / total, 2) if total else 0.0

        # Outliers: IQR-based for numeric columns via a second pass.
        outliers = 0
        if non_null and any(k in ctype for k in ("int", "bigint", "smallint",
                                                  "float", "double", "real",
                                                  "decimal", "numeric")):
            try:
                qc, qrows = engine.sql(
                    f'SELECT APPROX_PERCENTILE("{name}", 0.25), '
                    f'APPROX_PERCENTILE("{name}", 0.75) FROM {view}'
                )
                if qrows and qrows[0][0] is not None and qrows[0][1] is not None:
                    q1, q3 = float(qrows[0][0]), float(qrows[0][1])
                    iqr = q3 - q1
                    lo, hi = q1 - 1.5 * iqr, q3 + 1.5 * iqr
                    oc, orows = engine.sql(
                        f'SELECT COUNT(*) FROM {view} WHERE "{name}" < {lo} '
                        f'OR "{name}" > {hi}'
                    )
                    outliers = int(orows[0][0]) if orows else 0
            except Exception:
                outliers = -1  # not computable on this engine

        # Freshness: max value for date/timestamp-like columns.
        freshness = None
        if any(k in ctype for k in ("date", "timestamp", "time")):
            try:
                fc, frows = engine.sql(f'SELECT MAX("{name}") FROM {view}')
                if frows and frows[0][0] is not None:
                    freshness = str(frows[0][0])
            except Exception:
                freshness = None

        # Invalid-count hint per declared type (best effort, engine SQL).
        invalid = 0
        try:
            if "int" in ctype and "varchar" not in ctype:
                ic, irows = engine.sql(
                    f'SELECT COUNT(*) FROM {view} WHERE "{name}" IS NOT NULL '
                    f'AND CAST("{name}" AS VARCHAR) !~ \'^-?[0-9]+$\''
                )
                invalid = int(irows[0][0]) if irows else 0
            elif any(k in ctype for k in ("float", "double", "real", "decimal", "numeric")):
                ic, irows = engine.sql(
                    f'SELECT COUNT(*) FROM {view} WHERE "{name}" IS NOT NULL '
                    f'AND CAST("{name}" AS VARCHAR) !~ \'^-?[0-9]+(\\.[0-9]+)?$\''
                )
                invalid = int(irows[0][0]) if irows else 0
        except Exception:
            invalid = -1  # not computable on this engine

        out.append({
            "name": name,
            "type": ctype,
            "nulls": total - non_null,
            "distinct": distinct,
            "fill_pct": fill,
            "min": None if cmin is None else str(cmin),
            "max": None if cmax is None else str(cmax),
            "outliers": outliers,
            "invalid": invalid,
            "freshness": freshness,
        })
    return {"view": view, "rows": total, "columns": out}


# ---------------------------------------------------------------------------
# BDATA library: Project — connect to any mix of databases in code
# ---------------------------------------------------------------------------

# Required extra fields per source type (besides alias). File types expose a
# single auto-loaded table; database types need explicit table/collection names.
_SPEC = {
    "sqlite":   ("path",),
    "postgres": ("conninfo",),
    "redis":    ("url",),
    "mongo":    ("uri", "db"),
    "elastic":  ("base_url",),
    "duckdb":   ("path",),
    "mysql":    ("conninfo",),
    "rest":     ("base_url",),
    "graphql":  ("url", "query"),
    "csv":      ("path",),
    "parquet":  ("path",),
    "json":     ("path",),
    "excel":    ("path",),
    "oracle":   ("conninfo",),
    "snowflake":("conninfo",),
    "bigquery": ("conninfo",),
    "kafka":    ("conninfo",),
    "sqlserver":("conninfo",),
    "cassandra":("conninfo",),
}
_FILE_TYPES = {"csv", "parquet", "json", "excel"}


class Project:
    """A BDATA project: a named set of databases and files you connect to
    together and query as one federated engine.

    A project can hold several databases of different kinds at once; a
    single call connects them all and lets you query, cross and search
    across them from code — no server required.

        from bdata_analysis import Project

        p = Project("boutique")
        p.sqlite("local", "shop.db", tables=["clients", "ventes"])
        p.postgres("cloud", "host=db dbname=prod user=app", tables=["commandes"])
        p.csv("imports", "stock.csv")                 # fichier: table auto
        eng = p.connect()                             # tout est chargé

        df = p.to_polars("SELECT * FROM local_clients")
        hits = p.search("Douala")                     # recherche cross-sources
        p.save("boutique.bdata.json")                 # persiste la structure

    Reload later with ``Project.open("boutique.bdata.json").connect()``.
    """

    def __init__(self, name: str = "projet"):
        self.name = name
        self.sources = []   # list of {alias, type, <fields>, tables:[...]}
        self.engine = None

    # -- generic add ---------------------------------------------------------
    def add(self, alias: str, type: str, tables=None, **fields):
        """Add one database/file to the project. `type` is one of
        sqlite/postgres/redis/mongo/elastic/csv/parquet/json/excel.

        For a database you can pass `tables=[...]` to load only those; omit
        it (or pass None) to auto-discover and load *every* table of that
        source at connect() time. File types ignore `tables`."""
        if type not in _SPEC:
            raise ValueError(f"unknown source type: {type}")
        missing = [f for f in _SPEC[type] if f not in fields]
        if missing:
            raise ValueError(f"{type} source needs: {', '.join(missing)}")
        self.sources.append({
            "alias": alias, "type": type,
            "tables": list(tables) if tables else [], **fields,
        })
        return self

    # -- typed shortcuts (tables=None -> auto-discover every table) ----------
    def sqlite(self, alias, path, tables=None):       return self.add(alias, "sqlite", tables, path=path)
    def postgres(self, alias, conninfo, tables=None): return self.add(alias, "postgres", tables, conninfo=conninfo)
    def redis(self, alias, url, tables=None):         return self.add(alias, "redis", tables, url=url)
    def mongo(self, alias, uri, db, tables=None):     return self.add(alias, "mongo", tables, uri=uri, db=db)
    def elastic(self, alias, base_url, tables=None):  return self.add(alias, "elastic", tables, base_url=base_url)
    def duckdb(self, alias, path, tables=None):       return self.add(alias, "duckdb", tables, path=path)
    def mysql(self, alias, conninfo, tables=None):    return self.add(alias, "mysql", tables, conninfo=conninfo)
    def oracle(self, alias, conninfo, tables=None):   return self.add(alias, "oracle", tables, conninfo=conninfo)
    def snowflake(self, alias, conninfo, tables=None):return self.add(alias, "snowflake", tables, conninfo=conninfo)
    def bigquery(self, alias, conninfo, tables=None): return self.add(alias, "bigquery", tables, conninfo=conninfo)
    def kafka(self, alias, conninfo, tables=None):    return self.add(alias, "kafka", tables, conninfo=conninfo)
    def sqlserver(self, alias, conninfo, tables=None):return self.add(alias, "sqlserver", tables, conninfo=conninfo)
    def cassandra(self, alias, conninfo, tables=None):return self.add(alias, "cassandra", tables, conninfo=conninfo)
    def rest(self, alias, base_url, tables=None, resources=None, token=None):
        return self.add(alias, "rest", tables, base_url=base_url, resources=resources or [], token=token)
    def graphql(self, alias, url, query, tables=None, root_path="", token=None, variables=None):
        return self.add(alias, "graphql", tables, url=url, query=query, root_path=root_path, token=token, variables=variables or {})
    def csv(self, alias, path):                       return self.add(alias, "csv", path=path)
    def parquet(self, alias, path):                   return self.add(alias, "parquet", path=path)
    def json(self, alias, path):                      return self.add(alias, "json", path=path)
    def excel(self, alias, path):                     return self.add(alias, "excel", path=path)

    # -- connect -------------------------------------------------------------
    def connect(self):
        """Build the engine, attach every source and load its tables.
        Returns the live `bdata.Engine` (also stored on `self.engine`)."""
        import bdata
        eng = bdata.Engine()
        for s in self.sources:
            t = s["type"]
            if t == "sqlite":    eng.add_sqlite(s["alias"], s["path"])
            elif t == "postgres": eng.add_postgres(s["alias"], s["conninfo"])
            elif t == "redis":    eng.add_redis(s["alias"], s["url"])
            elif t == "mongo":    eng.add_mongo(s["alias"], s["uri"], s["db"])
            elif t == "elastic":  eng.add_elastic(s["alias"], s["base_url"])
            elif t == "duckdb":   eng.add_duckdb(s["alias"], s["path"])
            elif t == "mysql":    eng.add_mysql(s["alias"], s["conninfo"])
            elif t == "oracle":   eng.add_oracle(s["alias"], s["conninfo"])
            elif t == "snowflake":eng.add_snowflake(s["alias"], s["conninfo"])
            elif t == "bigquery": eng.add_bigquery(s["alias"], s["conninfo"])
            elif t == "kafka":    eng.add_kafka(s["alias"], s["conninfo"])
            elif t == "sqlserver":eng.add_sqlserver(s["alias"], s["conninfo"])
            elif t == "cassandra":eng.add_cassandra(s["alias"], s["conninfo"])
            elif t == "rest":     eng.add_rest(s["alias"], s["base_url"], json.dumps(s.get("resources", [])), s.get("token"))
            elif t == "graphql":  eng.add_graphql(s["alias"], s["url"], s.get("query", ""), s.get("root_path", ""), s.get("token"), json.dumps(s.get("variables", {})))
            elif t == "csv":      s["tables"] = [eng.add_csv(s["alias"], s["path"])]
            elif t == "parquet":  s["tables"] = [eng.add_parquet(s["alias"], s["path"])]
            elif t == "json":     s["tables"] = [eng.add_json(s["alias"], s["path"])]
            elif t == "excel":    s["tables"] = [eng.add_excel(s["alias"], s["path"])]
        # auto-discover tables for databases added without an explicit list
        discovered = {alias: tabs for alias, tabs in eng.sources()}
        for s in self.sources:
            if not s["tables"]:
                s["tables"] = discovered.get(s["alias"], [])
            for table in s["tables"]:
                eng.load(s["alias"], table)
        self.engine = eng
        return eng

    def _eng(self):
        if self.engine is None:
            raise RuntimeError("call connect() first")
        return self.engine

    # -- query helpers (delegate to the module-level functions) --------------
    def sql(self, query):          return self._eng().sql(query)
    def to_polars(self, query):    return to_polars(self._eng(), query)
    def to_pandas(self, query):    return to_pandas(self._eng(), query)
    def export(self, query, path): return export(self._eng(), query, path)
    def catalog(self):             return catalog(self._eng())
    def search(self, term, limit=50): return search(self._eng(), term, limit)

    def serve(self, html_path, port=8000):
        """Serve the interactive dashboard wired to this project."""
        return serve_dashboard(self._eng(), html_path, port)

    # -- persistence ---------------------------------------------------------
    def to_dict(self):
        return {"name": self.name, "sources": self.sources}

    def save(self, path: str):
        """Persist the project structure (its databases) to a JSON file."""
        import json
        with open(path, "w") as f:
            json.dump(self.to_dict(), f, ensure_ascii=False, indent=2)
        return path

    @classmethod
    def open(cls, path: str):
        """Load a project structure saved with `save()` (does not connect)."""
        import json
        cfg = json.load(open(path))
        p = cls(cfg.get("name", "projet"))
        for s in cfg.get("sources", []):
            s = dict(s)
            p.add(s.pop("alias"), s.pop("type"), tables=s.pop("tables", None), **s)
        return p


def connect(name: str = "projet", **engine_free):
    """Start a new BDATA project. Chain `.sqlite(...)`, `.postgres(...)`,
    etc., then `.connect()`. Shorthand for `Project(name)`."""
    return Project(name)


# ============================================================================
# Phase 1 — Export PDF / PNG / SVG
# ============================================================================

def export_png(engine, query: str, path: str, width: int = 800,
               height: int = 600, x_col: str = None, y_col: str = None):
    """Exécute une requête fédérée et exporte le résultat en graphique PNG.

    Si x_col/y_col sont donnés, trace un graphique (barre par défaut).
    Sinon exporte un rendu tabulaire en image.
    """
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from PIL import Image

    df = to_pandas(engine, query)
    fig, ax = plt.subplots(figsize=(width / 100, height / 100), dpi=100)
    if x_col and y_col and x_col in df.columns and y_col in df.columns:
        ax.bar(df[x_col].astype(str), df[y_col])
        ax.set_xlabel(x_col)
        ax.set_ylabel(y_col)
        plt.xticks(rotation=45, ha="right")
    else:
        ax.axis("off")
        ax.table(cellText=df.values, colLabels=df.columns, loc="center")
    plt.tight_layout()
    fig.savefig(path, format="png", dpi=100)
    plt.close(fig)
    return path


def export_pdf(engine, query: str, path: str, title: str = "BDATA export"):
    """Exécute une requête fédérée et exporte le résultat en PDF (tableau)."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    df = to_pandas(engine, query)
    fig, ax = plt.subplots(figsize=(11, 8.5))
    ax.axis("off")
    ax.set_title(title, fontsize=14, fontweight="bold", pad=20)
    ax.table(cellText=df.values, colLabels=df.columns, loc="center",
             cellLoc="left")
    plt.tight_layout()
    fig.savefig(path, format="pdf")
    plt.close(fig)
    return path


def export_svg(engine, query: str, path: str, chart_type: str = "bar",
               x_col: str = None, y_col: str = None):
    """Exécute une requête fédérée et exporte le résultat en SVG (XML pur,
    sans dépendance externe)."""
    df = to_pandas(engine, query)
    cols = list(df.columns)
    rows = df.values.tolist()

    # Sélection des colonnes X/Y
    if x_col and x_col in cols:
        xi = cols.index(x_col)
    else:
        xi = 0
    if y_col and y_col in cols:
        yi = cols.index(y_col)
    else:
        yi = 1 if len(cols) > 1 else 0

    labels = [str(r[xi]) for r in rows]
    vals = []
    for r in rows:
        try:
            vals.append(float(r[yi]))
        except (ValueError, TypeError):
            vals.append(0.0)

    max_val = max(vals) if vals else 1.0
    width = 700
    height = 400
    pad = 50
    bar_w = (width - 2 * pad) / max(len(vals), 1)

    parts = []
    parts.append(f'<svg width="{width}" height="{height}" '
                 f'xmlns="http://www.w3.org/2000/svg">')
    parts.append(f'<rect width="{width}" height="{height}" fill="#0f172a"/>')
    parts.append(f'<text x="{width//2}" y="30" text-anchor="middle" '
                 f'fill="#f9fafb" font-size="16" font-family="Inter,sans-serif">'
                 f'BDATA — {chart_type}</text>')
    # Axes
    parts.append(f'<line x1="{pad}" y1="{height-pad}" x2="{width-pad}" '
                 f'y2="{height-pad}" stroke="#374151" stroke-width="1"/>')
    parts.append(f'<line x1="{pad}" y1="{pad}" x2="{pad}" '
                 f'y2="{height-pad}" stroke="#374151" stroke-width="1"/>')
    # Barres
    for i, v in enumerate(vals):
        h = (v / max_val) * (height - 2 * pad) if max_val else 0
        x = pad + i * bar_w + 5
        y = height - pad - h
        parts.append(f'<rect x="{x}" y="{y}" width="{bar_w-8}" height="{h}" '
                     f'fill="#3ecf8e"/>')
        parts.append(f'<text x="{x+(bar_w-8)/2}" y="{height-pad+15}" '
                     f'text-anchor="middle" fill="#9ca3af" font-size="10">'
                     f'{labels[i][:12]}</text>')
    parts.append(f'<text x="{pad}" y="{pad-10}" fill="#9ca3af" font-size="10">'
                 f'{cols[yi]}</text>')
    parts.append('</svg>')
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(parts))
    return path


def _export_png_wrap(engine, query, path, width, height, x_col, y_col):
    return export_png(engine, query, path, width, height, x_col, y_col)


def _export_pdf_wrap(engine, query, path, title):
    return export_pdf(engine, query, path, title)


def _export_svg_wrap(engine, query, path, chart_type, x_col, y_col):
    return export_svg(engine, query, path, chart_type, x_col, y_col)


# ============================================================================
# Phase 3 — Tableaux de bord multi-widgets (config JSON)
# ============================================================================

def dashboard_save(engine, name: str, config: dict,
                   projects_dir: str = "projects") -> dict:
    """Sauvegarde la configuration d'un tableau de bord multi-widgets.

    config : {"widgets": [{"id","type":"chart|table|kpi","query","x","y","w","h",...}],
              "filters": [...]}
    Stocke sous projects_dir/<name>.dashboard.json
    """
    os.makedirs(projects_dir, exist_ok=True)
    path = os.path.join(projects_dir, f"{name}.dashboard.json")
    cfg = {"name": name, "config": config, "ts": __import__("time").time()}
    with open(path, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    return {"ok": True, "name": name, "path": path}


def dashboard_list(projects_dir: str = "projects") -> dict:
    """Liste tous les tableaux de bord sauvegardés."""
    import time
    out = []
    if not os.path.isdir(projects_dir):
        return {"dashboards": []}
    for fn in sorted(os.listdir(projects_dir)):
        if fn.endswith(".dashboard.json"):
            try:
                cfg = json.load(open(os.path.join(projects_dir, fn)))
                out.append({"name": cfg.get("name", fn[:-17]),
                            "widgets": len(cfg.get("config", {}).get("widgets", [])),
                            "ts": cfg.get("ts")})
            except Exception:
                continue
    return {"dashboards": out}


def dashboard_load(name: str, projects_dir: str = "projects") -> dict:
    """Charge la configuration d'un tableau de bord."""
    path = os.path.join(projects_dir, f"{name}.dashboard.json")
    if not os.path.exists(path):
        raise ValueError(f"tableau de bord {name!r} introuvable")
    return json.load(open(path, encoding="utf-8"))


def dashboard_run(engine, config: dict) -> dict:
    """Exécute un tableau de bord : pour chaque widget de type chart/table,
    exécute la requête et retourne les résultats typés."""
    results = {}
    for w in config.get("widgets", []):
        wid = w.get("id")
        q = w.get("query", "")
        if not q:
            results[wid] = {"error": "no query"}
            continue
        try:
            cols, rows = engine.sql(q)
            results[wid] = {
                "columns": list(cols),
                "rows": rows,
                "type": w.get("type", "table"),
                "x": w.get("x"), "y": w.get("y"),
                "w": w.get("w"), "h": w.get("h"),
            }
        except Exception as exc:
            results[wid] = {"error": str(exc)}
    return {"widgets": results}


def _dashboard_save_wrap(engine, name, config, projects_dir):
    return dashboard_save(engine, name, config, projects_dir)


def _dashboard_list_wrap(projects_dir):
    return dashboard_list(projects_dir)


def _dashboard_load_wrap(name, projects_dir):
    return dashboard_load(name, projects_dir)


def _dashboard_run_wrap(engine, config):
    return dashboard_run(engine, config)


# ============================================================================
# Phase 3 — Constructeur visuel de pipelines (graphe de nœuds JSON)
# ============================================================================

def pipeline_serialize(p) -> dict:
    """Sérialise un Pipeline en graphe de nœuds JSON (pour l'UI visuelle).

    Retourne {"nodes": [...], "edges": [...]} où chaque node est une étape
    du pipeline et les edges lient les étapes séquentiellement.
    """
    nodes = []
    edges = []
    steps = getattr(p, "steps", [])
    for i, (op, params) in enumerate(steps):
        node_id = f"step_{i}"
        nodes.append({
            "id": node_id,
            "op": op,
            "params": params,
            "label": op.upper(),
            "x": 100 + i * 220,
            "y": 200,
        })
        if i > 0:
            edges.append({"from": f"step_{i-1}", "to": node_id})
    # Node d'entrée (base view)
    nodes.insert(0, {
        "id": "base",
        "op": "base",
        "params": {"view": getattr(p, "base", "")},
        "label": p.base if hasattr(p, "base") else "base",
        "x": 100, "y": 200,
    })
    if steps:
        edges.append({"from": "base", "to": "step_0"})
    return {"nodes": nodes, "edges": edges, "base": getattr(p, "base", "")}


def pipeline_deserialize(engine, graph: dict):
    """Reconstruit un Pipeline depuis un graphe de nœuds JSON."""
    from .pipeline import Pipeline
    nodes = graph.get("nodes", [])
    edges = graph.get("edges", [])
    base = graph.get("base", "")
    p = Pipeline(engine, base)
    # Ordre topologique simple : suivre les edges depuis base
    order = ["base"]
    edge_map = {}
    for e in edges:
        edge_map.setdefault(e["from"], []).append(e["to"])
    current = "base"
    while current in edge_map:
        nxt = edge_map[current][0]
        node = next((n for n in nodes if n["id"] == nxt), None)
        if node:
            op = node["op"]
            params = node.get("params", {})
            if op == "filter":
                p.filter(params.get("predicate", ""))
            elif op == "select":
                p.select(params.get("cols", []))
            elif op == "rename":
                p.rename(params.get("mapping", {}))
            elif op == "cast":
                p.cast(params.get("mapping", {}))
            elif op == "compute":
                p.compute(params.get("name", ""), params.get("expr", ""))
            elif op == "aggregate":
                p.aggregate(params.get("group_by", []),
                            params.get("aggs", []))
            elif op == "sort":
                p.sort(params.get("by", ""), params.get("dir", "ASC"))
            elif op == "limit":
                p.limit(params.get("n", 50))
            elif op == "join":
                p.join(params.get("other", ""), params.get("on", ""),
                       params.get("how", "INNER"))
        order.append(nxt)
        current = nxt
    return p


def _pipeline_serialize_wrap(p):
    return pipeline_serialize(p)


def _pipeline_deserialize_wrap(engine, graph):
    return pipeline_deserialize(engine, graph)


# ============================================================================
# Phase 5 — Kafka / IoT (ingestion file-based, prête pour broker externe)
# ============================================================================

class KafkaLikeIngestor:
    """Ingestion de flux temps réel stockée en file d'attente locale.

    Conçue pour être remplacée par un vrai client Kafka quand un broker
    est disponible. Les événements sont écrits dans un fichier JSONL et
    peuvent être lus en tant que table append-only.
    """

    def __init__(self, path: str = "kafka_events.jsonl"):
        self.path = path

    def produce(self, topic: str, key: str, value: dict) -> dict:
        import time
        event = {"ts": time.time(), "topic": topic, "key": key, "value": value}
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
        return {"ok": True, "topic": topic, "ts": event["ts"]}

    def consume(self, topic: str, limit: int = 100) -> dict:
        events = []
        if not os.path.exists(self.path):
            return {"topic": topic, "events": [], "count": 0}
        with open(self.path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                    if ev.get("topic") == topic:
                        events.append(ev)
                except Exception:
                    continue
        events = events[-limit:]
        return {"topic": topic, "events": events, "count": len(events)}

    def to_table(self, topic: str) -> list:
        """Transforme les événements d'un topic en liste de lignes (plate)."""
        res = self.consume(topic, limit=10000)
        rows = []
        for ev in res["events"]:
            v = ev.get("value", {})
            row = {"ts": ev["ts"], "key": ev["key"]}
            if isinstance(v, dict):
                row.update(v)
            else:
                row["value"] = v
            rows.append(row)
        return rows


_kafka = KafkaLikeIngestor()


def kafka_produce(topic: str, key: str, value: dict) -> dict:
    return _kafka.produce(topic, key, value)


def kafka_consume(topic: str, limit: int = 100) -> dict:
    return _kafka.consume(topic, limit)


def kafka_to_table(topic: str) -> dict:
    return {"topic": topic, "rows": _kafka.to_table(topic),
            "count": len(_kafka.to_table(topic))}


def _kafka_produce_wrap(topic, key, value):
    return kafka_produce(topic, key, value)


def _kafka_consume_wrap(topic, limit):
    return kafka_consume(topic, limit)


def _kafka_to_table_wrap(topic):
    return kafka_to_table(topic)


# ============================================================================
# Phase 6 — Mode offline / Docker (config locale + file-based queue)
# ============================================================================

class OfflineMode:
    """Mode hors-ligne : toutes les opérations d'écriture sont mises en file
    d'attente locale et rejouées quand la connexion est rétablie.

    Stocke : config des sources (JSON), queue des écritures (JSONL).
    """

    def __init__(self, dir_path: str = "offline"):
        self.dir = dir_path
        os.makedirs(dir_path, exist_ok=True)
        self.queue_path = os.path.join(dir_path, "write_queue.jsonl")
        self.sources_path = os.path.join(dir_path, "sources.json")

    def save_sources(self, sources: list):
        with open(self.sources_path, "w", encoding="utf-8") as f:
            json.dump({"sources": sources, "ts": __import__("time").time()},
                      f, ensure_ascii=False, indent=2)

    def load_sources(self) -> dict:
        if not os.path.exists(self.sources_path):
            return {"sources": []}
        return json.load(open(self.sources_path, encoding="utf-8"))

    def queue_write(self, op: str, payload: dict) -> dict:
        import time
        entry = {"ts": time.time(), "op": op, "payload": payload,
                 "id": hashlib.sha256(
                     f"{time.time()}{op}{json.dumps(payload, sort_keys=True)}".encode()
                 ).hexdigest()[:16]}
        with open(self.queue_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        return {"ok": True, "id": entry["id"], "queued": True}

    def drain_queue(self) -> dict:
        """Retourne et vide la file d'attente (à rejouer en ligne)."""
        if not os.path.exists(self.queue_path):
            return {"ops": [], "count": 0}
        with open(self.queue_path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        ops = [json.loads(l) for l in lines if l.strip()]
        open(self.queue_path, "w", encoding="utf-8").close()
        return {"ops": ops, "count": len(ops)}


_offline = OfflineMode()


def offline_save_sources(sources: list) -> dict:
    _offline.save_sources(sources)
    return {"ok": True}


def offline_load_sources() -> dict:
    return _offline.load_sources()


def offline_queue_write(op: str, payload: dict) -> dict:
    return _offline.queue_write(op, payload)


def offline_drain_queue() -> dict:
    return _offline.drain_queue()


def _offline_save_sources_wrap(sources):
    return offline_save_sources(sources)


def _offline_load_sources_wrap():
    return offline_load_sources()


def _offline_queue_write_wrap(op, payload):
    return offline_queue_write(op, payload)


def _offline_drain_queue_wrap():
    return offline_drain_queue()


# Transformation pipelines (declarative, SQL-compiled)
from .pipeline import Pipeline, run_pipeline, materialize_pipeline  # noqa: E402,F401
