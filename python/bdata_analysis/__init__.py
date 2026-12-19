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

    with open(html_path, "rb") as f:
        html = f.read()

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
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if not self._authed():
                return
            path = self.path.split("?")[0]
            if path in ("/", "/index.html", "/dashboard.html"):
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
    cat = catalog(engine)
    table = next((t for t in cat["tables"] if t["view"] == view), None)
    if table is None:
        raise ValueError(f"unknown view {view!r}")
    cols = [c["name"] for c in table["columns"]]
    if not cols:
        return {"view": view, "rows": 0, "columns": []}
    parts = ["COUNT(*)"]
    for c in cols:
        parts.append(f'COUNT("{c}")')
        parts.append(f'COUNT(DISTINCT "{c}")')
    _c, rows = engine.sql(f'SELECT {", ".join(parts)} FROM {view}')
    r = rows[0]
    total = int(r[0])
    out = []
    for i, c in enumerate(cols):
        non_null = int(r[1 + i * 2])
        distinct = int(r[2 + i * 2])
        out.append({"name": c, "nulls": total - non_null, "distinct": distinct})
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
    "csv":      ("path",),
    "parquet":  ("path",),
    "json":     ("path",),
    "excel":    ("path",),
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


# Transformation pipelines (declarative, SQL-compiled)
from .pipeline import Pipeline, run_pipeline, materialize_pipeline  # noqa: E402,F401
