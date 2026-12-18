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


def serve_dashboard(engine, html_path: str, port: int = 8000):
    """Serve the Supabase-style dashboard wired to a live engine.

    Endpoints: `GET /` (the dashboard), `GET /catalog.json` (live
    catalog), `POST /query` with `{"sql": "..."}` → `{"columns", "rows"}`.

    Returns the server; call `httpd.serve_forever()` **on the thread that
    owns the engine** (handlers run there and call the engine directly).
    The engine is single-owner, so don't drive it from another thread.
    """
    import http.server
    import json
    import socketserver

    with open(html_path, "rb") as f:
        html = f.read()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?")[0]
            if path in ("/", "/index.html", "/dashboard.html"):
                self._send(200, html, "text/html; charset=utf-8")
            elif path == "/catalog.json":
                body = json.dumps(catalog(engine)).encode("utf-8")
                self._send(200, body, "application/json")
            else:
                self._send(404, b"not found", "text/plain")

        def _json_body(self):
            length = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(length) if length else b"{}"
            return json.loads(raw or b"{}")

        def do_POST(self):
            route = self.path.split("?")[0]
            try:
                payload = self._json_body()
                if route == "/query":
                    cols, rows = engine.sql(payload.get("sql", ""))
                    result = {"columns": list(cols), "rows": rows}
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


def catalog(engine) -> dict:
    """Build a catalog of loaded sources/tables/columns + inferred
    relations, ready for the visual explorer (JSON-serialisable).

    Call it after `load(...)`-ing the tables you want to explore.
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
    return {
        "sources": [{"alias": a} for a in sorted(aliases)],
        "tables": table_list,
        "relations": _infer_relations(table_list),
    }
