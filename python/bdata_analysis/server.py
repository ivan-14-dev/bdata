"""BDATA REST API server.

A deployable HTTP API in front of the federation engine, with **API-key
authentication and roles** and a **persisted, server-side query log**.

The engine is single-owner (PyO3), so every engine operation is serialized
through one `EngineExecutor` thread, while the HTTP server handles requests
concurrently (`ThreadingHTTPServer`). This gives a safe concurrent server
without touching the engine from several threads.

Roles (least to most): ``read`` < ``write`` < ``admin``. A request carries its
key in the ``X-API-Key`` header. Keys come from (in order) the ``keys`` argument,
the ``BDATA_API_KEYS`` env var (``key:role,key:role``), or a freshly generated
admin key (printed once at startup, for development).

    from bdata_analysis.server import serve_api

    def setup(eng):
        eng.add_sqlite("rh", "rh.db")
        eng.load("rh", "clients")

    httpd = serve_api(port=8900, setup=setup, keys={"secret": "admin"})
    httpd.serve_forever()
"""
import json
import os
import queue
import secrets
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from . import (
    _add_source, _alter_add_column, _alter_drop_column, _delete_row, _health,
    _insert_row, _list_projects, _load_project, _save_project, _search,
    _update_cell, catalog, column_stats,
)
from .pipeline import materialize_pipeline, run_pipeline

ROLES = {"read": 0, "write": 1, "admin": 2}


class EngineExecutor:
    """Owns a `bdata.Engine` on a single thread; runs submitted callables on it."""

    def __init__(self, setup=None):
        self._q = queue.Queue()
        self._ready = threading.Event()
        self._err = None
        self._thread = threading.Thread(target=self._loop, args=(setup,), daemon=True)
        self._thread.start()
        self._ready.wait()
        if self._err:
            raise self._err

    def _loop(self, setup):
        import bdata
        try:
            engine = bdata.Engine()
            if setup:
                setup(engine)
        except Exception as exc:  # pragma: no cover - startup failure
            self._err = exc
            self._ready.set()
            return
        self._ready.set()
        while True:
            item = self._q.get()
            if item is None:
                return
            fn, box = item
            try:
                box["result"] = fn(engine)
            except Exception as exc:
                box["error"] = exc
            box["event"].set()

    def run(self, fn):
        box = {"event": threading.Event()}
        self._q.put((fn, box))
        box["event"].wait()
        if "error" in box:
            raise box["error"]
        return box["result"]

    def close(self):
        self._q.put(None)


class MetaStore:
    """Persisted server-side query log + aggregate metrics (SQLite)."""

    def __init__(self, path):
        self._path = path
        self._lock = threading.Lock()
        with sqlite3.connect(self._path) as c:
            c.execute(
                "CREATE TABLE IF NOT EXISTS query_log("
                "ts REAL, sql TEXT, ms REAL, rows INTEGER, ok INTEGER, role TEXT)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS catalog_snapshot(ts REAL, json TEXT)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS audit_log("
                "ts REAL, role TEXT, action TEXT, detail TEXT)"
            )
            c.execute(
                "CREATE TABLE IF NOT EXISTS api_keys("
                "id TEXT PRIMARY KEY, key_hash TEXT UNIQUE, role TEXT, "
                "owner TEXT, created REAL, scope TEXT)"
            )
            try:  # migrate older stores
                c.execute("ALTER TABLE api_keys ADD COLUMN scope TEXT")
            except sqlite3.OperationalError:
                pass
            c.execute(
                "CREATE TABLE IF NOT EXISTS views("
                "name TEXT, sql TEXT, owner TEXT, ts REAL)"
            )

    def log(self, sql, ms, rows, ok, role):
        with self._lock, sqlite3.connect(self._path) as c:
            c.execute(
                "INSERT INTO query_log VALUES(?,?,?,?,?,?)",
                (time.time(), (sql or "")[:1000], ms, rows, 1 if ok else 0, role),
            )

    def metrics(self):
        with self._lock, sqlite3.connect(self._path) as c:
            n, avg, mx, fails = c.execute(
                "SELECT COUNT(*), AVG(ms), MAX(ms), "
                "SUM(CASE WHEN ok=0 THEN 1 ELSE 0 END) FROM query_log"
            ).fetchone()
            recent = c.execute(
                "SELECT ts, sql, ms, rows, ok, role FROM query_log "
                "ORDER BY ts DESC LIMIT 50"
            ).fetchall()
        return {
            "count": n or 0, "avg_ms": round(avg or 0, 2),
            "max_ms": round(mx or 0, 2), "failures": fails or 0,
            "recent": [
                {"ts": r[0], "sql": r[1], "ms": r[2], "rows": r[3],
                 "ok": bool(r[4]), "role": r[5]} for r in recent
            ],
        }

    def save_catalog(self, cat):
        # keep history: append a new snapshot rather than replacing
        with self._lock, sqlite3.connect(self._path) as c:
            c.execute("INSERT INTO catalog_snapshot VALUES(?,?)",
                      (time.time(), json.dumps(cat)))

    def list_snapshots(self):
        with self._lock, sqlite3.connect(self._path) as c:
            rows = c.execute("SELECT ts, json FROM catalog_snapshot "
                             "ORDER BY ts DESC").fetchall()
        return {"snapshots": [
            {"ts": r[0], "tables": len(json.loads(r[1]).get("tables", []))}
            for r in rows]}

    def save_view(self, name, sql, owner):
        with self._lock, sqlite3.connect(self._path) as c:
            c.execute("DELETE FROM views WHERE name=?", (name,))
            c.execute("INSERT INTO views VALUES(?,?,?,?)",
                      (name, sql, owner, time.time()))

    def views(self):
        with self._lock, sqlite3.connect(self._path) as c:
            rows = c.execute("SELECT name, sql, owner, ts FROM views "
                             "ORDER BY ts").fetchall()
        return [{"name": r[0], "sql": r[1], "owner": r[2], "ts": r[3]} for r in rows]

    def audit(self, role, action, detail):
        with self._lock, sqlite3.connect(self._path) as c:
            c.execute("INSERT INTO audit_log VALUES(?,?,?,?)",
                      (time.time(), role, action, json.dumps(detail)))

    def audits(self, limit=100):
        with self._lock, sqlite3.connect(self._path) as c:
            rows = c.execute(
                "SELECT ts, role, action, detail FROM audit_log "
                "ORDER BY ts DESC LIMIT ?", (int(limit),)).fetchall()
        return {"entries": [
            {"ts": r[0], "role": r[1], "action": r[2],
             "detail": json.loads(r[3]) if r[3] else {}} for r in rows]}

    def load_catalog(self, ts=None):
        with self._lock, sqlite3.connect(self._path) as c:
            if ts is None:
                row = c.execute("SELECT ts, json FROM catalog_snapshot "
                                "ORDER BY ts DESC LIMIT 1").fetchone()
            else:
                row = c.execute("SELECT ts, json FROM catalog_snapshot "
                                "WHERE ts=?", (float(ts),)).fetchone()
        if not row:
            return {"snapshot": None}
        return {"snapshot_ts": row[0], **json.loads(row[1])}

    # ---- API keys (hashed; the plaintext key is shown once at creation) ----

    @staticmethod
    def _hash(key):
        import hashlib
        return hashlib.sha256(key.encode()).hexdigest()

    def add_key(self, role, owner, scope=None):
        import uuid as _uuid
        key = secrets.token_urlsafe(24)
        kid = _uuid.uuid4().hex[:12]
        scope = scope or ["*"]
        with self._lock, sqlite3.connect(self._path) as c:
            c.execute("INSERT INTO api_keys VALUES(?,?,?,?,?,?)",
                      (kid, self._hash(key), role, owner, time.time(), json.dumps(scope)))
        return {"id": kid, "key": key, "role": role, "owner": owner, "scope": scope}

    def resolve_key(self, key):
        """Return (role, owner, scope) for a plaintext key, or None."""
        with self._lock, sqlite3.connect(self._path) as c:
            row = c.execute("SELECT role, owner, scope FROM api_keys WHERE key_hash=?",
                            (self._hash(key),)).fetchone()
        if not row:
            return None
        scope = json.loads(row[2]) if row[2] else ["*"]
        return (row[0], row[1], scope)

    def list_keys(self):
        with self._lock, sqlite3.connect(self._path) as c:
            rows = c.execute(
                "SELECT id, role, owner, created, scope FROM api_keys ORDER BY created"
            ).fetchall()
        return {"keys": [{"id": r[0], "role": r[1], "owner": r[2], "created": r[3],
                          "scope": json.loads(r[4]) if r[4] else ["*"]} for r in rows]}

    def revoke_key(self, kid):
        with self._lock, sqlite3.connect(self._path) as c:
            cur = c.execute("DELETE FROM api_keys WHERE id=?", (kid,))
            return cur.rowcount > 0


def _load_keys(keys):
    """Resolve static keys to {key: (role, owner)} from arg or env; else make
    an admin key. Values may be a role string or a {role, owner} dict."""
    def norm(key, val):
        if isinstance(val, dict):
            role = val.get("role", "read")
            owner = val.get("owner", "root")
            scope = val.get("scope", ["*"])
        else:
            role, owner, scope = val, "root", ["*"]
        if role not in ROLES:
            raise ValueError(f"unknown role {role!r} (use read/write/admin)")
        return role, owner, scope

    resolved = {}
    if keys:
        for k, v in keys.items():
            resolved[k] = norm(k, v)
    elif os.environ.get("BDATA_API_KEYS"):
        for pair in os.environ["BDATA_API_KEYS"].split(","):
            k, _, role = pair.partition(":")
            if k.strip():
                resolved[k.strip()] = norm(k, role.strip() or "read")
    else:
        key = secrets.token_urlsafe(24)
        print(f"[bdata-api] no keys configured — generated admin key: {key}")
        resolved[key] = ("admin", "root", ["*"])
    return resolved


def _resolve_secrets(p):
    """Expand ``env:VAR`` references in connection fields from the environment,
    so a secret (password in a conninfo, a URL token) never has to travel in
    the request body or appear in logs."""
    out = dict(p)
    for field in ("path", "conninfo", "url", "uri", "base_url"):
        v = out.get(field)
        if isinstance(v, str) and v.startswith("env:"):
            name = v[4:]
            if name not in os.environ:
                raise ValueError(f"environment variable {name!r} not set (for {field})")
            out[field] = os.environ[name]
    return out


# (method, path) -> (min_role, handler_name)
ROUTES = {
    ("GET", "/api/health"): ("read", "health"),
    ("GET", "/api/catalog"): ("read", "catalog"),
    ("GET", "/api/catalog/snapshot"): ("read", "catalog_snapshot_get"),
    ("GET", "/api/catalog/snapshots"): ("read", "catalog_snapshots"),
    ("POST", "/api/catalog/snapshot"): ("write", "catalog_snapshot_save"),
    ("GET", "/api/lineage"): ("read", "lineage"),
    ("GET", "/api/metrics"): ("read", "metrics"),
    ("GET", "/api/audit"): ("admin", "audit"),
    ("GET", "/api/keys"): ("admin", "keys_list"),
    ("POST", "/api/keys/create"): ("admin", "keys_create"),
    ("POST", "/api/keys/revoke"): ("admin", "keys_revoke"),
    ("GET", "/api/projects"): ("read", "projects_list"),
    ("POST", "/api/query"): ("read", "query"),
    ("POST", "/api/search"): ("read", "search"),
    ("POST", "/api/stats"): ("read", "stats"),
    ("POST", "/api/pipeline/run"): ("read", "pipeline_run"),
    ("POST", "/api/pipeline/materialize"): ("write", "pipeline_materialize"),
    ("POST", "/api/projects/save"): ("write", "projects_save"),
    ("POST", "/api/projects/load"): ("write", "projects_load"),
    ("POST", "/api/sources/add"): ("write", "sources_add"),
    ("POST", "/api/sources/remove"): ("admin", "sources_remove"),
    ("POST", "/api/views/create"): ("write", "views_create"),
    ("POST", "/api/rows/insert"): ("write", "rows_insert"),
    ("POST", "/api/rows/update"): ("write", "rows_update"),
    ("POST", "/api/rows/delete"): ("write", "rows_delete"),
    ("POST", "/api/columns/add"): ("write", "columns_add"),
    ("POST", "/api/columns/drop"): ("write", "columns_drop"),
}


def serve_api(port=8900, host="127.0.0.1", keys=None, setup=None,
              meta_path="bdata_meta.db", projects_dir="projects"):
    """Build the API server. Call `.serve_forever()` to run it.

    `setup(engine)` configures the engine on its own thread at startup.
    Returns a `ThreadingHTTPServer`; close with `.shutdown()` /
    `.server_close()`.
    """
    key_map = _load_keys(keys)
    executor = EngineExecutor(setup)
    meta = MetaStore(meta_path)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, obj):
            body = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _auth(self):
            """Resolve (role, owner, scope) from a static or persisted key."""
            key = self.headers.get("X-API-Key", "")
            if key in key_map:
                return key_map[key]
            return meta.resolve_key(key)  # persisted, hashed

        def _src_ok(self, alias):
            return "*" in self._scope or alias in self._scope

        def _require_src(self, alias):
            if not self._src_ok(alias):
                raise PermissionError(f"source {alias!r} not in your scope")

        def _require_view(self, view):
            """A view name is alias_table — its source is the leading alias."""
            cat = executor.run(lambda e: catalog(e))
            t = next((t for t in cat["tables"] if t["view"] == view), None)
            if t and not self._src_ok(t["source"]):
                raise PermissionError(f"view {view!r} not in your scope")

        def _require_sql_sources(self, sql):
            """Every catalog view referenced by the SQL must be in scope."""
            if "*" in self._scope:
                return
            import re
            cat = executor.run(lambda e: catalog(e))
            for t in cat["tables"]:
                if re.search(r"\b" + re.escape(t["view"]) + r"\b", sql) and not self._src_ok(t["source"]):
                    raise PermissionError(f"source {t['source']!r} not in your scope")

        def _body(self):
            n = int(self.headers.get("Content-Length", 0))
            return json.loads(self.rfile.read(n) or b"{}") if n else {}

        def _pdir(self):
            """Per-owner projects directory (isolation); admin keeps its own too."""
            safe = "".join(ch for ch in self._owner if ch.isalnum() or ch in "-_") or "root"
            return os.path.join(projects_dir, safe)

        def _dispatch(self, method):
            path = urlparse(self.path).path
            route = ROUTES.get((method, path))
            if not route:
                return self._send(404, {"error": "not found"})
            min_role, name = route
            auth = self._auth()
            if auth is None:
                return self._send(401, {"error": "missing or invalid API key"})
            role, self._owner, self._scope = auth
            if ROLES[role] < ROLES[min_role]:
                return self._send(403, {"error": f"requires role {min_role}"})
            try:
                payload = self._body() if method == "POST" else {}
                result = getattr(self, "h_" + name)(payload, role)
                # audit successful mutating actions (secrets redacted)
                if method == "POST" and ROLES[min_role] >= ROLES["write"]:
                    safe = {k: payload[k] for k in ("alias", "table", "name", "type",
                            "coltype") if k in payload}
                    if "sql" in payload:
                        safe["sql_len"] = len(str(payload["sql"]))
                    meta.audit(role, name, safe)
                self._send(200, result)
            except PermissionError as exc:
                self._send(403, {"error": str(exc)})
            except Exception as exc:
                self._send(400, {"error": str(exc)})

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

        # --- handlers (run engine ops through the executor) ----------------
        def h_health(self, p, role):
            return executor.run(lambda e: _health(e))

        def h_catalog(self, p, role):
            from urllib.parse import parse_qs
            counts = parse_qs(urlparse(self.path).query).get("counts", ["0"])[0] in ("1", "true")
            cat = executor.run(lambda e: catalog(e, with_counts=counts))
            if "*" not in self._scope:  # per-resource RBAC: hide out-of-scope sources
                cat["tables"] = [t for t in cat["tables"] if self._src_ok(t["source"])]
                cat["sources"] = [s for s in cat["sources"] if self._src_ok(s["alias"])]
            return cat

        def h_catalog_snapshot_save(self, p, role):
            cat = executor.run(lambda e: catalog(e, with_counts=True))
            meta.save_catalog(cat)
            return {"ok": True, "tables": len(cat["tables"])}

        def h_catalog_snapshot_get(self, p, role):
            from urllib.parse import parse_qs
            ts = parse_qs(urlparse(self.path).query).get("ts", [None])[0]
            return meta.load_catalog(ts)

        def h_catalog_snapshots(self, p, role):
            return meta.list_snapshots()

        def h_lineage(self, p, role):
            import re
            cat = executor.run(lambda e: catalog(e))
            names = [t["view"] for t in cat["tables"]]
            out = []
            for v in meta.views():
                refs = [n for n in names
                        if n != v["name"] and re.search(r"\b" + re.escape(n) + r"\b", v["sql"])]
                out.append({"view": v["name"], "owner": v["owner"],
                            "references": sorted(set(refs))})
            return {"lineage": out}

        def h_metrics(self, p, role):
            return meta.metrics()

        def h_audit(self, p, role):
            return meta.audits()

        def h_keys_list(self, p, role):
            return meta.list_keys()

        def h_keys_create(self, p, role):
            r = p.get("role", "read")
            if r not in ROLES:
                raise ValueError(f"unknown role {r!r}")
            return meta.add_key(r, p.get("owner", "root"), p.get("scope", ["*"]))

        def h_keys_revoke(self, p, role):
            return {"ok": meta.revoke_key(p["id"])}

        def h_query(self, p, role):
            sql = p.get("sql", "")
            self._require_sql_sources(sql)
            t0 = time.perf_counter()
            try:
                cols, rows = executor.run(lambda e: e.sql(sql))
                ms = round((time.perf_counter() - t0) * 1000, 2)
                meta.log(sql, ms, len(rows), True, role)
                return {"columns": list(cols), "rows": rows, "ms": ms}
            except Exception:
                meta.log(sql, round((time.perf_counter() - t0) * 1000, 2), 0, False, role)
                raise

        def h_search(self, p, role):
            res = executor.run(lambda e: _search(e, p.get("term", ""), p.get("limit", 50)))
            if "*" not in self._scope:
                res["matches"] = [m for m in res["matches"] if self._src_ok(m["source"])]
            return res

        def h_stats(self, p, role):
            self._require_view(p["view"])
            return executor.run(lambda e: column_stats(e, p["view"]))

        def _check_pipeline_scope(self, p):
            self._require_view(p["base"])
            for s in p.get("steps", []):
                if s.get("op") == "join":
                    self._require_view(s["other"])

        def h_pipeline_run(self, p, role):
            self._check_pipeline_scope(p)
            return executor.run(lambda e: run_pipeline(e, p["base"], p.get("steps", [])))

        def h_pipeline_materialize(self, p, role):
            self._check_pipeline_scope(p)
            return executor.run(
                lambda e: materialize_pipeline(e, p["base"], p.get("steps", []), p["name"]))

        def h_projects_list(self, p, role):
            return {"projects": _list_projects(self._pdir())}

        def h_projects_save(self, p, role):
            _save_project(self._pdir(), p["name"], p.get("sources", []))
            return {"ok": True, "projects": _list_projects(self._pdir())}

        def h_projects_load(self, p, role):
            return executor.run(lambda e: _load_project(e, self._pdir(), p["name"]))

        def h_sources_add(self, p, role):
            self._require_src(p["alias"])
            resolved = _resolve_secrets(p)
            executor.run(lambda e: _add_source(e, resolved))
            return {"ok": True}

        def h_sources_remove(self, p, role):
            self._require_src(p["alias"])
            executor.run(lambda e: e.remove_source(p["alias"]))
            return {"ok": True}

        def h_views_create(self, p, role):
            self._require_sql_sources(p["sql"])
            executor.run(lambda e: e.create_view(p["name"], p["sql"]))
            meta.save_view(p["name"], p["sql"], self._owner)  # for lineage
            return {"ok": True}

        def h_rows_insert(self, p, role):
            self._require_src(p["alias"])
            executor.run(lambda e: _insert_row(e, p))
            return {"ok": True}

        def h_rows_update(self, p, role):
            self._require_src(p["alias"])
            executor.run(lambda e: _update_cell(e, p))
            return {"ok": True}

        def h_rows_delete(self, p, role):
            self._require_src(p["alias"])
            executor.run(lambda e: _delete_row(e, p))
            return {"ok": True}

        def h_columns_add(self, p, role):
            self._require_src(p["alias"])
            executor.run(lambda e: _alter_add_column(e, p))
            return {"ok": True}

        def h_columns_drop(self, p, role):
            self._require_src(p["alias"])
            executor.run(lambda e: _alter_drop_column(e, p))
            return {"ok": True}

    httpd = ThreadingHTTPServer((host, port), Handler)
    httpd.executor = executor  # keep a reference; close on shutdown if desired
    return httpd


def main():  # python -m bdata_analysis.server
    import argparse
    ap = argparse.ArgumentParser(description="BDATA REST API server")
    ap.add_argument("--port", type=int, default=8900)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--config", help="JSON engine config (from_config shape) to load at startup")
    args = ap.parse_args()

    setup = None
    if args.config:
        import json as _json
        cfg = _json.load(open(args.config))

        def setup(engine):
            adders = {
                "sqlite": lambda s: engine.add_sqlite(s["alias"], s["path"]),
                "csv": lambda s: engine.add_csv(s["alias"], s["path"]),
                "parquet": lambda s: engine.add_parquet(s["alias"], s["path"]),
                "json": lambda s: engine.add_json(s["alias"], s["path"]),
                "excel": lambda s: engine.add_excel(s["alias"], s["path"]),
                "postgres": lambda s: engine.add_postgres(s["alias"], s["conninfo"]),
                "redis": lambda s: engine.add_redis(s["alias"], s["url"]),
                "mongo": lambda s: engine.add_mongo(s["alias"], s["uri"], s["db"]),
                "elastic": lambda s: engine.add_elastic(s["alias"], s["base_url"]),
            }
            for s in cfg.get("sources", []):
                adders[s["type"]](s)
            for alias, tables in engine.sources():
                for table in tables:
                    engine.load(alias, table)

    httpd = serve_api(port=args.port, host=args.host, setup=setup)
    print(f"[bdata-api] listening on http://{args.host}:{args.port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        httpd.shutdown()


if __name__ == "__main__":
    main()
