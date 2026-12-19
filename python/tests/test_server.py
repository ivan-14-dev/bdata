"""Tests for the BDATA REST API server (auth, roles, query, metrics)."""
import json
import os
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.request

import pytest

pytest.importorskip("bdata")
from bdata_analysis import server as S


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture
def api(tmp_path):
    db = tmp_path / "rh.db"
    c = sqlite3.connect(str(db))
    c.execute("CREATE TABLE clients(id INTEGER PRIMARY KEY, nom TEXT)")
    c.execute("INSERT INTO clients(nom) VALUES('Awa'),('Ben')")
    c.commit(); c.close()

    def setup(e):
        e.add_sqlite("rh", str(db))
        e.load("rh", "clients")

    port = _free_port()
    httpd = S.serve_api(port=port, keys={"A": "admin", "R": "read"}, setup=setup,
                        meta_path=str(tmp_path / "meta.db"),
                        projects_dir=str(tmp_path / "proj"))
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    time.sleep(0.3)
    yield f"http://127.0.0.1:{port}"
    httpd.shutdown(); httpd.server_close()


def _call(base, method, path, body=None, key=None):
    h = {"Content-Type": "application/json"}
    if key:
        h["X-API-Key"] = key
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def test_requires_api_key(api):
    assert _call(api, "GET", "/api/catalog")[0] == 401


def test_role_enforced(api):
    # a read key cannot add a source (write) or remove one (admin)
    assert _call(api, "POST", "/api/sources/add",
                 {"type": "sqlite", "alias": "x", "path": "/tmp/none.db"}, "R")[0] == 403
    assert _call(api, "POST", "/api/sources/remove", {"alias": "rh"}, "R")[0] == 403


def test_query_and_metrics(api):
    st, j = _call(api, "POST", "/api/query",
                  {"sql": "SELECT COUNT(*) FROM rh_clients"}, "R")
    assert st == 200 and j["rows"] == [["2"]] and "ms" in j
    st, m = _call(api, "GET", "/api/metrics", None, "R")
    assert st == 200 and m["count"] >= 1


def test_lineage_and_snapshot_history(api):
    # a created view is linked to its base table by lineage
    _call(api, "POST", "/api/views/create",
          {"name": "v_nom", "sql": "SELECT nom FROM rh_clients"}, "A")
    st, j = _call(api, "GET", "/api/lineage", None, "R")
    assert st == 200
    row = next(x for x in j["lineage"] if x["view"] == "v_nom")
    assert "rh_clients" in row["references"]
    # snapshots accumulate as history
    _call(api, "POST", "/api/catalog/snapshot", {}, "A")
    _call(api, "POST", "/api/catalog/snapshot", {}, "A")
    st, snaps = _call(api, "GET", "/api/catalog/snapshots", None, "R")
    assert st == 200 and len(snaps["snapshots"]) >= 2


def test_pipeline_endpoints(api):
    steps = [{"op": "filter", "predicate": "id >= 1"},
             {"op": "aggregate", "group_by": [], "aggs": [{"expr": "COUNT(*)", "as": "n"}]}]
    st, j = _call(api, "POST", "/api/pipeline/run", {"base": "rh_clients", "steps": steps}, "R")
    assert st == 200 and j["rows"] == [["2"]]
    # materialize is a write
    assert _call(api, "POST", "/api/pipeline/materialize",
                 {"base": "rh_clients", "steps": steps, "name": "cnt"}, "R")[0] == 403
    assert _call(api, "POST", "/api/pipeline/materialize",
                 {"base": "rh_clients", "steps": steps, "name": "cnt"}, "A")[0] == 200


def test_stats_endpoint(api):
    st, j = _call(api, "POST", "/api/stats", {"view": "rh_clients"}, "R")
    assert st == 200 and j["rows"] == 2
    assert {c["name"] for c in j["columns"]} >= {"id", "nom"}


def test_catalog_counts_and_snapshot(api):
    st, j = _call(api, "GET", "/api/catalog?counts=1", None, "R")
    assert st == 200
    assert next(t for t in j["tables"] if t["view"] == "rh_clients")["rows"] == 2
    # saving a snapshot is a write; reading it back is a read
    assert _call(api, "POST", "/api/catalog/snapshot", {}, "R")[0] == 403
    assert _call(api, "POST", "/api/catalog/snapshot", {}, "A")[0] == 200
    st, snap = _call(api, "GET", "/api/catalog/snapshot", None, "R")
    assert st == 200 and "snapshot_ts" in snap
    assert next(t for t in snap["tables"] if t["view"] == "rh_clients")["rows"] == 2


def test_audit_log_admin_only_and_redacted(api, tmp_path):
    db2 = tmp_path / "s2.db"
    c = sqlite3.connect(str(db2))
    c.execute("CREATE TABLE t(id INTEGER)")
    c.commit(); c.close()
    _call(api, "POST", "/api/sources/add",
          {"type": "sqlite", "alias": "s2", "path": str(db2)}, "A")
    # a read key cannot see the audit log
    assert _call(api, "GET", "/api/audit", None, "R")[0] == 403
    st, j = _call(api, "GET", "/api/audit", None, "A")
    assert st == 200
    entry = next(e for e in j["entries"] if e["action"] == "sources_add")
    assert entry["detail"].get("alias") == "s2"
    assert "path" not in entry["detail"]      # secret-ish fields are not logged


def test_key_management_and_revocation(api):
    # admin mints a read key; it works, is listed without its secret, then revoked
    st, j = _call(api, "POST", "/api/keys/create", {"role": "read", "owner": "bob"}, "A")
    assert st == 200 and j["role"] == "read"
    bob = j["key"]
    assert _call(api, "POST", "/api/query", {"sql": "SELECT 1"}, bob)[0] == 200
    st, lst = _call(api, "GET", "/api/keys", None, "A")
    assert st == 200 and not any("key" in k for k in lst["keys"])  # no plaintext
    kid = lst["keys"][0]["id"]
    assert _call(api, "POST", "/api/keys/revoke", {"id": kid}, "A")[1]["ok"] is True
    assert _call(api, "POST", "/api/query", {"sql": "SELECT 1"}, bob)[0] == 401


def test_project_isolation_between_owners(api):
    k1 = _call(api, "POST", "/api/keys/create", {"role": "write", "owner": "u1"}, "A")[1]["key"]
    k2 = _call(api, "POST", "/api/keys/create", {"role": "write", "owner": "u2"}, "A")[1]["key"]
    _call(api, "POST", "/api/projects/save", {"name": "P1", "sources": []}, k1)
    _call(api, "POST", "/api/projects/save", {"name": "P2", "sources": []}, k2)
    n1 = [p["name"] for p in _call(api, "GET", "/api/projects", None, k1)[1]["projects"]]
    n2 = [p["name"] for p in _call(api, "GET", "/api/projects", None, k2)[1]["projects"]]
    assert n1 == ["P1"] and n2 == ["P2"]      # each owner sees only their own


def test_per_resource_rbac_scope(api, tmp_path):
    # add a second source, then mint a read key scoped to 'rh' only
    db2 = tmp_path / "priv.db"
    c = sqlite3.connect(str(db2)); c.execute("CREATE TABLE secret(id INTEGER)")
    c.execute("INSERT INTO secret VALUES(1)"); c.commit(); c.close()
    _call(api, "POST", "/api/sources/add",
          {"type": "sqlite", "alias": "priv", "path": str(db2)}, "A")
    scoped = _call(api, "POST", "/api/keys/create",
                   {"role": "read", "owner": "u", "scope": ["rh"]}, "A")[1]["key"]
    # catalog hides out-of-scope sources
    srcs = {t["source"] for t in _call(api, "GET", "/api/catalog", None, scoped)[1]["tables"]}
    assert srcs == {"rh"}
    # querying an out-of-scope source is forbidden
    assert _call(api, "POST", "/api/query", {"sql": "SELECT * FROM rh_clients"}, scoped)[0] == 200
    assert _call(api, "POST", "/api/query", {"sql": "SELECT * FROM priv_secret"}, scoped)[0] == 403


def test_secret_env_reference(api, tmp_path, monkeypatch):
    db = tmp_path / "sec.db"
    c = sqlite3.connect(str(db)); c.execute("CREATE TABLE t(id INTEGER)")
    c.execute("INSERT INTO t VALUES(1)"); c.commit(); c.close()
    monkeypatch.setenv("BDATA_TEST_DB", str(db))
    assert _call(api, "POST", "/api/sources/add",
                 {"type": "sqlite", "alias": "sec", "path": "env:BDATA_TEST_DB"}, "A")[0] == 200
    st, j = _call(api, "GET", "/api/catalog", None, "A")
    assert any(t["source"] == "sec" for t in j["tables"])


def test_admin_can_manage_sources(api, tmp_path):
    db2 = tmp_path / "s2.db"
    c = sqlite3.connect(str(db2))
    c.execute("CREATE TABLE t(id INTEGER)")
    c.execute("INSERT INTO t VALUES(1)")
    c.commit(); c.close()
    assert _call(api, "POST", "/api/sources/add",
                 {"type": "sqlite", "alias": "s2", "path": str(db2)}, "A")[0] == 200
    st, j = _call(api, "GET", "/api/catalog", None, "R")
    assert any(t["source"] == "s2" for t in j["tables"])
    assert _call(api, "POST", "/api/sources/remove", {"alias": "s2"}, "A")[0] == 200
