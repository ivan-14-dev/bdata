"""Tests for the BDATA Python analysis layer.

Only the SQLite + file connectors are exercised here (no external
server needed), which is enough to cover search, projects, writes and
the Project library end to end. Requires the compiled `bdata` module
(`maturin develop -m crates/bdata-py/Cargo.toml`).
"""
import csv
import os
import sqlite3

import pytest

bdata = pytest.importorskip("bdata")
import bdata_analysis as A


def _mk_db(path, table, rows):
    c = sqlite3.connect(path)
    c.execute(f"CREATE TABLE {table}(id INTEGER PRIMARY KEY, nom TEXT, ville TEXT)")
    c.executemany(f"INSERT INTO {table}(nom, ville) VALUES(?, ?)", rows)
    c.commit()
    c.close()


@pytest.fixture
def shop(tmp_path):
    db = tmp_path / "shop.db"
    _mk_db(str(db), "clients", [("Awa", "Douala"), ("Clara", "Yaoundé"), ("Ben", "Douala")])
    eng = bdata.Engine()
    eng.add_sqlite("shop", str(db))
    eng.load("shop", "clients")
    return eng


def test_sources_discovers_all_tables(tmp_path):
    db = tmp_path / "multi.db"
    c = sqlite3.connect(str(db))
    c.execute("CREATE TABLE a(id INTEGER)")
    c.execute("CREATE TABLE b(id INTEGER)")
    c.commit(); c.close()
    eng = bdata.Engine()
    eng.add_sqlite("m", str(db))
    discovered = dict(eng.sources())
    assert sorted(discovered["m"]) == ["a", "b"]


def test_search_is_cross_type(shop):
    # text match
    m = A.search(shop, "Douala")["matches"]
    assert m and m[0]["view"] == "shop_clients" and len(m[0]["rows"]) == 2
    # numeric id cast to text still matches
    m2 = A.search(shop, "1")["matches"]
    assert m2 and len(m2[0]["rows"]) == 1


def test_insert_and_delete(shop):
    A._insert_row(shop, {"alias": "shop", "table": "clients",
                         "cols": ["nom", "ville"], "vals": ["Zoe", "Kribi"]})
    assert shop.sql("SELECT COUNT(*) FROM shop_clients")[1] == [["4"]]
    A._delete_row(shop, {"alias": "shop", "table": "clients",
                         "id_col": "nom", "id_val": "Ben"})
    assert shop.sql("SELECT COUNT(*) FROM shop_clients")[1] == [["3"]]


def test_create_view(shop):
    shop.create_view("doualais", "SELECT nom FROM shop_clients WHERE ville='Douala'")
    rows = shop.sql("SELECT * FROM doualais ORDER BY nom")[1]
    assert rows == [["Awa"], ["Ben"]]


def test_project_autodiscover_and_cross_source(tmp_path):
    db = tmp_path / "s.db"
    _mk_db(str(db), "clients", [("Awa", "Douala")])
    stock = tmp_path / "stock.csv"
    with open(stock, "w", newline="") as f:
        w = csv.writer(f); w.writerow(["produit", "qte"]); w.writerow(["café", 12])

    p = A.Project("boutique").sqlite("local", str(db)).csv("imports", str(stock))
    p.connect()
    views = sorted(t["view"] for t in p.catalog()["tables"])
    assert views == ["imports_stock", "local_clients"]
    # one search spanning both a DB and a file
    assert A.search(p.engine, "café")["matches"][0]["view"] == "imports_stock"


def test_project_save_open_roundtrip(tmp_path):
    db = tmp_path / "s.db"
    _mk_db(str(db), "clients", [("Awa", "Douala")])
    p = A.Project("proj").sqlite("local", str(db), tables=["clients"])
    cfg = tmp_path / "proj.bdata.json"
    p.save(str(cfg))
    p2 = A.Project.open(str(cfg))
    assert [s["alias"] for s in p2.sources] == ["local"]
    p2.connect()
    assert p2.sql("SELECT COUNT(*) FROM local_clients")[1] == [["1"]]


def test_catalog_with_counts(shop):
    cat = A.catalog(shop, with_counts=True)
    t = next(t for t in cat["tables"] if t["view"] == "shop_clients")
    assert t["rows"] == 3


def test_column_stats(shop):
    st = A.column_stats(shop, "shop_clients")
    assert st["rows"] == 3
    by = {c["name"]: c for c in st["columns"]}
    assert by["nom"]["distinct"] == 3 and by["nom"]["nulls"] == 0
    assert by["ville"]["distinct"] == 2  # Douala, Yaoundé


def test_pipeline_compiles_and_runs(shop):
    p = (A.Pipeline(shop, "shop_clients")
         .filter("ville = 'Douala'")
         .aggregate(["ville"], [{"expr": "COUNT(*)", "as": "n"}]))
    cols, rows = p.run()
    assert rows == [["Douala", "2"]]   # Awa, Ben
    p.to_view("douala_count")
    assert shop.sql("SELECT n FROM douala_count")[1] == [["2"]]


def test_health_probe(shop):
    h = A._health(shop)
    assert h["ok"] is True
    assert h["sources"][0]["alias"] == "shop" and h["sources"][0]["tables"] == 1
    assert "probe_ms" in h


def test_add_and_drop_column(shop):
    A._alter_add_column(shop, {"alias": "shop", "table": "clients",
                               "name": "pays", "coltype": "text"})
    assert "pays" in shop.sql("SELECT * FROM shop_clients")[0]
    A._alter_drop_column(shop, {"alias": "shop", "table": "clients", "name": "pays"})
    assert "pays" not in shop.sql("SELECT * FROM shop_clients")[0]


def test_query_timing_helper_present():
    # the /query route reports ms; the engine.sql itself returns (cols, rows)
    assert hasattr(bdata.Engine(), "sql")


def test_dashboard_projects_save_list_load(tmp_path):
    db1 = tmp_path / "a.db"; db2 = tmp_path / "b.db"
    _mk_db(str(db1), "clients", [("Awa", "Douala")])
    _mk_db(str(db2), "produits", [("Café", "Boisson")])
    pdir = tmp_path / "projects"
    eng = bdata.Engine()
    A._save_project(str(pdir), "Boutique", [
        {"alias": "base_a", "type": "sqlite", "path": str(db1)},
        {"alias": "base_b", "type": "sqlite", "path": str(db2)},
    ])
    assert A._list_projects(str(pdir))[0]["sources"] == 2
    res = A._load_project(eng, str(pdir), "Boutique")
    assert res["ok"] and sorted(a for a, _ in eng.sources()) == ["base_a", "base_b"]
    assert eng.sql("SELECT COUNT(*) FROM base_b_produits")[1] == [["1"]]
