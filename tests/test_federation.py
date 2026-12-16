import sqlite3

from bdata import FederationEngine
from bdata.registry import available, get


def _make_db(path, ddl, rows_sql, rows):
    con = sqlite3.connect(path)
    con.execute(ddl)
    con.executemany(rows_sql, rows)
    con.commit()
    con.close()


def test_sqlite_connector_registered():
    assert "sqlite" in available()
    assert "postgres" in available()


def test_cross_database_join(tmp_path):
    a = tmp_path / "a.db"
    b = tmp_path / "b.db"
    _make_db(a, "CREATE TABLE clients(id INTEGER, nom TEXT)",
             "INSERT INTO clients VALUES (?, ?)", [(1, "Awa"), (2, "Ben")])
    _make_db(b, "CREATE TABLE commandes(client_id INTEGER, montant REAL)",
             "INSERT INTO commandes VALUES (?, ?)", [(1, 10.0), (1, 5.0)])

    engine = FederationEngine()
    engine.add_source("rh", get("sqlite")(str(a)))
    engine.add_source("v", get("sqlite")(str(b)))
    engine.load("rh", "clients")
    engine.load("v", "commandes")

    res = engine.sql(
        "SELECT c.nom, COALESCE(SUM(o.montant),0) AS t "
        "FROM rh_clients c LEFT JOIN v_commandes o ON c.id = o.client_id "
        "GROUP BY c.nom ORDER BY c.nom"
    )
    engine.close()

    assert res.columns == ("nom", "t")
    assert res.rows == [("Awa", 15.0), ("Ben", 0.0)]
