"""End-to-end demo: cross two independent SQLite databases.

Simulates the core use case — clients live in one database, sales in
another, and BDATA joins them in a single federated query.

Run:  python examples/demo.py
"""
from __future__ import annotations

import os
import sqlite3
import tempfile

from bdata import FederationEngine
from bdata.registry import get


def _seed():
    d = tempfile.mkdtemp(prefix="bdata_demo_")
    rh = os.path.join(d, "rh.db")
    ventes = os.path.join(d, "ventes.db")

    con = sqlite3.connect(rh)
    con.execute("CREATE TABLE clients (id INTEGER, nom TEXT, ville TEXT)")
    con.executemany(
        "INSERT INTO clients VALUES (?, ?, ?)",
        [(1, "Awa", "Douala"), (2, "Ben", "Yaoundé"), (3, "Clara", "Douala")],
    )
    con.commit(); con.close()

    con = sqlite3.connect(ventes)
    con.execute("CREATE TABLE commandes (client_id INTEGER, montant REAL)")
    con.executemany(
        "INSERT INTO commandes VALUES (?, ?)",
        [(1, 15000.0), (1, 5000.0), (2, 30000.0)],
    )
    con.commit(); con.close()
    return rh, ventes


def main():
    rh_path, ventes_path = _seed()

    engine = FederationEngine()
    engine.add_source("rh", get("sqlite")(rh_path))
    engine.add_source("ventes", get("sqlite")(ventes_path))

    print("Connectors available:", sorted(__import__("bdata").registry.available()))
    print("Catalog:", engine.sources())

    engine.load("rh", "clients")
    engine.load("ventes", "commandes")

    result = engine.sql(
        """
        SELECT c.nom, c.ville, COALESCE(SUM(v.montant), 0) AS total
        FROM rh_clients c
        LEFT JOIN ventes_commandes v ON c.id = v.client_id
        GROUP BY c.nom, c.ville
        ORDER BY total DESC
        """
    )

    print("\nCross-database result:")
    print(" | ".join(result.columns))
    for row in result.rows:
        print(" | ".join(str(v) for v in row))

    engine.close()


if __name__ == "__main__":
    main()
